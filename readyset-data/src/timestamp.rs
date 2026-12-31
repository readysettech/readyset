use std::borrow::Cow;
use std::fmt;
use std::hash::Hash;
use std::str::FromStr;

use chrono::{
    DateTime, Datelike, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, TimeZone, Timelike,
};
use postgres_types::{Date, Timestamp};
use proptest::arbitrary::Arbitrary;
use readyset_errors::{internal, internal_err, ReadySetError, ReadySetResult};
use serde::{Deserialize, Serialize};

use crate::{DfType, DfValue};

/// The format for timestamps when parsed as text
pub const TIMESTAMP_PARSE_FORMAT: &str = "%Y-%m-%d %H:%M:%S%.f";

/// The ISO-8601 format for timestamps with T separator
pub const ISO_TIMESTAMP_PARSE_FORMAT: &str = "%Y-%m-%dT%H:%M:%S%.f";

/// The format for timestamps when presented as text
pub const TIMESTAMP_FORMAT: &str = "%Y-%m-%d %H:%M:%S";

/// The format for dates when parsed as text
pub const DATE_FORMAT: &str = "%Y-%m-%d";

/// The format for times when parsed as text
pub const TIME_PARSE_FORMAT: &str = "%H:%M:%S%.f";

/// An optimized storage for date and datetime SQL formats. The possible inner data
/// may be:
///
/// DATE
/// DATETIME(n) with or without tz
/// TIMESTAMP with or without tz
///
/// Externally this type behaves like a [`chrono::DateTime<Tz>`], since it casts
/// itself to that type except for storage. The only difference is in how [`fmt::Display`]
/// behaves. It knows to properly format to whatever inner representation is appropriate,
/// i.e. date only, timestamp with timezone, timestamp with subsecond digits etc.
///
/// Sadly the way chrono implements `DateTime<Tz>` occupies at least 16 bytes, and therefore
/// overflows DfValue. So this type internally stores a [`NaiveDateTime`] with a 3 byte
/// of extra data. Since 3 bytes allow us to store 24 bits, this is how we use them:
///
/// 17 bits for the timezone offset (0 to 86_400)
/// 1 bit to signify negative offset
/// 3 bits for the subsecond digit count required
/// 1 bit to signify this is DATE only
/// 1 bit to signify timezone offset is present (since 0 is a valid offset)
/// 1 bit to signify the invalid MySQL zero date (0000-00-00)
#[derive(Clone, Copy, Serialize, Deserialize)]
#[repr(C, packed)]
pub struct TimestampTz {
    // extra is 3 bytes as described above
    pub(crate) extra: [u8; 3],
    pub(crate) inner: TimestampTzInner<NaiveDateTime>,
}

/// The point in time held by a [`TimestampTz`].
///
/// Infinity applies to the whole value: an infinite timestamp has no date, time or timezone
/// offset, and timezone conversions leave it unchanged, matching PostgreSQL.
///
/// Generic over the finite value so the same enum carries `NaiveDate`, `NaiveDateTime` and
/// `DateTime<FixedOffset>` values outside of storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TimestampTzInner<T> {
    Value(T),
    PosInfinity,
    NegInfinity,
}

impl<T> From<Date<T>> for TimestampTzInner<T> {
    fn from(date: Date<T>) -> Self {
        match date {
            Date::Value(v) => TimestampTzInner::Value(v),
            Date::PosInfinity => TimestampTzInner::PosInfinity,
            Date::NegInfinity => TimestampTzInner::NegInfinity,
        }
    }
}

impl<T> From<Timestamp<T>> for TimestampTzInner<T> {
    fn from(ts: Timestamp<T>) -> Self {
        match ts {
            Timestamp::Value(v) => TimestampTzInner::Value(v),
            Timestamp::PosInfinity => TimestampTzInner::PosInfinity,
            Timestamp::NegInfinity => TimestampTzInner::NegInfinity,
        }
    }
}

/// Postgres encodes an infinite `date` with the 4-byte date sentinels.
impl<T> From<TimestampTzInner<T>> for Date<T> {
    fn from(dt: TimestampTzInner<T>) -> Self {
        match dt {
            TimestampTzInner::Value(v) => Date::Value(v),
            TimestampTzInner::PosInfinity => Date::PosInfinity,
            TimestampTzInner::NegInfinity => Date::NegInfinity,
        }
    }
}

/// Postgres encodes an infinite `timestamp`/`timestamptz` with the 8-byte timestamp sentinels.
impl<T> From<TimestampTzInner<T>> for Timestamp<T> {
    fn from(dt: TimestampTzInner<T>) -> Self {
        match dt {
            TimestampTzInner::Value(v) => Timestamp::Value(v),
            TimestampTzInner::PosInfinity => Timestamp::PosInfinity,
            TimestampTzInner::NegInfinity => Timestamp::NegInfinity,
        }
    }
}

/// Parses PostgreSQL's `infinity`, `+infinity` and `-infinity` date and timestamp inputs, in any
/// case and with surrounding whitespace.
pub fn parse_infinity<T>(text: &str) -> Option<Timestamp<T>> {
    let text = text.trim();
    if text.eq_ignore_ascii_case("infinity") || text.eq_ignore_ascii_case("+infinity") {
        Some(Timestamp::PosInfinity)
    } else if text.eq_ignore_ascii_case("-infinity") {
        Some(Timestamp::NegInfinity)
    } else {
        None
    }
}

/// Applies `f` to a finite timestamp, keeping `infinity` and `-infinity` as they are.
pub fn map_timestamp<T, U>(ts: Timestamp<T>, f: impl FnOnce(T) -> U) -> Timestamp<U> {
    match ts {
        Timestamp::Value(v) => Timestamp::Value(f(v)),
        Timestamp::PosInfinity => Timestamp::PosInfinity,
        Timestamp::NegInfinity => Timestamp::NegInfinity,
    }
}

/// Like [`map_timestamp`], but produces a date, keeping `infinity` and `-infinity` as they are.
pub fn map_timestamp_to_date<T, U>(ts: Timestamp<T>, f: impl FnOnce(T) -> U) -> Date<U> {
    match ts {
        Timestamp::Value(v) => Date::Value(f(v)),
        Timestamp::PosInfinity => Date::PosInfinity,
        Timestamp::NegInfinity => Date::NegInfinity,
    }
}

impl TimestampTz {
    const ZERO_FLAG: u8 = 0b_1000_0000;
    const TIMEZONE_FLAG: u8 = 0b_0100_0000;
    const DATE_ONLY_FLAG: u8 = 0b_0010_0000;
    const SUBSECOND_DIGITS_BITS: u8 = 0b_0001_1100;
    const NEGATIVE_FLAG: u8 = 0b_0000_0010;
    const TOP_OFFSET_BIT: u8 = 0b_0000_0001;

    /// Convert self to the server's local timezone while keeping subsecond digit count.
    ///
    /// The returned `TimestampTz` has its `datetime` field set to the local time in the server's
    /// timezone, with timezone offset metadata cleared. This is intended for immediate wire
    /// serialization — do not call `to_chrono()` on the result expecting a meaningful
    /// timezone-aware value.
    #[inline]
    pub fn to_local(&self) -> Self {
        if self.is_zero() {
            return *self;
        }

        let Timestamp::Value(dt) = self.to_chrono_or_infinity() else {
            return *self;
        };

        let mut ts = *self;
        ts.inner = TimestampTzInner::Value(dt.with_timezone(&chrono::Local).naive_local());
        ts.extra[0] = 0;
        ts.extra[1] = 0;
        ts.extra[2] &= Self::ZERO_FLAG | Self::DATE_ONLY_FLAG | Self::SUBSECOND_DIGITS_BITS;
        ts
    }

    /// Convert self to a given IANA timezone while keeping subsecond digit count.
    ///
    /// The returned `TimestampTz` has its `datetime` field set to the local time in the target
    /// timezone, with timezone offset metadata cleared. This is intended for immediate wire
    /// serialization — do not call `to_chrono()` on the result expecting a meaningful
    /// timezone-aware value.
    #[inline]
    pub fn to_tz(&self, tz: &chrono_tz::Tz) -> Self {
        if self.is_zero() {
            return *self;
        }

        let Timestamp::Value(dt) = self.to_chrono_or_infinity() else {
            return *self;
        };

        let mut ts = *self;
        ts.inner = TimestampTzInner::Value(dt.with_timezone(tz).naive_local());
        ts.extra[0] = 0;
        ts.extra[1] = 0;
        ts.extra[2] &= Self::ZERO_FLAG | Self::DATE_ONLY_FLAG | Self::SUBSECOND_DIGITS_BITS;
        ts
    }

    /// Convert self to a given fixed offset while keeping subsecond digit count.
    ///
    /// The returned `TimestampTz` has its `datetime` field set to the local time in the target
    /// timezone, with timezone offset metadata cleared (offset 0, no timezone flag). This is
    /// intended for immediate wire serialization — do not call `to_chrono()` on the result
    /// expecting a meaningful timezone-aware value.
    #[inline]
    pub fn to_fixed_offset(&self, tz: &FixedOffset) -> Self {
        if self.is_zero() {
            return *self;
        }

        let Timestamp::Value(dt) = self.to_chrono_or_infinity() else {
            return *self;
        };

        let mut ts = *self;
        ts.inner = TimestampTzInner::Value(dt.with_timezone(tz).naive_local());
        ts.extra[0] = 0;
        ts.extra[1] = 0;
        ts.extra[2] &= Self::ZERO_FLAG | Self::DATE_ONLY_FLAG | Self::SUBSECOND_DIGITS_BITS;
        ts
    }

    #[inline(always)]
    /// Constructs a [`TimestampTz`] when provided with the number of ms since the unix epoch.
    pub fn from_unix_ms(time_ms: u64) -> Self {
        let (secs, ns) = (
            (time_ms / 1000) as i64,
            ((time_ms % 1000) * 1_000 * 1_000) as u32,
        );
        Self::from(DateTime::from_timestamp(secs, ns).unwrap().naive_utc())
    }

    /// Returns true if the contained offset should be negated
    #[inline(always)]
    fn has_negative_offset(&self) -> bool {
        self.extra[2] & 0b_10 != 0
    }

    /// Returns true if timezone should be displayed
    #[inline(always)]
    pub fn has_timezone(&self) -> bool {
        self.extra[2] & TimestampTz::TIMEZONE_FLAG != 0
    }

    /// Returns true if should be displayed as date only
    #[inline(always)]
    pub fn has_date_only(&self) -> bool {
        self.extra[2] & TimestampTz::DATE_ONLY_FLAG != 0
    }

    /// Mark this timestamp as only containing a date value
    #[inline(always)]
    pub fn set_date_only(&mut self) {
        self.extra[2] |= TimestampTz::DATE_ONLY_FLAG
    }

    /// Return the timezone offset from UTC in seconds
    #[inline(always)]
    fn get_offset(&self) -> i32 {
        // First load the 17 bits of offset
        let e = &self.extra;
        let offset = i32::from_le_bytes([e[0], e[1], e[2] & TimestampTz::TOP_OFFSET_BIT, 0]);
        // Then check the sign bit
        if !self.has_negative_offset() {
            offset
        } else {
            -offset
        }
    }

    /// Set the timezone offset from UTC in seconds
    #[inline(always)]
    fn set_offset(&mut self, offset: i32) {
        // This assertion is always true so long as we use chrono, so no reason to return an error
        // here
        assert!(offset > -86_400 && offset < 86_400);

        let sign = offset.is_negative() as u8;
        let offset = offset.abs();

        let offset = offset.to_le_bytes();
        self.extra[0] = offset[0];
        self.extra[1] = offset[1];
        self.extra[2] =
            offset[2] & TimestampTz::TOP_OFFSET_BIT | self.extra[2] & !TimestampTz::TOP_OFFSET_BIT;
        self.extra[2] &= !TimestampTz::NEGATIVE_FLAG;
        self.extra[2] |=
            (sign << TimestampTz::NEGATIVE_FLAG.trailing_zeros()) & TimestampTz::NEGATIVE_FLAG;
        self.extra[2] |= TimestampTz::TIMEZONE_FLAG;
    }

    /// Return the desired precision when displaying subseconds.
    #[inline(always)]
    pub fn subsecond_digits(&self) -> u8 {
        (self.extra[2] & TimestampTz::SUBSECOND_DIGITS_BITS)
            >> TimestampTz::SUBSECOND_DIGITS_BITS.trailing_zeros()
    }

    /// Set the desired precision when displaying subseconds.
    #[inline(always)]
    pub fn set_subsecond_digits(&mut self, count: u8) {
        self.extra[2] = ((count << TimestampTz::SUBSECOND_DIGITS_BITS.trailing_zeros())
            & TimestampTz::SUBSECOND_DIGITS_BITS)
            | (self.extra[2] & !TimestampTz::SUBSECOND_DIGITS_BITS);
    }

    /// Return a normalized copy suitable for use as a serialized key.
    ///
    /// Ensures that two `TimestampTz` values representing the same instant in time produce
    /// identical bytes when serialized, regardless of how they were constructed. This is
    /// required because RocksDB keys are compared byte-by-byte, bypassing the semantic
    /// `Eq`/`Hash` impls (which compare the UTC instant).
    ///
    /// Normalization: for datetime/timestamp values, converts to UTC and sets offset to 0,
    /// matching PostgreSQL's internal storage semantics. The `TIMEZONE_FLAG` is always set so
    /// that timestamps originating from `From<NaiveDateTime>` (no flag) and `set_offset(0)`
    /// (flag set) produce the same bytes. Date-only values are left without a timezone offset.
    ///
    /// Deliberately does NOT preserve `subsecond_digits` — it is display metadata that must
    /// not affect key comparison.
    pub fn normalize_for_key(&self) -> Self {
        if self.is_zero() {
            return Self::zero();
        }
        let mut normalized = TimestampTz {
            inner: self.inner,
            extra: [0u8; 3],
        };
        if self.has_date_only() {
            normalized.set_date_only();
        } else {
            normalized.set_offset(0);
        }
        normalized
    }

    /// Construct an invalid timestamp representing the invalid MySQL zero date (0000-00-00).
    pub fn zero() -> Self {
        let mut extra = [0; 3];
        extra[2] |= TimestampTz::ZERO_FLAG;
        Self {
            extra,
            inner: TimestampTzInner::Value(NaiveDateTime::MIN),
        }
    }

    /// Check for the flag indicating that this is an invalid MySQL zero date (0000-00-00).
    #[inline(always)]
    pub fn is_zero(&self) -> bool {
        self.extra[2] & TimestampTz::ZERO_FLAG != 0
    }

    /// Construct the PostgreSQL `infinity` timestamp.
    pub fn pos_infinity() -> Self {
        Self {
            extra: [0; 3],
            inner: TimestampTzInner::PosInfinity,
        }
    }

    /// Construct the PostgreSQL `-infinity` timestamp.
    pub fn neg_infinity() -> Self {
        Self {
            extra: [0; 3],
            inner: TimestampTzInner::NegInfinity,
        }
    }

    /// Returns true for `infinity` and `-infinity`.
    #[inline(always)]
    pub fn is_infinite(&self) -> bool {
        !matches!(self.inner, TimestampTzInner::Value(_))
    }

    /// The stored UTC instant for a finite value, or `None` for `infinity`/`-infinity`.
    #[inline(always)]
    fn utc_value(&self) -> Option<NaiveDateTime> {
        match self.inner {
            TimestampTzInner::Value(dt) => Some(dt),
            TimestampTzInner::PosInfinity | TimestampTzInner::NegInfinity => None,
        }
    }

    /// Orders `-infinity` before every finite value and `infinity` after them.
    #[inline(always)]
    fn infinity_rank(&self) -> i8 {
        match self.inner {
            TimestampTzInner::NegInfinity => -1,
            TimestampTzInner::Value(_) => 0,
            TimestampTzInner::PosInfinity => 1,
        }
    }

    /// From individual components (as found in [`mysql_common::value::Value::Date`]). Basically a
    /// convenience for constructing zero dates if the date is not valid.
    pub fn from_components(
        year: u16,
        month: u8,
        day: u8,
        hour: u8,
        minutes: u8,
        seconds: u8,
        micros: u32,
    ) -> Self {
        if let Some(dt) =
            NaiveDate::from_ymd_opt(year.into(), month.into(), day.into()).and_then(|dt| {
                dt.and_hms_micro_opt(hour.into(), minutes.into(), seconds.into(), micros)
            })
        {
            return dt.into();
        }
        TimestampTz::zero()
    }
}

impl fmt::Debug for TimestampTz {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TimestampTz")
            .field("is_zero", &self.is_zero())
            .field("has_negative_offset", &self.has_negative_offset())
            .field("has_timezone", &self.has_timezone())
            .field("has_date_only", &self.has_date_only())
            .field("offset", &self.get_offset())
            .field("subsecond_digits", &self.subsecond_digits())
            .field("ts", &self.to_chrono().ok())
            .finish()
    }
}

impl fmt::Display for TimestampTz {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ts = match self.inner {
            TimestampTzInner::PosInfinity => return f.write_str("infinity"),
            TimestampTzInner::NegInfinity => return f.write_str("-infinity"),
            // The zero date takes the `is_zero` branches below, which do not read `ts`.
            TimestampTzInner::Value(dt) => FixedOffset::east_opt(self.get_offset())
                .unwrap()
                .from_utc_datetime(&dt),
        };

        if self.has_date_only() {
            if self.is_zero() {
                return write!(f, "0000-00-00");
            } else {
                return write!(f, "{}", ts.format(DATE_FORMAT));
            }
        }

        // Write date+time without timezone first
        if self.is_zero() {
            write!(f, "0000-00-00 00:00:00")?;
        } else {
            write!(f, "{}", ts.format(TIMESTAMP_FORMAT))?;
        }

        // Subsecond digits after time, before timezone
        if self.subsecond_digits() > 0 {
            let micros = if self.is_zero() {
                0
            } else {
                ts.time().nanosecond() / 1000
            };
            let micros_str = format!(
                "{1:.0$}",
                self.subsecond_digits() as usize,
                micros as f64 * 0.000001
            );
            write!(f, "{}", &micros_str[1..])?;
        }

        // Timezone offset last
        if self.has_timezone() {
            assert!(!self.is_zero(), "Zero date should not have timezone");
            let offset = ts.offset().local_minus_utc();
            let sign = if offset >= 0 { '+' } else { '-' };
            let abs = offset.unsigned_abs();
            let hours = abs / 3600;
            let minutes = (abs % 3600) / 60;
            write!(f, "{sign}{hours:02}:{minutes:02}")?;
        }

        Ok(())
    }
}

impl From<DateTime<FixedOffset>> for TimestampTz {
    fn from(dt: DateTime<FixedOffset>) -> Self {
        let mut ts = TimestampTz {
            inner: TimestampTzInner::Value(dt.naive_utc()),
            extra: Default::default(),
        };

        ts.set_offset(dt.offset().local_minus_utc());

        ts
    }
}

impl From<NaiveDate> for TimestampTz {
    fn from(dt: NaiveDate) -> Self {
        let mut ts = TimestampTz {
            inner: TimestampTzInner::Value(dt.and_hms_opt(0, 0, 0).unwrap()),
            extra: Default::default(),
        };

        ts.set_date_only();

        ts
    }
}

impl From<NaiveDateTime> for TimestampTz {
    fn from(dt: NaiveDateTime) -> Self {
        TimestampTz {
            inner: TimestampTzInner::Value(dt),
            extra: [0u8; 3],
        }
    }
}

impl FromStr for TimestampTz {
    type Err = anyhow::Error;

    /// Attempts to parse a TIMESTAMP a TIMESTAMP WITH TIMEZONE or a DATE
    fn from_str(ts: &str) -> anyhow::Result<TimestampTz> {
        if let Some(infinity) = parse_infinity::<()>(ts) {
            return Ok(match infinity {
                Timestamp::NegInfinity => Self::neg_infinity(),
                _ => Self::pos_infinity(),
            });
        }

        match ts.strip_suffix(" BC") {
            Some(str_without_epoch) => {
                // This is a negative year coming from Postgres. Postgres uses the BC suffix, but
                // chrono only supports non-positive proleptic Gregorian calendar years to
                // represent years before 1. However, we can't just strip the suffix and parse
                // before correcting for this, because BC leap years are all offset by 1 from their
                // "absolute value" AD counterparts, due to there not being a year
                // 0 in BC/AD-notated years; we used to do this but it failed to parse on leap days
                // before the year 1. However, since we know the format used by Postgres, the
                // simplest thing to do is just manually parse off the year and convert it to the
                // corresponding negative year, then reassemble the date string and parse using
                // the normal chrono routines.
                let (year_str, rest) = str_without_epoch
                    .split_once('-')
                    .ok_or(internal_err!("Invalid date format"))?;

                let year = -(year_str.parse::<i32>()? - 1);
                let neg_year_str = format!("{year}-{rest}");

                Self::from_str_impl(&neg_year_str)
            }
            None => Self::from_str_no_bc(ts),
        }
    }
}

impl TimestampTz {
    /// The error for converting the zero date (0000-00-00), which has no instant, to a datetime.
    pub(crate) fn zero_date_error() -> ReadySetError {
        ReadySetError::DfValueConversionError {
            src_type: "TimestampTz".to_string(),
            target_type: "DateTime<FixedOffset>".to_string(),
            details: "The zero date (0000-00-00) is not a valid datetime".to_string(),
        }
    }

    /// Converts to a chrono datetime, failing for the zero date and for infinity.
    ///
    /// Callers that can see an infinite value and need to keep it should use
    /// [`Self::to_chrono_or_infinity`].
    pub fn to_chrono(&self) -> ReadySetResult<DateTime<FixedOffset>> {
        if self.is_zero() {
            return Err(Self::zero_date_error());
        }
        match self.to_chrono_or_infinity() {
            Timestamp::Value(dt) => Ok(dt),
            Timestamp::PosInfinity | Timestamp::NegInfinity => {
                Err(ReadySetError::DfValueConversionError {
                    src_type: "TimestampTz".to_string(),
                    target_type: "DateTime<FixedOffset>".to_string(),
                    details: "infinity and -infinity have no finite representation".to_string(),
                })
            }
        }
    }

    /// Like [`Self::to_chrono`], but keeps `infinity` and `-infinity` as they are instead of
    /// erroring. Still ignores the zero-date flag, so callers must check [`Self::is_zero`]
    /// themselves when that matters.
    pub fn to_chrono_or_infinity(&self) -> Timestamp<DateTime<FixedOffset>> {
        let dt = match self.inner {
            TimestampTzInner::Value(dt) => dt,
            TimestampTzInner::PosInfinity => return Timestamp::PosInfinity,
            TimestampTzInner::NegInfinity => return Timestamp::NegInfinity,
        };
        Timestamp::Value(
            FixedOffset::east_opt(self.get_offset())
                .unwrap()
                .from_utc_datetime(&dt),
        )
    }

    // MySQL can cast a timestamp into a signed/unsigned integer
    // where the fields up to seconds are decimal digits. i.e.
    // +--------------------------------------------------------------+
    // | CAST(CAST('2004-10-19 10:23:54.15' as DATETIME) AS unsigned) |
    // +--------------------------------------------------------------+
    // |                                               20041019102354 |
    // +--------------------------------------------------------------+
    fn datetime_as_int(&self) -> ReadySetResult<i64> {
        if self.has_date_only() {
            return self.date_as_int();
        }

        if self.is_zero() {
            return Ok(0);
        }

        let naive = self.to_chrono()?.naive_local();
        let date = naive.date();
        let time = naive.time();

        let year = date.year() as i64;
        let month = date.month() as i64;
        let day = date.day() as i64;
        let hh = time.hour() as i64;
        let mm = time.minute() as i64;
        let ss = time.second() as i64;

        Ok(year * 10_000_000_000
            + month * 100_000_000
            + day * 1_000_000
            + hh * 10_000
            + mm * 100
            + ss)
    }

    // MySQL can cast a timestamp containing a date into a signed/unsigned
    // integer where the fields up to seconds are decimal digits. i.e.
    // +----------------------------------------------------------+
    // | CAST(CAST('2004-10-19 10:23:54.15' as DATE) AS unsigned) |
    // +----------------------------------------------------------+
    // |                                                200410191 |
    // +----------------------------------------------------------+
    // TODO: actually differentiate between date and datetime
    fn date_as_int(&self) -> ReadySetResult<i64> {
        if self.is_zero() {
            return Ok(0);
        }

        let date = self.to_chrono()?.naive_local().date();

        let year = date.year() as i64;
        let month = date.month() as i64;
        let day = date.day() as i64;

        Ok(year * 10_000 + month * 100 + day)
    }

    fn from_str_impl(ts: &str) -> anyhow::Result<TimestampTz> {
        let result: TimestampTz = if let Ok((naive_date_time, offset_tag)) =
            NaiveDateTime::parse_and_remainder(ts, TIMESTAMP_PARSE_FORMAT)
                .or_else(|_| NaiveDateTime::parse_and_remainder(ts, ISO_TIMESTAMP_PARSE_FORMAT))
        {
            let mut ts_result: TimestampTz = if let Some(offset) = parse_timestamp_tag(offset_tag) {
                offset?
                    .from_local_datetime(&naive_date_time)
                    .single()
                    .ok_or(internal_err!("Invalid date format"))?
                    .into()
            } else {
                naive_date_time.into()
            };
            // Count fractional-second digits from the source string so Display
            // preserves the original precision (e.g. ".123456" → 6 digits).
            // `offset_tag` is the unconsumed suffix of `ts`, so the consumed
            // portion is ts[..ts.len() - offset_tag.len()].
            let consumed = &ts[..ts.len() - offset_tag.len()];
            if let Some(dot_pos) = consumed.rfind('.') {
                ts_result.set_subsecond_digits((consumed.len() - dot_pos - 1) as u8);
            }
            ts_result
        } else if let Ok(dt) = NaiveDate::parse_from_str(ts, DATE_FORMAT) {
            // Make TimestampTz object with time portion 00:00:00
            dt.and_hms_opt(0, 0, 0)
                .ok_or(internal_err!("Invalid date format"))?
                .into()
        } else if ts.starts_with("+0000-00-00") {
            const ZERO_TIME: NaiveTime = NaiveTime::from_hms_opt(0, 0, 0).unwrap();
            match ts.split_once(' ') {
                None | Some((_, "")) => Self::zero(),
                Some((_, time)) => {
                    if let Ok(time) = NaiveTime::parse_from_str(time, TIME_PARSE_FORMAT) {
                        if time == ZERO_TIME {
                            Self::zero()
                        } else {
                            internal!("Invalid date format")
                        }
                    } else {
                        internal!("Invalid date format")
                    }
                }
            }
        } else {
            internal!("Invalid date format")
        };
        Ok(result)
    }

    fn from_str_no_bc(ts: &str) -> anyhow::Result<TimestampTz> {
        let ts = ts.trim();
        let ts = if ts.starts_with(['-', '+']) {
            Cow::Borrowed(ts)
        } else {
            Cow::Owned(format!("+{ts}"))
        };
        Self::from_str_impl(&ts)
    }

    /// Attempt to coerce this timestamp to a specific [`DfType`].
    pub(crate) fn coerce_to(&self, to_ty: &DfType) -> ReadySetResult<DfValue> {
        if let Some(res) = self.coerce_infinite_to(to_ty) {
            return res;
        }
        match *to_ty {
            DfType::Timestamp { subsecond_digits } => {
                // Conversion into timestamp without tz.
                let mut ts: TimestampTz = if self.is_zero() {
                    Self::zero()
                } else {
                    self.to_chrono()?.naive_local().into()
                };
                ts.set_subsecond_digits(subsecond_digits as u8);
                Ok(DfValue::TimestampTz(ts))
            }
            DfType::TimestampTz { subsecond_digits } => {
                // NOTE: Assumes session timezone is UTC.
                // TODO: when converting into a timestamp with tz on postgres should apply
                // local tz, but what is local for noria?
                let mut ts_tz = *self;
                ts_tz.set_offset(0);
                ts_tz.set_subsecond_digits(subsecond_digits as u8);
                Ok(DfValue::TimestampTz(ts_tz))
            }
            DfType::DateTime { subsecond_digits } => {
                // NOTE: Assumes session timezone is UTC.
                // MySQL converts timezone-aware literals to the session timezone
                // before storing as DATETIME.
                let mut ts: TimestampTz = if self.is_zero() {
                    Self::zero()
                } else if self.has_timezone() {
                    self.to_chrono()?.naive_utc().into()
                } else {
                    *self
                };
                ts.set_subsecond_digits(subsecond_digits as u8);
                Ok(DfValue::TimestampTz(ts))
            }
            DfType::Date => {
                let mut ts = if self.is_zero() {
                    Self::zero()
                } else if self.has_timezone() {
                    let datetime = self.to_chrono()?;
                    let dd = datetime.timezone().from_utc_datetime(&NaiveDateTime::new(
                        datetime.date_naive(),
                        NaiveTime::from_hms_opt(0, 0, 0).unwrap(),
                    ));
                    dd.into()
                } else {
                    self.to_chrono()?.date_naive().into()
                };
                ts.set_date_only();
                Ok(DfValue::TimestampTz(ts))
            }

            // TODO(ENG-1833): Use `subsecond_digits` value.
            DfType::Time { .. } => Ok(if self.is_zero() {
                NaiveTime::from_hms_opt(0, 0, 0)
                    .ok_or_else(|| ReadySetError::DfValueConversionError {
                        src_type: "DfValue::TimestampTz".to_string(),
                        target_type: format!("{to_ty:?}"),
                        details: "Unexpected error constructing 00:00:00 time".to_string(),
                    })?
                    .into()
            } else {
                self.to_chrono()?.naive_local().time().into()
            }),

            DfType::BigInt => Ok(DfValue::Int(self.datetime_as_int()?)),
            DfType::UnsignedBigInt => Ok(DfValue::UnsignedInt(self.datetime_as_int()? as _)),

            DfType::Int if self.has_date_only() => Ok(DfValue::Int(self.date_as_int()?)),
            DfType::UnsignedInt if self.has_date_only() => {
                Ok(DfValue::UnsignedInt(self.date_as_int()? as _))
            }

            DfType::Int
            | DfType::UnsignedInt
            | DfType::MediumInt
            | DfType::UnsignedMediumInt
            | DfType::SmallInt
            | DfType::UnsignedSmallInt
            | DfType::TinyInt
            | DfType::UnsignedTinyInt => Err(ReadySetError::DfValueConversionError {
                src_type: "DfValue::TimestampTz".to_string(),
                target_type: format!("{to_ty:?}"),
                details: "Out of range".to_string(),
            }),

            DfType::Double => Ok(DfValue::Double(self.datetime_as_int()? as _)),
            DfType::Float => Ok(DfValue::Float(self.datetime_as_int()? as _)),

            DfType::Numeric { .. } => Ok(DfValue::Numeric(std::sync::Arc::new(
                self.datetime_as_int()?.into(),
            ))),

            // A timestamp is truthy unless it is the zero timestamp, matching DfValue::is_truthy.
            DfType::Bool => Ok(DfValue::from(!self.is_zero())),

            DfType::Text(collation) => Ok(DfValue::from_str_and_collation(
                &self.to_string(),
                collation,
            )),
            DfType::Char(l, collation) | DfType::VarChar(l, collation) => {
                let mut string = self.to_string();
                string.truncate(l as usize);
                Ok(DfValue::from_str_and_collation(&string, collation))
            }

            DfType::Blob => Ok(DfValue::ByteArray(std::sync::Arc::new(
                self.to_string().as_bytes().into(),
            ))),

            DfType::Binary(l) | DfType::VarBinary(l) => {
                let mut string = self.to_string();
                string.truncate(l as usize);
                Ok(DfValue::ByteArray(std::sync::Arc::new(
                    string.as_bytes().into(),
                )))
            }

            DfType::Json => {
                let mut ts = *self;
                ts.set_subsecond_digits(6); // Set max precision before json conversion
                Ok(DfValue::from(format!("\"{ts}\"").as_str()))
            }

            DfType::Unknown
            | DfType::Enum { .. }
            | DfType::Jsonb
            | DfType::MacAddr
            | DfType::Inet
            | DfType::Cidr
            | DfType::Uuid
            | DfType::Bit(_)
            | DfType::VarBit(_)
            | DfType::Array(_)
            | DfType::Row(_)
            | DfType::Point
            | DfType::PostgisPoint
            | DfType::PostgisPolygon
            | DfType::Tsvector => Err(ReadySetError::DfValueConversionError {
                src_type: "DfValue::TimestampTz".to_string(),
                target_type: format!("{to_ty:?}"),
                details: "Not allowed".to_string(),
            }),
        }
    }

    /// Handles [`Self::coerce_to`] for an infinite value, returning `None` for a finite one so
    /// the caller falls through to its normal coercion.
    fn coerce_infinite_to(&self, to_ty: &DfType) -> Option<ReadySetResult<DfValue>> {
        if !self.is_infinite() {
            return None;
        }
        let mut ts = TimestampTz {
            extra: [0; 3],
            inner: self.inner,
        };
        Some(match *to_ty {
            DfType::Timestamp { subsecond_digits } | DfType::DateTime { subsecond_digits } => {
                ts.set_subsecond_digits(subsecond_digits as u8);
                Ok(DfValue::TimestampTz(ts))
            }
            DfType::TimestampTz { subsecond_digits } => {
                ts.set_offset(0);
                ts.set_subsecond_digits(subsecond_digits as u8);
                Ok(DfValue::TimestampTz(ts))
            }
            DfType::Date => {
                ts.set_date_only();
                Ok(DfValue::TimestampTz(ts))
            }
            DfType::Time { .. } => Ok(DfValue::None),
            DfType::BigInt
            | DfType::UnsignedBigInt
            | DfType::Int
            | DfType::UnsignedInt
            | DfType::MediumInt
            | DfType::UnsignedMediumInt
            | DfType::SmallInt
            | DfType::UnsignedSmallInt
            | DfType::TinyInt
            | DfType::UnsignedTinyInt
            | DfType::Double
            | DfType::Float
            | DfType::Numeric { .. } => Err(ReadySetError::DfValueConversionError {
                src_type: "DfValue::TimestampTz".to_string(),
                target_type: format!("{to_ty:?}"),
                details: format!("{self} is out of range"),
            }),
            _ => return None,
        })
    }
}

impl PartialEq for TimestampTz {
    fn eq(&self, other: &Self) -> bool {
        match (self.utc_value(), other.utc_value()) {
            (Some(a), Some(b)) => (self.is_zero() && other.is_zero()) || a == b,
            _ => self.infinity_rank() == other.infinity_rank(),
        }
    }
}

impl Eq for TimestampTz {}

impl PartialOrd for TimestampTz {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TimestampTz {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        match (self.utc_value(), other.utc_value()) {
            (Some(a), Some(b)) => a.cmp(&b),
            _ => self.infinity_rank().cmp(&other.infinity_rank()),
        }
    }
}

impl Hash for TimestampTz {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.infinity_rank().hash(state);
        if let Some(dt) = self.utc_value() {
            self.is_zero().hash(state);
            dt.hash(state);
        }
    }
}

impl Arbitrary for TimestampTz {
    type Parameters = ();
    type Strategy = proptest::strategy::BoxedStrategy<TimestampTz>;

    fn arbitrary_with(_args: Self::Parameters) -> Self::Strategy {
        use proptest::prop_oneof;
        use proptest::strategy::{Just, Strategy};
        use readyset_util::arbitrary::{
            arbitrary_date, arbitrary_date_time, arbitrary_naive_date_time,
            arbitrary_timestamp_naive_date_time,
        };

        let infinite = prop_oneof![
            Just(TimestampTz::pos_infinity()),
            Just(TimestampTz::neg_infinity()),
        ];
        prop_oneof![
            4 => arbitrary_naive_date_time().prop_map(|n| n.into()),
            4 => arbitrary_date().prop_map(|n| n.into()),
            4 => arbitrary_date_time().prop_map(|n| n.into()),
            4 => arbitrary_timestamp_naive_date_time().prop_map(|n| n.into()),
            1 => infinite,
        ]
        .boxed()
    }
}

pub fn parse_timestamp_tag(tag: &str) -> Option<ReadySetResult<FixedOffset>> {
    let tag = tag.trim();
    if tag.is_empty() {
        None
    } else {
        let err = || ReadySetError::Internal("Failed to parse timestamptz offset".into());

        // An offset tag should be at least 3 characters long
        if tag.len() < 3 {
            return Some(Err(err()));
        }

        let is_positive = match tag.chars().next() {
            Some('+') => true,
            Some('-') => false,
            _ => return Some(Err(err())),
        };

        let mut offset = &tag[1..3].parse::<i32>().unwrap() * 60 * 60;

        if tag.len() >= 6 {
            offset += &tag[4..6].parse::<i32>().unwrap_or_default() * 60;

            if tag.len() == 9 {
                offset += &tag[7..9].parse::<i32>().unwrap_or_default();
            }
        }

        if !is_positive {
            offset = -offset;
        }

        Some(FixedOffset::east_opt(offset).ok_or_else(err))
    }
}

#[cfg(test)]
mod tests {
    use chrono::{NaiveTime, TimeZone};

    use super::*;
    use crate::{Collation, DfType};

    #[test]
    fn timestamp_coercion() {
        let ts = DfValue::from(
            chrono::NaiveDate::from_ymd_opt(2022, 2, 9)
                .unwrap()
                .and_hms_milli_opt(13, 14, 15, 169)
                .unwrap(),
        );

        assert_eq!(
            ts.coerce_to(&DfType::BigInt, &DfType::Unknown).unwrap(),
            DfValue::from(20220209131415i64)
        );

        assert_eq!(
            ts.coerce_to(&DfType::Date, &DfType::Unknown)
                .unwrap()
                .coerce_to(&DfType::BigInt, &DfType::Unknown)
                .unwrap(),
            DfValue::from(20220209i64)
        );

        assert_eq!(
            ts.coerce_to(&DfType::Double, &DfType::Unknown).unwrap(),
            DfValue::Double(20220209131415.0f64)
        );

        assert_eq!(
            &format!(
                "{}",
                ts.coerce_to(&DfType::DEFAULT_TEXT, &DfType::Unknown)
                    .unwrap()
            ),
            "2022-02-09 13:14:15"
        );

        assert_eq!(
            &format!(
                "{}",
                ts.coerce_to(&DfType::VarChar(6, Collation::Utf8), &DfType::Unknown)
                    .unwrap()
            ),
            "2022-0"
        );

        assert_eq!(
            &format!(
                "{}",
                ts.coerce_to(
                    &DfType::DateTime {
                        subsecond_digits: 6
                    },
                    &DfType::Unknown
                )
                .unwrap()
                .coerce_to(&DfType::DEFAULT_TEXT, &DfType::Unknown)
                .unwrap()
            ),
            "2022-02-09 13:14:15.169000"
        );

        assert_eq!(
            &format!(
                "{}",
                ts.coerce_to(
                    &DfType::DateTime {
                        subsecond_digits: 2
                    },
                    &DfType::Unknown
                )
                .unwrap()
                .coerce_to(&DfType::DEFAULT_TEXT, &DfType::Unknown)
                .unwrap()
            ),
            "2022-02-09 13:14:15.17"
        );

        assert_eq!(
            &format!(
                "{}",
                ts.coerce_to(
                    &DfType::DateTime {
                        subsecond_digits: 1
                    },
                    &DfType::Unknown
                )
                .unwrap()
                .coerce_to(&DfType::DEFAULT_TEXT, &DfType::Unknown)
                .unwrap()
            ),
            "2022-02-09 13:14:15.2"
        );

        assert_eq!(
            &format!(
                "{}",
                ts.coerce_to(&DfType::Date, &DfType::Unknown)
                    .unwrap()
                    .coerce_to(&DfType::DEFAULT_TEXT, &DfType::Unknown)
                    .unwrap()
            ),
            "2022-02-09"
        );

        assert_eq!(
            &format!(
                "{}",
                ts.coerce_to(
                    &DfType::DateTime {
                        subsecond_digits: 1
                    },
                    &DfType::Unknown
                )
                .unwrap()
                .coerce_to(&DfType::Json, &DfType::Unknown)
                .unwrap()
            ),
            "\"2022-02-09 13:14:15.169000\""
        );
    }

    #[test]
    fn timestamp_coerce_to_bool() {
        let ts = DfValue::from(
            chrono::NaiveDate::from_ymd_opt(2022, 2, 9)
                .unwrap()
                .and_hms_milli_opt(13, 14, 15, 169)
                .unwrap(),
        );
        assert_eq!(
            ts.coerce_to(&DfType::Bool, &DfType::Unknown).unwrap(),
            DfValue::from(true)
        );
        assert_eq!(
            DfValue::TimestampTz(TimestampTz::zero())
                .coerce_to(&DfType::Bool, &DfType::Unknown)
                .unwrap(),
            DfValue::from(false)
        );
    }

    #[test]
    fn zero_date_has_no_chrono_value() {
        let zero = TimestampTz::zero();
        assert!(zero.to_chrono().is_err());
        assert_eq!(zero.to_string(), "0000-00-00 00:00:00");
        assert!(zero.to_tz(&chrono_tz::Tz::America__New_York).is_zero());
    }

    #[test]
    fn timestamp_from_str() {
        assert_eq!(
            TimestampTz::from_str("1000-01-01 00:00:00.000000")
                .unwrap()
                .to_chrono()
                .unwrap()
                .naive_local(),
            chrono::NaiveDate::from_ymd_opt(1000, 1, 1)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap()
        );

        assert_eq!(
            TimestampTz::from_str("9999-12-31 23:59:59.999999")
                .unwrap()
                .to_chrono()
                .unwrap()
                .naive_local(),
            chrono::NaiveDate::from_ymd_opt(9999, 12, 31)
                .unwrap()
                .and_hms_micro_opt(23, 59, 59, 999999)
                .unwrap()
        );

        assert_eq!(
            TimestampTz::from_str("9999-12-31 23:59:59.99")
                .unwrap()
                .to_chrono()
                .unwrap()
                .naive_local(),
            chrono::NaiveDate::from_ymd_opt(9999, 12, 31)
                .unwrap()
                .and_hms_micro_opt(23, 59, 59, 990000)
                .unwrap()
        );

        assert_eq!(
            TimestampTz::from_str("2012-02-09 12:12:12")
                .unwrap()
                .to_chrono()
                .unwrap()
                .naive_local(),
            chrono::NaiveDate::from_ymd_opt(2012, 2, 9)
                .unwrap()
                .and_hms_opt(12, 12, 12)
                .unwrap()
        );

        // Test ISO-8601 format with T separator
        assert_eq!(
            TimestampTz::from_str("2012-02-09T12:12:12")
                .unwrap()
                .to_chrono()
                .unwrap()
                .naive_local(),
            chrono::NaiveDate::from_ymd_opt(2012, 2, 9)
                .unwrap()
                .and_hms_opt(12, 12, 12)
                .unwrap()
        );

        assert_eq!(
            TimestampTz::from_str("2004-10-19 10:23:54+02")
                .unwrap()
                .to_chrono()
                .unwrap(),
            chrono::FixedOffset::east_opt(2 * 60 * 60)
                .unwrap()
                .with_ymd_and_hms(2004, 10, 19, 10, 23, 54)
                .single()
                .unwrap()
        );

        // Test ISO-8601 format with T separator and timezone
        assert_eq!(
            TimestampTz::from_str("2004-10-19T10:23:54+02")
                .unwrap()
                .to_chrono()
                .unwrap(),
            chrono::FixedOffset::east_opt(2 * 60 * 60)
                .unwrap()
                .with_ymd_and_hms(2004, 10, 19, 10, 23, 54)
                .single()
                .unwrap()
        );

        assert_eq!(
            TimestampTz::from_str("2004-10-19 10:23:54.1234+02")
                .unwrap()
                .to_chrono()
                .unwrap(),
            chrono::FixedOffset::east_opt(2 * 60 * 60)
                .unwrap()
                .from_local_datetime(&NaiveDateTime::new(
                    NaiveDate::from_ymd_opt(2004, 10, 19).unwrap(),
                    NaiveTime::from_hms_micro_opt(10, 23, 54, 123400).unwrap(),
                ))
                .single()
                .unwrap()
        );

        assert_eq!(
            TimestampTz::from_str("2004-10-19 10:23:54+02 BC")
                .unwrap()
                .to_chrono()
                .unwrap(),
            chrono::FixedOffset::east_opt(2 * 60 * 60)
                .unwrap()
                .with_ymd_and_hms(-2003, 10, 19, 10, 23, 54)
                .single()
                .unwrap()
        );

        assert_eq!(
            TimestampTz::from_str("10000-10-19 10:23:54+02")
                .unwrap()
                .to_chrono()
                .unwrap(),
            chrono::FixedOffset::east_opt(2 * 60 * 60)
                .unwrap()
                .with_ymd_and_hms(10000, 10, 19, 10, 23, 54)
                .single()
                .unwrap()
        );

        #[allow(clippy::zero_prefixed_literal)]
        let year_5_bce = -0004;
        // BC date with time zone
        assert_eq!(
            TimestampTz::from_str("0005-02-29 12:34:56+00 BC")
                .unwrap()
                .to_chrono()
                .unwrap(),
            chrono::FixedOffset::east_opt(0)
                .unwrap()
                .with_ymd_and_hms(year_5_bce, 2, 29, 12, 34, 56)
                .single()
                .unwrap()
        );
        // BC date without time zone
        assert_eq!(
            TimestampTz::from_str("0005-02-21 12:34:56 BC")
                .unwrap()
                .to_chrono()
                .unwrap(),
            chrono::FixedOffset::east_opt(0)
                .unwrap()
                .with_ymd_and_hms(year_5_bce, 2, 21, 12, 34, 56)
                .single()
                .unwrap()
        );
    }

    #[test]
    fn timestamp_from_str_subsecond_digits_preserved() {
        let ts = TimestampTz::from_str("2023-01-15 10:30:45").unwrap();
        assert_eq!(ts.subsecond_digits(), 0);
        assert_eq!(ts.to_string(), "2023-01-15 10:30:45");

        let ts = TimestampTz::from_str("2023-01-15 10:30:45.123456").unwrap();
        assert_eq!(ts.subsecond_digits(), 6);
        assert_eq!(ts.to_string(), "2023-01-15 10:30:45.123456");

        let ts = TimestampTz::from_str("2023-01-15 10:30:45.123").unwrap();
        assert_eq!(ts.subsecond_digits(), 3);
        assert_eq!(ts.to_string(), "2023-01-15 10:30:45.123");

        let ts = TimestampTz::from_str("2023-01-15 10:30:45.1").unwrap();
        assert_eq!(ts.subsecond_digits(), 1);
        assert_eq!(ts.to_string(), "2023-01-15 10:30:45.1");
    }

    #[test]
    fn timestamp_from_str_subsecond_digits_with_timezone() {
        // No fractional seconds, with timezone
        let ts = TimestampTz::from_str("2004-10-19 10:23:54+02").unwrap();
        assert_eq!(ts.subsecond_digits(), 0);
        assert!(ts.has_timezone());
        assert_eq!(ts.to_string(), "2004-10-19 10:23:54+02:00");

        // 4-digit fractional seconds, with timezone offset
        let ts = TimestampTz::from_str("2004-10-19 10:23:54.1234+02").unwrap();
        assert_eq!(ts.subsecond_digits(), 4);
        assert!(ts.has_timezone());
        assert_eq!(ts.to_string(), "2004-10-19 10:23:54.1234+02:00");

        // 6-digit fractional seconds, with timezone offset
        let ts = TimestampTz::from_str("2004-10-19 10:23:54.123456+02").unwrap();
        assert_eq!(ts.subsecond_digits(), 6);
        assert!(ts.has_timezone());
        assert_eq!(ts.to_string(), "2004-10-19 10:23:54.123456+02:00");

        // 6-digit fractional seconds, with negative timezone offset
        let ts = TimestampTz::from_str("2004-10-19 10:23:54.123456-05").unwrap();
        assert_eq!(ts.subsecond_digits(), 6);
        assert!(ts.has_timezone());
        assert_eq!(ts.to_string(), "2004-10-19 10:23:54.123456-05:00");

        // 2-digit fractional seconds, with timezone offset including minutes
        let ts = TimestampTz::from_str("2004-10-19 10:23:54.12+05:30").unwrap();
        assert_eq!(ts.subsecond_digits(), 2);
        assert!(ts.has_timezone());
        assert_eq!(ts.to_string(), "2004-10-19 10:23:54.12+05:30");
    }

    #[test]
    fn to_fixed_offset_converts_utc_to_target_timezone() {
        let utc_ts = TimestampTz::from(
            NaiveDate::from_ymd_opt(2024, 6, 15)
                .unwrap()
                .and_hms_opt(12, 0, 0)
                .unwrap(),
        );

        let plus5 = FixedOffset::east_opt(5 * 3600).unwrap();
        let shifted = utc_ts.to_fixed_offset(&plus5);
        assert_eq!(
            shifted.to_chrono().unwrap().naive_local(),
            NaiveDate::from_ymd_opt(2024, 6, 15)
                .unwrap()
                .and_hms_opt(17, 0, 0)
                .unwrap()
        );

        let minus5 = FixedOffset::east_opt(-5 * 3600).unwrap();
        let shifted_neg = utc_ts.to_fixed_offset(&minus5);
        assert_eq!(
            shifted_neg.to_chrono().unwrap().naive_local(),
            NaiveDate::from_ymd_opt(2024, 6, 15)
                .unwrap()
                .and_hms_opt(7, 0, 0)
                .unwrap()
        );

        let utc = FixedOffset::east_opt(0).unwrap();
        let shifted_zero = utc_ts.to_fixed_offset(&utc);
        assert_eq!(
            shifted_zero.to_chrono().unwrap().naive_local(),
            NaiveDate::from_ymd_opt(2024, 6, 15)
                .unwrap()
                .and_hms_opt(12, 0, 0)
                .unwrap()
        );
    }

    #[test]
    fn to_fixed_offset_preserves_subsecond_digits() {
        let ts = TimestampTz::from_str("2024-06-15 12:00:00.123456").unwrap();
        assert_eq!(ts.subsecond_digits(), 6);
        let plus5 = FixedOffset::east_opt(5 * 3600).unwrap();
        let shifted = ts.to_fixed_offset(&plus5);
        assert_eq!(shifted.subsecond_digits(), 6);
        assert_eq!(
            shifted.to_chrono().unwrap().naive_local(),
            NaiveDate::from_ymd_opt(2024, 6, 15)
                .unwrap()
                .and_hms_micro_opt(17, 0, 0, 123456)
                .unwrap()
        );
    }

    #[test]
    fn to_fixed_offset_clears_timezone_metadata() {
        let mut ts = TimestampTz::from(
            NaiveDate::from_ymd_opt(2024, 6, 15)
                .unwrap()
                .and_hms_opt(12, 0, 0)
                .unwrap(),
        );
        ts.set_offset(3600);
        assert!(ts.has_timezone());

        let plus5 = FixedOffset::east_opt(5 * 3600).unwrap();
        let shifted = ts.to_fixed_offset(&plus5);
        assert!(!shifted.has_timezone());
        assert_eq!(shifted.get_offset(), 0);
    }

    #[test]
    fn to_fixed_offset_date_rollover() {
        let ts = TimestampTz::from(
            NaiveDate::from_ymd_opt(2024, 12, 31)
                .unwrap()
                .and_hms_opt(23, 0, 0)
                .unwrap(),
        );
        let plus5 = FixedOffset::east_opt(5 * 3600).unwrap();
        let shifted = ts.to_fixed_offset(&plus5);
        assert_eq!(
            shifted.to_chrono().unwrap().naive_local(),
            NaiveDate::from_ymd_opt(2025, 1, 1)
                .unwrap()
                .and_hms_opt(4, 0, 0)
                .unwrap()
        );
    }

    #[test]
    fn to_fixed_offset_half_hour_negative() {
        let ts = TimestampTz::from(
            NaiveDate::from_ymd_opt(2024, 6, 15)
                .unwrap()
                .and_hms_opt(12, 0, 0)
                .unwrap(),
        );
        let minus530 = FixedOffset::east_opt(-(5 * 3600 + 30 * 60)).unwrap();
        let shifted = ts.to_fixed_offset(&minus530);
        assert_eq!(
            shifted.to_chrono().unwrap().naive_local(),
            NaiveDate::from_ymd_opt(2024, 6, 15)
                .unwrap()
                .and_hms_opt(6, 30, 0)
                .unwrap()
        );
    }

    #[test]
    fn to_tz_summer_dst() {
        // 2024-06-15 12:00 UTC → America/New_York is EDT (UTC-4) → 08:00
        let ts = TimestampTz::from(
            NaiveDate::from_ymd_opt(2024, 6, 15)
                .unwrap()
                .and_hms_opt(12, 0, 0)
                .unwrap(),
        );
        let shifted = ts.to_tz(&chrono_tz::America::New_York);
        assert_eq!(
            shifted.to_chrono().unwrap().naive_local(),
            NaiveDate::from_ymd_opt(2024, 6, 15)
                .unwrap()
                .and_hms_opt(8, 0, 0)
                .unwrap()
        );
    }

    #[test]
    fn to_tz_winter_no_dst() {
        // 2024-01-15 12:00 UTC → America/New_York is EST (UTC-5) → 07:00
        let ts = TimestampTz::from(
            NaiveDate::from_ymd_opt(2024, 1, 15)
                .unwrap()
                .and_hms_opt(12, 0, 0)
                .unwrap(),
        );
        let shifted = ts.to_tz(&chrono_tz::America::New_York);
        assert_eq!(
            shifted.to_chrono().unwrap().naive_local(),
            NaiveDate::from_ymd_opt(2024, 1, 15)
                .unwrap()
                .and_hms_opt(7, 0, 0)
                .unwrap()
        );
    }

    #[test]
    fn to_tz_preserves_subsecond_digits() {
        let ts = TimestampTz::from_str("2024-06-15 12:00:00.123456").unwrap();
        assert_eq!(ts.subsecond_digits(), 6);
        let shifted = ts.to_tz(&chrono_tz::Asia::Kolkata);
        assert_eq!(shifted.subsecond_digits(), 6);
        // Asia/Kolkata is UTC+5:30 → 17:30:00.123456
        assert_eq!(
            shifted.to_chrono().unwrap().naive_local(),
            NaiveDate::from_ymd_opt(2024, 6, 15)
                .unwrap()
                .and_hms_micro_opt(17, 30, 0, 123456)
                .unwrap()
        );
    }

    #[test]
    fn to_tz_clears_offset_metadata() {
        // Input has +05:00 offset: 2024-06-15 12:00:00+05:00 (= 07:00 UTC)
        // Converting to America/New_York (EDT = UTC-4) → 03:00 local
        let ts = TimestampTz::from_str("2024-06-15 12:00:00+05:00").unwrap();
        assert!(ts.has_timezone());
        assert_eq!(ts.get_offset(), 5 * 3600);

        let shifted = ts.to_tz(&chrono_tz::America::New_York);
        assert!(!shifted.has_timezone());
        assert_eq!(shifted.get_offset(), 0);
        assert_eq!(
            shifted.to_chrono().unwrap().naive_local(),
            NaiveDate::from_ymd_opt(2024, 6, 15)
                .unwrap()
                .and_hms_opt(3, 0, 0)
                .unwrap()
        );
    }

    #[test]
    fn to_tz_spring_forward_boundary() {
        // 2024-03-10 07:30 UTC → America/New_York: spring forward at 02:00→03:00 EST→EDT
        // 07:30 UTC = 03:30 EDT (UTC-4), the gap 02:00-03:00 is skipped
        let ts = TimestampTz::from(
            NaiveDate::from_ymd_opt(2024, 3, 10)
                .unwrap()
                .and_hms_opt(7, 30, 0)
                .unwrap(),
        );
        let shifted = ts.to_tz(&chrono_tz::America::New_York);
        assert_eq!(
            shifted.to_chrono().unwrap().naive_local(),
            NaiveDate::from_ymd_opt(2024, 3, 10)
                .unwrap()
                .and_hms_opt(3, 30, 0)
                .unwrap()
        );
    }

    #[test]
    fn normalize_for_key_consistent_bytes() {
        // A NaiveDateTime (no timezone flag) and a set_offset(0) value representing the same
        // instant must produce identical normalized representations.
        let from_naive: TimestampTz = NaiveDateTime::new(
            NaiveDate::from_ymd_opt(2024, 4, 25).unwrap(),
            NaiveTime::from_hms_opt(20, 0, 26).unwrap(),
        )
        .into();
        assert!(!from_naive.has_timezone());

        let mut from_pg = from_naive;
        from_pg.set_offset(0); // Simulates what PostgreSQL does
        assert!(from_pg.has_timezone());

        // Raw bytes differ (different TIMEZONE_FLAG)
        assert_ne!(from_naive.extra, from_pg.extra);
        // But normalized forms are byte-identical
        let n1 = from_naive.normalize_for_key();
        let n2 = from_pg.normalize_for_key();
        assert_eq!(n1.extra, n2.extra);
        let (dt1, dt2) = (n1.inner, n2.inner);
        assert_eq!(dt1, dt2);
    }

    #[test]
    fn normalize_for_key_different_offsets() {
        // Two timestamps representing the same UTC instant but with different timezone offsets
        // must normalize to the same bytes.
        let ts_utc = TimestampTz::from_str("2024-04-25 20:00:26+00").unwrap();
        let ts_offset = TimestampTz::from_str("2024-04-25 21:23:26+01:23").unwrap();

        // They are logically equal
        assert_eq!(ts_utc, ts_offset);
        // But raw bytes differ
        assert_ne!(ts_utc.extra, ts_offset.extra);

        // Normalized forms must be byte-identical
        let n1 = ts_utc.normalize_for_key();
        let n2 = ts_offset.normalize_for_key();
        assert_eq!(n1.extra, n2.extra);
        let (dt1, dt2) = (n1.inner, n2.inner);
        assert_eq!(dt1, dt2);
    }

    #[test]
    fn normalize_for_key_zeroes_subsecond_digits() {
        // subsecond_digits is display metadata and must be zeroed during
        // normalization so that stored values and lookup keys with different
        // precision settings produce identical bytes.
        let ts = TimestampTz::from_str("2023-01-15 10:30:45.123456+05:30").unwrap();
        assert_eq!(ts.subsecond_digits(), 6);
        let normalized = ts.normalize_for_key();
        assert_eq!(normalized.subsecond_digits(), 0);
    }

    #[test]
    fn normalize_for_key_preserves_date_only() {
        let date = TimestampTz::from(NaiveDate::from_ymd_opt(2023, 6, 15).unwrap());
        assert!(date.has_date_only());
        let normalized = date.normalize_for_key();
        assert!(normalized.has_date_only());
        assert!(
            !normalized.has_timezone(),
            "date-only should not have timezone flag"
        );
        assert_eq!(normalized.subsecond_digits(), 0);
        let (dt1, dt2) = (date.inner, normalized.inner);
        assert_eq!(dt1, dt2);
    }

    #[test]
    fn transform_for_serialized_key_byte_equality() {
        use crate::DfValue;

        // Path 1: From<NaiveDateTime> (no timezone flag)
        let naive_ts = TimestampTz::from(NaiveDateTime::new(
            NaiveDate::from_ymd_opt(2023, 4, 25).unwrap(),
            NaiveTime::from_hms_opt(20, 0, 26).unwrap(),
        ));

        // Path 2: set_offset(0) (timezone flag set) — simulates PG snapshot
        let mut pg_ts = naive_ts;
        pg_ts.set_offset(0);

        // Path 3: non-zero offset, same UTC instant
        let offset_ts = TimestampTz::from_str("2023-04-25 21:23:26+01:23").unwrap();

        // Path 4: negative offset, same UTC instant
        let neg_offset_ts = TimestampTz::from_str("2023-04-25 15:00:26-05").unwrap();

        // All four are semantically equal
        assert_eq!(naive_ts, pg_ts);
        assert_eq!(naive_ts, offset_ts);
        assert_eq!(naive_ts, neg_offset_ts);

        let v1 = DfValue::TimestampTz(naive_ts);
        let v2 = DfValue::TimestampTz(pg_ts);
        let v3 = DfValue::TimestampTz(offset_ts);
        let v4 = DfValue::TimestampTz(neg_offset_ts);

        let s1 = bincode::serialize(&*v1.transform_for_serialized_key()).unwrap();
        let s2 = bincode::serialize(&*v2.transform_for_serialized_key()).unwrap();
        let s3 = bincode::serialize(&*v3.transform_for_serialized_key()).unwrap();
        let s4 = bincode::serialize(&*v4.transform_for_serialized_key()).unwrap();

        assert_eq!(s1, s2, "naive vs set_offset(0) must serialize identically");
        assert_eq!(
            s1, s3,
            "naive vs positive offset must serialize identically"
        );
        assert_eq!(
            s1, s4,
            "naive vs negative offset must serialize identically"
        );
    }

    mod proptests {
        use proptest::prelude::*;
        use readyset_util::arbitrary::{arbitrary_date_time, arbitrary_naive_date_time};
        use test_strategy::proptest;

        use super::*;
        use crate::DfValue;

        /// Property 1: Serialized key consistency across construction paths.
        ///
        /// Two TimestampTz values representing the same UTC instant but constructed
        /// via different code paths must produce byte-identical serialized keys.
        /// This is the exact bug class that REA-6120 fixed: RocksDB keys are compared
        /// byte-by-byte, so construction-path-dependent extra bytes caused missed lookups.
        #[proptest]
        fn serialized_key_consistent_across_construction_paths(
            #[strategy(arbitrary_date_time())] dt: DateTime<FixedOffset>,
        ) {
            // Path A: From<NaiveDateTime> — the snapshot/replication path.
            // This has no TIMEZONE_FLAG set.
            let from_naive = TimestampTz::from(dt.naive_utc());

            // Path B: set_offset(0) — simulates PostgreSQL storing a timestamptz
            // with explicit UTC offset.
            let mut from_pg = TimestampTz::from(dt.naive_utc());
            from_pg.set_offset(0);

            // Path C: From<DateTime<FixedOffset>> — the original offset path.
            // This stores the offset in extra bytes and adjusts datetime to local time.
            let from_offset = TimestampTz::from(dt);

            // All three represent the same UTC instant.
            prop_assert_eq!(from_naive, from_pg);
            prop_assert_eq!(from_naive, from_offset);

            // Serialized keys must be byte-identical.
            let va = DfValue::TimestampTz(from_naive);
            let vb = DfValue::TimestampTz(from_pg);
            let vc = DfValue::TimestampTz(from_offset);

            let sa = bincode::serialize(&*va.transform_for_serialized_key()).unwrap();
            let sb = bincode::serialize(&*vb.transform_for_serialized_key()).unwrap();
            let sc = bincode::serialize(&*vc.transform_for_serialized_key()).unwrap();

            prop_assert_eq!(&sa, &sb, "naive vs set_offset(0)");
            prop_assert_eq!(&sa, &sc, "naive vs From<DateTime<FixedOffset>>");
        }

        /// Property 1b: Varying subsecond_digits must not affect serialized keys.
        ///
        /// The same instant with different display precision (e.g. digits=0 from
        /// snapshot vs digits=6 from text coercion) must produce identical keys.
        #[proptest]
        fn serialized_key_ignores_subsecond_digits(
            #[strategy(arbitrary_naive_date_time())] ndt: NaiveDateTime,
            #[strategy(0u8..=6)] digits_a: u8,
            #[strategy(0u8..=6)] digits_b: u8,
        ) {
            let mut ts_a = TimestampTz::from(ndt);
            ts_a.set_subsecond_digits(digits_a);

            let mut ts_b = TimestampTz::from(ndt);
            ts_b.set_subsecond_digits(digits_b);

            let va = DfValue::TimestampTz(ts_a);
            let vb = DfValue::TimestampTz(ts_b);

            let sa = bincode::serialize(&*va.transform_for_serialized_key()).unwrap();
            let sb = bincode::serialize(&*vb.transform_for_serialized_key()).unwrap();

            prop_assert_eq!(
                sa,
                sb,
                "digits {} vs {} must serialize identically",
                digits_a,
                digits_b
            );
        }

        /// Property 2: normalize_for_key is idempotent.
        ///
        /// Applying normalization twice must produce the same bytes as applying it once.
        #[proptest]
        fn normalize_for_key_is_idempotent(ts: TimestampTz) {
            let once = ts.normalize_for_key();
            let twice = once.normalize_for_key();

            prop_assert_eq!(once.extra, twice.extra);
            prop_assert_eq!(once.inner, twice.inner);
        }

        /// Property 2b: normalize_for_key preserves the UTC instant.
        ///
        /// The point in time must not shift during normalization — only the
        /// representation (offset, subsecond_digits) changes.
        #[proptest]
        fn normalize_for_key_preserves_utc_instant(ts: TimestampTz) {
            prop_assume!(!ts.is_zero() && !ts.is_infinite());
            let normalized = ts.normalize_for_key();
            prop_assert_eq!(
                ts.to_chrono().unwrap().naive_utc(),
                normalized.to_chrono().unwrap().naive_utc(),
                "UTC instant must survive normalization"
            );
        }
    }
}
