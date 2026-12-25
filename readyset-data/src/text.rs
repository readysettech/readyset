use std::cmp::Ordering;
use std::convert::{TryFrom, TryInto};
use std::fmt;
use std::mem::MaybeUninit;
use std::num::{IntErrorKind, ParseIntError};
use std::str;
use std::str::FromStr;

use cidr::{IpCidr, IpInet};
use lazy_static::lazy_static;
use readyset_decimal::Decimal;
use readyset_errors::{ReadySetError, ReadySetResult};
use regex::Regex;

use crate::dialect::SqlEngine;
use crate::{Array, Collation, DfType, DfValue, Dialect};

pub(crate) const TINYTEXT_WIDTH: usize = 14;

/// Parses a string the way PostgreSQL's `boolean` input function does: surrounding whitespace is
/// ignored, matching is case-insensitive, and any prefix of an accepted spelling is allowed, so
/// `t`, `tr`, `tru` and `true` all parse as true. A prefix has to single one spelling out, so a
/// bare `o` is invalid where `on` and `off` are not, and `1` and `0` are accepted only on their
/// own. Returns `None` for input PostgreSQL would reject.
fn parse_pg_bool(str: &str) -> Option<bool> {
    /// Every spelling PostgreSQL accepts, with the value it carries.
    const SPELLINGS: [(&str, bool); 6] = [
        ("true", true),
        ("false", false),
        ("yes", true),
        ("no", false),
        ("on", true),
        ("off", false),
    ];

    // PostgreSQL trims the C locale's whitespace, which is narrower than `str::trim`'s Unicode
    // definition: a non-breaking space is part of the value and makes it invalid.
    let trimmed = str.trim_matches(|c| matches!(c, ' ' | '\t' | '\n' | '\u{b}' | '\u{c}' | '\r'));

    match trimmed {
        "1" => Some(true),
        "0" => Some(false),
        // Anything else names a spelling by prefix, and only an unambiguous prefix names one:
        // sharing it with a second spelling is what rejects a bare `o` between `on` and `off`,
        // and empty input between all six.
        _ => {
            let mut named = None;
            for (spelling, value) in SPELLINGS {
                let matches_prefix = spelling
                    .as_bytes()
                    .get(..trimmed.len())
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case(trimmed.as_bytes()));
                if matches_prefix {
                    if named.is_some() {
                        return None;
                    }
                    named = Some(value);
                }
            }
            named
        }
    }
}

/// A nibble of [`Collation`], and a nibble of length (since length can never be greater than
/// [`TINYTEXT_WIDTH`])
#[repr(transparent)]
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
struct LenAndCollation(u8);

impl LenAndCollation {
    #[inline(always)]
    const fn new(len: u8, collation: Collation) -> Self {
        debug_assert!(len < 16);
        Self(len | ((collation as u8) << 4))
    }

    #[inline(always)]
    const fn len(self) -> u8 {
        self.0 & 0b00001111
    }

    #[inline(always)]
    fn collation(self) -> Collation {
        Collation::from_repr(self.0 >> 4).expect("Internal invariant maintained")
    }

    #[inline(always)]
    fn set_collation(&mut self, collation: Collation) {
        self.0 &= 0b00001111; // zero out the collation first
        self.0 |= (collation as u8) << 4;
    }
}

/// A cached collation hash. Zero is reserved as a "not yet computed" sentinel for values built
/// from a `const fn` context where the ICU-backed hash can't run. Real hashes equal to zero are
/// stored as one to keep the sentinel unambiguous.
#[repr(transparent)]
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
struct CachedCollationHash([u8; 8]);

impl CachedCollationHash {
    const UNINIT: Self = Self([0u8; 8]);

    #[inline(always)]
    const fn normalize(h: u64) -> u64 {
        if h == 0 {
            1
        } else {
            h
        }
    }

    #[inline]
    fn new(h: u64) -> Self {
        Self(Self::normalize(h).to_ne_bytes())
    }

    #[inline]
    fn get(self) -> Option<u64> {
        let v = u64::from_ne_bytes(self.0);
        if v == 0 {
            None
        } else {
            Some(v)
        }
    }
}

/// An optimized storage for very short strings
#[derive(Clone, Eq)]
pub struct TinyText {
    len_and_collation: LenAndCollation,
    t: [u8; TINYTEXT_WIDTH],
    collation_hash: CachedCollationHash,
}

#[derive(Debug)]
struct TextHeader {
    collation: Collation,
    collation_hash: u64,
}

/// A thin pointer over an `Arc<[u8]>`. Bytes are guaranteed to be valid UTF-8.
#[derive(Clone)]
pub struct Text {
    inner: triomphe::ThinArc<TextHeader, u8>,
}

impl TinyText {
    /// If a str can fit inside a `TinyText` returns new `TinyText` with that str.
    pub fn try_new(s: &str, collation: Collation) -> Result<Self, &'static str> {
        if s.len() > TINYTEXT_WIDTH {
            return Err("slice too long");
        }

        // For reasons I can't say using MaybeUninit::zeroed() is much faster
        // than assigning an array of zeroes (which uses memset instead). Don't remove
        // this without benchmarking (or at least looking at godbolt first).
        // SAFETY: it is safe because u8 is a zeroable type
        let mut t: [u8; TINYTEXT_WIDTH] = unsafe { MaybeUninit::zeroed().assume_init() };
        t[..s.len()].copy_from_slice(s.as_bytes());
        Ok(TinyText {
            len_and_collation: LenAndCollation::new(s.len() as _, collation),
            t,
            collation_hash: CachedCollationHash::new(collation.key_hash(s)),
        })
    }

    #[allow(clippy::len_without_is_empty)]
    pub const fn len(&self) -> u8 {
        self.len_and_collation.len()
    }

    /// Extracts a string slice containing the entire `TinyText`.
    #[inline]
    pub fn as_str(&self) -> &str {
        // SAFETY: Always safe, because we always validate when constructing
        unsafe { std::str::from_utf8_unchecked(self.as_bytes()) }
    }

    /// Extract the underlying slice
    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.t[..self.len() as usize]
    }

    /// A convenience method to create constant ASCII `TinyText`
    /// NOTE: this is not implemented as trait, so it can be a `const fn`
    pub const fn from_arr<const N: usize>(arr: &[u8; N]) -> Self {
        let mut t = [0u8; TINYTEXT_WIDTH];
        let mut i = 0;
        // We are limited by the constructs we can use in a const fn, so nothing fancier
        // than a while loop
        while i < arr.len() && i < TINYTEXT_WIDTH {
            if arr[i] > 127 {
                // If not an ascii character, stop
                break;
            }
            t[i] = arr[i];
            i += 1;
        }

        TinyText {
            len_and_collation: LenAndCollation::new(i as u8, Collation::Utf8),
            t,
            collation_hash: CachedCollationHash::UNINIT,
        }
    }

    /// Create a new `TinyText` by copying a byte slice.
    /// Errors if slice is too long.
    ///
    /// # Panics
    ///
    /// Panics if not valid UTF-8.
    #[inline]
    pub fn from_slice(v: &[u8], collation: Collation) -> Result<Self, &'static str> {
        if v.len() > TINYTEXT_WIDTH {
            return Err("slice too long");
        }

        let s = str::from_utf8(v).expect("Must always be UTF8");

        // For reasons I can't say using MaybeUninit::zeroed() is much faster
        // than assigning an array of zeroes (which uses memset instead). Don't remove
        // this without benchmarking (or at least looking at godbolt first).
        // SAFETY: it is safe because u8 is a zeroable type
        let mut t: [u8; TINYTEXT_WIDTH] = unsafe { MaybeUninit::zeroed().assume_init() };
        t[..v.len()].copy_from_slice(v);
        Ok(TinyText {
            len_and_collation: LenAndCollation::new(v.len() as _, collation),
            t,
            collation_hash: CachedCollationHash::new(collation.key_hash(s)),
        })
    }

    /// Create a new `TinyText` from a precomputed collation hash and bytes. Used to reconstruct
    /// a `TinyText` from a serialized form without recomputing the hash.
    ///
    /// # Safety
    ///
    /// `v` must contain valid UTF-8 and `collation_hash` must equal `collation.key_hash(v)`.
    #[inline]
    pub(crate) unsafe fn from_parts(
        collation: Collation,
        collation_hash: u64,
        v: &[u8],
    ) -> Result<Self, &'static str> {
        if v.len() > TINYTEXT_WIDTH {
            return Err("slice too long");
        }
        // SAFETY: it is safe because u8 is a zeroable type
        let mut t: [u8; TINYTEXT_WIDTH] = unsafe { MaybeUninit::zeroed().assume_init() };
        t[..v.len()].copy_from_slice(v);
        Ok(TinyText {
            len_and_collation: LenAndCollation::new(v.len() as _, collation),
            t,
            collation_hash: CachedCollationHash::new(collation_hash),
        })
    }

    /// Set the collation on this [`TinyText`]
    #[inline]
    pub fn set_collation(&mut self, collation: Collation) {
        self.len_and_collation.set_collation(collation);
        self.collation_hash = CachedCollationHash::new(collation.key_hash(self.as_str()));
    }

    /// Returns the configured collation for this [`TinyText`].
    #[inline]
    pub fn collation(&self) -> Collation {
        self.len_and_collation.collation()
    }

    /// Returns a hash of the collation sort key.
    #[inline]
    pub fn collation_hash(&self) -> u64 {
        self.collation_hash.get().unwrap_or_else(|| {
            CachedCollationHash::normalize(self.collation().key_hash(self.as_str()))
        })
    }

    /// Compute the collation sort key for this text.  Keys compare bytewise the same as with
    /// `Ord` on the original strings.
    pub fn collation_key(&self) -> Box<[u8]> {
        self.collation().key(self.as_str())
    }
}

impl AsRef<str> for TinyText {
    fn as_ref(&self) -> &str {
        // SAFETY: It got in here, so it's valid.
        unsafe { std::str::from_utf8_unchecked(&self.t) }
    }
}

impl PartialEq for TinyText {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl PartialOrd for TinyText {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TinyText {
    fn cmp(&self, other: &Self) -> Ordering {
        self.collation().compare(self, other)
    }
}

impl Text {
    /// Returns the underlying byte slice
    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.inner.slice
    }

    /// Returns the underlying byte slice as an `str`
    #[inline]
    pub fn as_str(&self) -> &str {
        // SAFETY: every constructor validates UTF-8, so `as_bytes()` is always valid UTF-8.
        unsafe { std::str::from_utf8_unchecked(self.as_bytes()) }
    }

    /// Create a new `Text` with the given collation by copying a byte slice.
    ///
    /// # Safety
    ///
    /// `v` must contain valid UTF-8.
    #[inline]
    pub unsafe fn from_slice(v: &[u8], collation: Collation) -> Self {
        // SAFETY: caller guarantees `v` is valid UTF-8.
        let s = unsafe { std::str::from_utf8_unchecked(v) };
        let collation_hash = collation.key_hash(s);
        Self {
            inner: triomphe::ThinArc::from_header_and_slice(
                TextHeader {
                    collation,
                    collation_hash,
                },
                v,
            ),
        }
    }

    /// Create a new `Text` with the given collation by copying a str
    #[inline]
    pub fn from_str_with_collation(s: &str, collation: Collation) -> Self {
        // SAFETY: a `str` always contains valid UTF-8.
        unsafe { Self::from_slice(s.as_bytes(), collation) }
    }

    /// Create a new `Text` from a precomputed collation hash and bytes — used to reconstruct a
    /// `Text` from a serialized form without recomputing the hash.
    ///
    /// # Safety
    ///
    /// `v` must contain valid UTF-8 and `collation_hash` must equal `collation.key_hash(v)`.
    #[inline]
    pub(crate) unsafe fn from_parts(collation: Collation, collation_hash: u64, v: &[u8]) -> Self {
        Self {
            inner: triomphe::ThinArc::from_header_and_slice(
                TextHeader {
                    collation,
                    collation_hash,
                },
                v,
            ),
        }
    }

    /// Return the configured collation on this [`Text`] value
    pub fn collation(&self) -> Collation {
        self.inner.header.header.collation
    }

    /// Return a 64-bit fingerprint of the collation sort key. Equal strings under the configured
    /// collation produce the same fingerprint.
    pub fn collation_hash(&self) -> u64 {
        self.inner.header.header.collation_hash
    }

    /// Compute the collation sort key for this text.  Keys compare bytewise the same as with
    /// `Ord` on the original strings.
    pub fn collation_key(&self) -> Box<[u8]> {
        self.collation().key(self.as_str())
    }
}

impl TryFrom<&[u8]> for Text {
    type Error = std::str::Utf8Error;

    fn try_from(t: &[u8]) -> Result<Self, Self::Error> {
        std::str::from_utf8(t).map(Into::into)
    }
}

impl From<&str> for Text {
    fn from(t: &str) -> Self {
        Self::from_str_with_collation(t, Collation::Utf8)
    }
}

impl PartialOrd for Text {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Text {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Ord for Text {
    fn cmp(&self, other: &Self) -> Ordering {
        self.collation().compare(self.as_str(), other.as_str())
    }
}

impl Eq for Text {}

impl fmt::Debug for Text {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self.as_str())?;
        write!(f, " ({:?})", self.collation())?;
        Ok(())
    }
}

impl fmt::Debug for TinyText {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self.as_str())?;
        write!(f, " ({:?})", self.collation())?;
        Ok(())
    }
}

impl From<Text> for DfValue {
    fn from(text: Text) -> DfValue {
        DfValue::Text(text)
    }
}

impl From<TinyText> for DfValue {
    fn from(text: TinyText) -> DfValue {
        DfValue::TinyText(text)
    }
}

/// Reads a uuid the way Postgres does: 32 hex digits, optionally in braces, with one hyphen
/// allowed after any group of four digits but the last.
pub fn parse_uuid(text: &str) -> Option<uuid::Uuid> {
    let mut rest = match text.strip_prefix('{') {
        Some(braced) => braced.strip_suffix('}')?,
        None => text,
    }
    .as_bytes();
    let digit = |c: u8| char::from(c).to_digit(16);
    let mut bytes = [0; 16];
    for (i, byte) in bytes.iter_mut().enumerate() {
        let [high, low, tail @ ..] = rest else {
            return None;
        };
        *byte = (digit(*high)? * 16 + digit(*low)?) as u8;
        rest = tail;
        if i % 2 == 1 && i < 15 {
            rest = rest.strip_prefix(b"-").unwrap_or(rest);
        }
    }
    rest.is_empty().then(|| uuid::Uuid::from_bytes(bytes))
}

/// This trait implements text to DfValue coercion for any DfValue
/// that can be converted to an str. Currently this is just Text and TinyText, but should also be
/// implemented for ByteArray in the future.
pub(crate) trait TextCoerce: Sized + Clone + Into<DfValue> {
    /// Get the inner str from the DfValue
    fn try_str(&self) -> ReadySetResult<&str>;

    /// The collation of the text
    fn collation(&self) -> Collation;

    /// Print the DfValue name for error reporting
    fn type_name() -> String;

    /// A convenience constructor for a coercion error from this type
    fn coerce_err<D: ToString>(ty: &DfType, deets: D) -> ReadySetError {
        ReadySetError::DfValueConversionError {
            src_type: Self::type_name(),
            target_type: format!("{ty:?}"),
            details: deets.to_string(),
        }
    }

    /// A convenience integer parser that ignores non-numeric suffixes and differentiates between
    /// out of bounds errors and other parse errors
    fn parse_int<I>(str: &str, ty: &DfType) -> ReadySetResult<DfValue>
    where
        I: FromStr<Err = ParseIntError> + Into<DfValue>,
    {
        lazy_static! {
            static ref NUMERIC_PREFIX: Regex = Regex::new(r"^[[:space:]]*([+-]?\d+).*$").unwrap();
        }

        let numeric_prefix = NUMERIC_PREFIX
            .captures(str)
            .map(|caps| caps.get(1).expect("Regex has one capture group").as_str())
            .unwrap_or(str);

        match numeric_prefix.parse::<I>() {
            Ok(i) => Ok(i.into()),
            Err(e)
                if *e.kind() == IntErrorKind::PosOverflow
                    || *e.kind() == IntErrorKind::NegOverflow =>
            {
                Err(Self::coerce_err(ty, "out of bounds"))
            }
            Err(e) => Err(Self::coerce_err(ty, e)),
        }
    }

    /// Parses text as a float. Postgres parses the whole string, accepting `Infinity` and `NaN`
    /// along with their `inf`/`nan` abbreviations, and rejects anything it cannot parse in full.
    /// MySQL, and an unknown dialect, take the leading numeric prefix and yield zero when there is
    /// none.
    fn parse_float<F>(str: &str, ty: &DfType, dialect: Option<Dialect>) -> ReadySetResult<F>
    where
        F: FromStr + Default,
    {
        if dialect.map(|d| d.engine()) == Some(SqlEngine::PostgreSQL) {
            return str
                .trim()
                .parse::<F>()
                .map_err(|_| Self::coerce_err(ty, "invalid input syntax"));
        }

        lazy_static! {
            static ref FLOAT_PREFIX: Regex =
                Regex::new(r"^[[:space:]]*([+-]?(\d+\.?\d*|\d*\.\d+)([eE][+-]?\d+)?)").unwrap();
        }

        let numeric_prefix = FLOAT_PREFIX
            .captures(str)
            .map(|caps| caps.get(1).expect("Regex has one capture group").as_str());

        match numeric_prefix {
            Some(prefix) => Ok(prefix.parse::<F>().unwrap_or_default()),
            None => Ok(F::default()),
        }
    }

    /// Parses text as a date or timestamp. Only Postgres has `infinity` and `-infinity`, so MySQL
    /// rejects them as it does any other text that isn't a date.
    fn parse_timestamp(
        str: &str,
        ty: &DfType,
        dialect: Option<Dialect>,
    ) -> ReadySetResult<crate::TimestampTz> {
        let ts = str
            .trim()
            .parse::<crate::TimestampTz>()
            .map_err(|e| Self::coerce_err(ty, e))?;
        if ts.is_infinite() && dialect.map(|d| d.engine()) == Some(SqlEngine::MySQL) {
            return Err(Self::coerce_err(
                ty,
                "MySQL has no infinite dates or timestamps",
            ));
        }
        Ok(ts)
    }

    fn check_mediumint_bounds(v: DfValue, ty: &DfType) -> ReadySetResult<DfValue> {
        match v {
            DfValue::Int(i) => {
                if ((-1 << 23)..(1 << 23)).contains(&i) {
                    Ok(v)
                } else {
                    Err(Self::coerce_err(ty, "out of bounds"))
                }
            }
            DfValue::UnsignedInt(i) => {
                if i < (1 << 24) {
                    Ok(v)
                } else {
                    Err(Self::coerce_err(ty, "out of bounds"))
                }
            }
            _ => Err(Self::coerce_err(ty, "unsupported")),
        }
    }

    /// Coerce this type to a different DfValue.
    fn coerce_to(
        &self,
        to_ty: &DfType,
        from_ty: &DfType,
        dialect: Option<Dialect>,
    ) -> ReadySetResult<DfValue> {
        let mut str = self.try_str()?;
        // A char's trailing blanks are padding, which a conversion to a variable-length string
        // drops. A value with nothing to drop keeps its storage when the target already fits it.
        if from_ty.is_char() && matches!(to_ty, DfType::Text(_) | DfType::VarChar(..)) {
            let trimmed = str.trim_end_matches(' ');
            if trimmed.len() == str.len() {
                let fits = match *to_ty {
                    DfType::Text(c) => self.collation() == c,
                    DfType::VarChar(l, c) => {
                        self.collation() == c && l as usize >= str.chars().count()
                    }
                    _ => false,
                };
                if fits {
                    return Ok(self.clone().into());
                }
            }
            str = trimmed;
        }

        match *to_ty {
            DfType::Unknown => Ok(DfValue::from(str)),
            DfType::Bool => match dialect.map(|d| d.engine()) {
                Some(SqlEngine::PostgreSQL) => {
                    parse_pg_bool(str).map(DfValue::from).ok_or_else(|| {
                        Self::coerce_err(
                            to_ty,
                            format!("invalid input syntax for type boolean: {str:?}"),
                        )
                    })
                }
                _ => Ok(DfValue::from(!str.is_empty())),
            },

            DfType::Text(collation) => Ok(DfValue::from_str_and_collation(str, collation)),

            DfType::VarChar(l, collation) if l as usize >= str.chars().count() => {
                // VarChar, but length is sufficient to store current string
                Ok(DfValue::from_str_and_collation(str, collation))
            }

            DfType::Char(l, collation) if l as usize == str.chars().count() => {
                // Char, but length is same as current string
                Ok(DfValue::from_str_and_collation(self.try_str()?, collation))
            }

            DfType::Char(l, collation) if l as usize > str.chars().count() => {
                // Char, but length is greater than the current string, have to pad with whitespace
                let mut new_string = String::with_capacity(l as usize);
                new_string += str;
                new_string.extend(std::iter::repeat_n(' ', l as usize - str.chars().count()));
                Ok(DfValue::from_str_and_collation(
                    new_string.as_str(),
                    collation,
                ))
            }

            DfType::VarChar(l, collation) | DfType::Char(l, collation) => {
                // String is too long, so have to truncate and allocate a new one
                // TODO: can we do something smarter, like keep a len field, and clone the existing
                // Arc?
                // TODO: avoiding the extra String allocation here would be *nice*, but it's
                // annoying
                Ok(DfValue::from_str_and_collation(
                    str.chars().take(l as _).collect::<String>().as_str(),
                    collation,
                ))
            }

            DfType::Blob => Ok(DfValue::ByteArray(str.as_bytes().to_vec().into())),

            DfType::Binary(l) if l as usize == str.len() => {
                // Binary is sufficient to store whole string
                Ok(DfValue::ByteArray(str.as_bytes().to_vec().into()))
            }

            DfType::Binary(l) if l as usize > str.len() => {
                // Binary is longer than string, pad with zero bytes
                let mut new_vec = Vec::with_capacity(l as usize);
                new_vec.extend_from_slice(str.as_bytes());
                new_vec.extend(std::iter::repeat_n(0, l as usize - str.len()));
                Ok(DfValue::ByteArray(new_vec.into()))
            }

            DfType::VarBinary(l) if l as usize >= str.len() => {
                // VarBinary is sufficient to store whole string
                Ok(DfValue::ByteArray(str.as_bytes().to_vec().into()))
            }

            DfType::Binary(l) | DfType::VarBinary(l) => {
                // Binary is shorter than string, truncate and convert
                Ok(DfValue::ByteArray(
                    str.as_bytes()[..l as usize].to_vec().into(),
                ))
            }

            // The date keeps the calendar day as written and drops any offset, matching Postgres.
            DfType::Date => Self::parse_timestamp(str, to_ty, dialect).and_then(|ts| {
                if ts.is_zero() || ts.is_infinite() {
                    ts.coerce_to(to_ty)
                } else {
                    Ok(DfValue::TimestampTz(ts.to_chrono()?.date_naive().into()))
                }
            }),

            DfType::Timestamp { .. } | DfType::DateTime { .. } => {
                Self::parse_timestamp(str, to_ty, dialect).and_then(|ts| ts.coerce_to(to_ty))
            }

            DfType::TimestampTz { .. } => {
                Self::parse_timestamp(str, to_ty, dialect).map(DfValue::TimestampTz)
            }

            DfType::TinyInt => Self::parse_int::<i8>(str, to_ty),
            DfType::UnsignedTinyInt => Self::parse_int::<u8>(str, to_ty),
            DfType::SmallInt => Self::parse_int::<i16>(str, to_ty),
            DfType::UnsignedSmallInt => Self::parse_int::<u16>(str, to_ty),
            DfType::MediumInt => Self::parse_int::<i32>(str, to_ty)
                .and_then(|v| Self::check_mediumint_bounds(v, to_ty)),
            DfType::UnsignedMediumInt => Self::parse_int::<u32>(str, to_ty)
                .and_then(|v| Self::check_mediumint_bounds(v, to_ty)),
            DfType::Int => Self::parse_int::<i32>(str, to_ty),
            DfType::UnsignedInt => Self::parse_int::<u32>(str, to_ty),
            DfType::BigInt => Self::parse_int::<i64>(str, to_ty),
            DfType::UnsignedBigInt => Self::parse_int::<u64>(str, to_ty),

            DfType::Json | DfType::Jsonb => {
                // Currently just validates the json
                // TODO: this is very very wrong as there is no guarantee two equal json objects
                // will be string equal, quite the opposite actually. And we can't
                // just "normalize the json" as we do for MAC and UUID.
                str.parse::<serde_json::Value>()
                    .map_err(|e| Self::coerce_err(to_ty, e))?;
                Ok(self.clone().into())
            }

            DfType::MacAddr => {
                // Since MAC addresses can be represented in many ways, if we want to store them as
                // a string, we have to at least normalize to the same representation.
                // I.e. we want to make sure that:
                // '08:00:2b:01:02:03'
                // '08-00-2b-01-02-03'
                // '08002b:010203'
                // '08002b-010203'
                // '0800.2b01.0203'
                // '08002b010203' are equal
                let mut mac = str
                    .parse::<eui48::MacAddress>()
                    .map_err(|e| Self::coerce_err(to_ty, e))?
                    .to_string(eui48::MacAddressFormat::HexString);
                mac.make_ascii_lowercase(); // Same as postgres style
                if mac.as_str() == str {
                    Ok(self.clone().into())
                } else {
                    Ok(mac.into())
                }
            }

            DfType::Inet => {
                // Since Inet addresses can be represented in many ways, if we want to store them as
                // a string, we have to at least normalize to the same representation.
                // I.e. we want to make sure that:
                // '0::beef',
                // '0:0::beef', and
                // '::beef' are equal
                let ip = str
                    .parse::<IpInet>()
                    .map_err(|e| Self::coerce_err(to_ty, e))?
                    .to_string();
                Ok(ip.into())
            }

            DfType::Cidr => {
                let cidr = str
                    .parse::<IpCidr>()
                    .map_err(|e| Self::coerce_err(to_ty, e))?;
                Ok(format!("{cidr:#}").into())
            }

            DfType::Uuid => {
                // Store the uuid the way Postgres writes it, lowercase with hyphens, so that two
                // spellings of the same uuid compare equal.
                let uuid = parse_uuid(str)
                    .ok_or_else(|| Self::coerce_err(to_ty, "invalid input syntax for type uuid"))?
                    .to_string();

                if uuid.as_str() == str {
                    Ok(self.clone().into())
                } else {
                    Ok(uuid.into())
                }
            }

            DfType::Time { .. } => match str.parse::<mysql_time::MySqlTime>() {
                Ok(t) => Ok(DfValue::Time(t)),
                Err(mysql_time::ConvertError::ParseError) => Ok(DfValue::Time(Default::default())),
                Err(e) => Err(Self::coerce_err(to_ty, e)),
            },

            DfType::Float => Self::parse_float::<f32>(str, to_ty, dialect)?.try_into(),

            DfType::Double => Self::parse_float::<f64>(str, to_ty, dialect)?.try_into(),

            DfType::Numeric { .. } => Ok(str
                .parse::<Decimal>()
                .map_err(|e| Self::coerce_err(to_ty, e))?
                .into()),

            DfType::Array(ref member_ty) => Ok(DfValue::from(Array::parse_as(str, member_ty)?)),

            DfType::Enum { ref variants, .. } => {
                if let Some(i) = variants.iter().position(|variant| variant == str) {
                    // MySQL enums use 1-based indexing since a value of 0 is reserved for string
                    // values that do not correspond to valid enum elements. Also, no need to check
                    // for overflow here since enum values can only be 16 bits wide (or maybe 32
                    // bits in Postgres, but that's still TBD depending on how we end up
                    // implementing PG enums).
                    Ok(DfValue::UnsignedInt(i as u64 + 1))
                } else {
                    Ok(DfValue::UnsignedInt(0))
                }
            }

            DfType::Bit(_)
            | DfType::VarBit(_)
            | DfType::Row(_)
            | DfType::Point
            | DfType::PostgisPoint
            | DfType::PostgisPolygon
            | DfType::Tsvector => Err(Self::coerce_err(to_ty, "Not allowed")),
        }
    }
}

impl TextCoerce for TinyText {
    fn try_str(&self) -> ReadySetResult<&str> {
        Ok(self.as_str())
    }

    fn collation(&self) -> Collation {
        TinyText::collation(self)
    }

    fn type_name() -> String {
        "TinyText".into()
    }
}

impl TextCoerce for Text {
    fn try_str(&self) -> ReadySetResult<&str> {
        Ok(self.as_str())
    }

    fn collation(&self) -> Collation {
        Text::collation(self)
    }

    fn type_name() -> String {
        "Text".into()
    }
}

#[cfg(test)]
mod tests {
    use proptest::prop_assume;
    use test_strategy::proptest;
    use test_utils::tags;

    use super::*;
    use crate::Collation;

    fn coerce_double(text: &str, dialect: Dialect) -> ReadySetResult<DfValue> {
        DfValue::from(text).coerce_to_with_dialect(&DfType::Double, &DfType::Unknown, dialect)
    }

    fn coerce_bool(text: &str, dialect: Dialect) -> ReadySetResult<DfValue> {
        DfValue::from(text).coerce_to_with_dialect(&DfType::Bool, &DfType::Unknown, dialect)
    }

    /// Postgres parses `infinity` as a date or timestamp; MySQL has no such value.
    #[test]
    fn text_infinity_to_date_and_timestamp() {
        let date_types = [
            DfType::Date,
            DfType::Timestamp {
                subsecond_digits: 6,
            },
            DfType::DateTime {
                subsecond_digits: 6,
            },
            DfType::TimestampTz {
                subsecond_digits: 6,
            },
        ];
        for ty in &date_types {
            for text in ["infinity", "-infinity"] {
                let pg = DfValue::from(text)
                    .coerce_to_with_dialect(ty, &DfType::Unknown, Dialect::DEFAULT_POSTGRESQL)
                    .unwrap();
                let DfValue::TimestampTz(ts) = pg else {
                    panic!("{ty:?}: unexpected {pg:?}");
                };
                assert!(ts.is_infinite(), "{ty:?}");

                DfValue::from(text)
                    .coerce_to_with_dialect(ty, &DfType::Unknown, Dialect::DEFAULT_MYSQL)
                    .unwrap_err();
            }
        }
    }

    /// Verified against PostgreSQL 15.
    #[test]
    fn text_to_bool_postgres() {
        for text in [
            "t", "tr", "tru", "true", "TRUE", "True", "y", "ye", "yes", "YES", "on", "ON", "1",
            " true ", "\ttrue\n",
        ] {
            assert_eq!(
                coerce_bool(text, Dialect::DEFAULT_POSTGRESQL).unwrap(),
                DfValue::from(true),
                "{text:?} should parse as true"
            );
        }

        for text in [
            "f", "fa", "fal", "fals", "false", "FALSE", "False", "n", "no", "NO", "of", "off",
            "OFF", "0", " false ",
        ] {
            assert_eq!(
                coerce_bool(text, Dialect::DEFAULT_POSTGRESQL).unwrap(),
                DfValue::from(false),
                "{text:?} should parse as false"
            );
        }

        // A bare `o` is ambiguous between `on` and `off`, and a non-breaking space is part of the
        // value rather than trimmed, so both are invalid input.
        for text in [
            "",
            " ",
            "banana",
            "truex",
            "2",
            "01",
            "tt",
            "yesno",
            "o",
            "O",
            "\u{a0}true",
        ] {
            assert!(
                coerce_bool(text, Dialect::DEFAULT_POSTGRESQL).is_err(),
                "{text:?} should be rejected"
            );
        }
    }

    /// Pins MySQL's existing behavior, where any non-empty string is true, so that the PostgreSQL
    /// parsing above is visibly scoped to PostgreSQL. MySQL itself converts a string in boolean
    /// context numerically, making `'0'` and `'banana'` both false, so the values below record a
    /// divergence rather than fidelity; a MySQL-side fix should expect to change them.
    #[test]
    fn text_to_bool_mysql() {
        for (text, expected) in [("", false), ("false", true), ("0", true), ("banana", true)] {
            assert_eq!(
                coerce_bool(text, Dialect::DEFAULT_MYSQL).unwrap(),
                DfValue::from(expected),
                "incorrect result for {text:?}"
            );
        }
    }

    /// Verified against PostgreSQL 15.
    #[test]
    fn text_to_float_postgres_accepts_non_finite() {
        for (text, expected) in [
            ("NaN", f64::NAN),
            ("nan", f64::NAN),
            ("NAN", f64::NAN),
            ("Infinity", f64::INFINITY),
            ("infinity", f64::INFINITY),
            ("INFINITY", f64::INFINITY),
            ("inf", f64::INFINITY),
            ("Inf", f64::INFINITY),
            ("+inf", f64::INFINITY),
            ("  inf  ", f64::INFINITY),
            ("-inf", f64::NEG_INFINITY),
            ("-Infinity", f64::NEG_INFINITY),
        ] {
            assert_eq!(
                coerce_double(text, Dialect::DEFAULT_POSTGRESQL).unwrap(),
                DfValue::Double(expected),
                "{text:?}"
            );
        }
    }

    #[test]
    fn text_to_float_postgres_rejects_unparseable() {
        for text in ["hello", "12abc", "", "1.2.3"] {
            assert!(
                coerce_double(text, Dialect::DEFAULT_POSTGRESQL).is_err(),
                "{text:?} should not parse"
            );
        }
    }

    /// Verified against MySQL 8.0.46.
    #[test]
    fn text_to_float_mysql_takes_numeric_prefix() {
        for (text, expected) in [
            ("12abc", 12.0),
            ("hello", 0.0),
            ("", 0.0),
            ("NaN", 0.0),
            ("Infinity", 0.0),
            ("1.5", 1.5),
        ] {
            assert_eq!(
                coerce_double(text, Dialect::DEFAULT_MYSQL).unwrap(),
                DfValue::Double(expected),
                "{text:?}"
            );
        }
    }

    #[test]
    fn text_to_float_without_dialect_is_lenient() {
        assert_eq!(
            DfValue::from("hello")
                .coerce_to(&DfType::Double, &DfType::Unknown)
                .unwrap(),
            DfValue::Double(0.0)
        );
        assert_eq!(
            DfValue::from("12abc")
                .coerce_to(&DfType::Double, &DfType::Unknown)
                .unwrap(),
            DfValue::Double(12.0)
        );
    }

    mod len_and_collation {
        use super::*;

        #[tags(no_retry)]
        #[proptest]
        fn len_round_trip(mut len: u8) {
            len &= 0b00001111;
            let lc = LenAndCollation::new(len, Collation::Utf8);
            assert_eq!(lc.len(), len);
        }

        #[tags(no_retry)]
        #[proptest]
        fn collation_round_trip(mut len: u8, collation: Collation) {
            len &= 0b00001111;
            let lc = LenAndCollation::new(len, collation);
            assert_eq!(lc.len(), len);
            assert_eq!(lc.collation(), collation);
        }

        #[tags(no_retry)]
        #[proptest]
        fn set_collation_round_trip(mut len: u8, collation: Collation) {
            len &= 0b00001111;
            let mut lc = LenAndCollation::new(len, Collation::Utf8);
            assert_eq!(lc.len(), len);

            lc.set_collation(collation);
            assert_eq!(lc.len(), len);
            assert_eq!(lc.collation(), collation);
        }
    }

    #[tags(no_retry)]
    #[proptest]
    fn tiny_str_round_trip(#[strategy("[a-bA-B0-9]{0,14}")] s: String) {
        let tt = TinyText::try_new(s.as_str(), Collation::Utf8).unwrap();
        assert_eq!(tt.as_str(), s);
    }

    #[tags(no_retry)]
    #[proptest]
    fn text_str_round_trip(s: String) {
        let t: Text = s.as_str().into();
        assert_eq!(t.as_str(), s);
    }

    #[tags(no_retry)]
    #[proptest]
    fn text_collation_round_trip(s: String, c: Collation) {
        let t = Text::from_str_with_collation(&s, c);
        assert_eq!(t.collation(), c);
    }

    #[test]
    #[should_panic]
    fn tiny_text_panics_non_utf8() {
        let s = [255, 255, 255, 255];
        TinyText::from_slice(&s, Collation::Utf8).expect("ok");
    }

    #[test]
    fn char_to_variable_length_text_drops_padding() {
        let char3 = DfType::Char(3, Collation::Utf8);
        let padded = DfValue::from("ch ");
        assert_eq!(
            padded.coerce_to(&DfType::DEFAULT_TEXT, &char3).unwrap(),
            DfValue::from("ch")
        );
        assert_eq!(
            padded
                .coerce_to(&DfType::VarChar(10, Collation::Utf8), &char3)
                .unwrap(),
            DfValue::from("ch")
        );
        // Blanks a text value holds are data, and a char keeps its padding.
        assert_eq!(
            padded
                .coerce_to(&DfType::DEFAULT_TEXT, &DfType::DEFAULT_TEXT)
                .unwrap(),
            DfValue::from("ch ")
        );
        assert_eq!(
            padded.coerce_to(&char3, &char3).unwrap(),
            DfValue::from("ch ")
        );
    }

    #[test]
    fn char_without_padding_keeps_its_text_storage() {
        let char20 = DfType::Char(20, Collation::Utf8);
        let value = DfValue::from("a string over fourteen bytes");
        let DfValue::Text(before) = &value else {
            panic!("expected a heap-backed text value");
        };
        for to_ty in [DfType::DEFAULT_TEXT, DfType::VarChar(40, Collation::Utf8)] {
            let DfValue::Text(after) = value.coerce_to(&to_ty, &char20).unwrap() else {
                panic!("expected a heap-backed text value");
            };
            assert!(std::ptr::eq(before.as_bytes(), after.as_bytes()));
        }
    }

    #[test]
    fn text_coercion() {
        // TEXT to TEXT coercions
        let text = DfValue::from("abcdefgh");
        assert_eq!(
            text.coerce_to(&DfType::Char(10, Collation::Utf8), &DfType::Unknown)
                .unwrap(),
            DfValue::from("abcdefgh  ")
        );
        assert_eq!(
            text.coerce_to(&DfType::Char(4, Collation::Utf8), &DfType::Unknown)
                .unwrap(),
            DfValue::from("abcd")
        );
        assert_eq!(
            text.coerce_to(&DfType::VarChar(10, Collation::Utf8), &DfType::Unknown)
                .unwrap(),
            DfValue::from("abcdefgh")
        );
        assert_eq!(
            text.coerce_to(&DfType::VarChar(4, Collation::Utf8), &DfType::Unknown)
                .unwrap(),
            DfValue::from("abcd")
        );

        // TEXT to BINARY
        assert_eq!(
            text.coerce_to(&DfType::Binary(10), &DfType::Unknown)
                .unwrap(),
            DfValue::ByteArray(b"abcdefgh\0\0".to_vec().into())
        );
        assert_eq!(
            text.coerce_to(&DfType::Binary(4), &DfType::Unknown)
                .unwrap(),
            DfValue::ByteArray(b"abcd".to_vec().into())
        );
        assert_eq!(
            text.coerce_to(&DfType::VarBinary(10), &DfType::Unknown)
                .unwrap(),
            DfValue::ByteArray(b"abcdefgh".to_vec().into())
        );
        assert_eq!(
            text.coerce_to(&DfType::VarBinary(4), &DfType::Unknown)
                .unwrap(),
            DfValue::ByteArray(b"abcd".to_vec().into())
        );

        // TEXT to INTEGER
        assert_eq!(
            DfValue::from("50")
                .coerce_to(&DfType::TinyInt, &DfType::Unknown)
                .unwrap(),
            DfValue::Int(50),
        );
        DfValue::from("500")
            .coerce_to(&DfType::TinyInt, &DfType::Unknown)
            .unwrap_err();
        assert_eq!(
            DfValue::from("-500")
                .coerce_to(&DfType::Int, &DfType::Unknown)
                .unwrap(),
            DfValue::Int(-500),
        );
        DfValue::from("-500")
            .coerce_to(&DfType::UnsignedInt, &DfType::Unknown)
            .unwrap_err();

        // TEXT to FLOAT
        assert_eq!(
            DfValue::from("50")
                .coerce_to(&DfType::Float, &DfType::Unknown)
                .unwrap(),
            DfValue::Float(50.0),
        );
        assert_eq!(
            DfValue::from("-50.5")
                .coerce_to(&DfType::Double, &DfType::Unknown)
                .unwrap(),
            DfValue::Double(-50.5),
        );

        // TEXT to UUID
        assert_eq!(
            DfValue::from("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")
                .coerce_to(&DfType::Uuid, &DfType::Unknown)
                .unwrap(),
            DfValue::from("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
        );
        assert_eq!(
            DfValue::from("A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11")
                .coerce_to(&DfType::Uuid, &DfType::Unknown)
                .unwrap(),
            DfValue::from("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
        );
        assert_eq!(
            DfValue::from("a0eebc999c0b4ef8bb6d6bb9bd380a11")
                .coerce_to(&DfType::Uuid, &DfType::Unknown)
                .unwrap(),
            DfValue::from("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
        );
        // Spellings Postgres reads as a uuid, then spellings it rejects.
        for s in [
            "a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11",
            "a0eebc99-9c0b4ef8-bb6d6bb9-bd380a11",
            "a0eebc999c0b-4ef8bb6d6bb9bd380a11",
            "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}",
            "{a0eebc999c0b4ef8bb6d6bb9bd380a11}",
            "{a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11}",
            "A0eEbC99-9C0b-4eF8-Bb6D-6Bb9bD380a11",
        ] {
            assert_eq!(
                DfValue::from(s)
                    .coerce_to(&DfType::Uuid, &DfType::Unknown)
                    .unwrap(),
                DfValue::from("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
                "{s}"
            );
        }
        for s in [
            "urn:uuid:a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            " a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11 ",
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1",
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a111",
            "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}",
            "{{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}}",
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11-",
            "-a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "a0eeb-c99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "a0eebc99--9c0b-4ef8-bb6d-6bb9bd380a11",
            "a0eebc99_9c0b_4ef8_bb6d_6bb9bd380a11",
            "g0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "",
            "{}",
        ] {
            let result = DfValue::from(s).coerce_to(&DfType::Uuid, &DfType::Unknown);
            assert!(result.is_err(), "{s}: {result:?}");
        }

        // TEXT to MAC
        assert_eq!(
            DfValue::from("08:00:2b:01:02:03")
                .coerce_to(&DfType::MacAddr, &DfType::Unknown)
                .unwrap(),
            DfValue::from("08:00:2b:01:02:03"),
        );
        // TEXT to MAC
        assert_eq!(
            DfValue::from("08-00-2b-01-02-03")
                .coerce_to(&DfType::MacAddr, &DfType::Unknown)
                .unwrap(),
            DfValue::from("08:00:2b:01:02:03"),
        );
        // TEXT to MAC
        assert_eq!(
            DfValue::from("08002b:010203")
                .coerce_to(&DfType::MacAddr, &DfType::Unknown)
                .unwrap(),
            DfValue::from("08:00:2b:01:02:03"),
        );
        // TEXT to MAC
        assert_eq!(
            DfValue::from("08002b-010203")
                .coerce_to(&DfType::MacAddr, &DfType::Unknown)
                .unwrap(),
            DfValue::from("08:00:2b:01:02:03"),
        );
        // TEXT to MAC
        assert_eq!(
            DfValue::from("0800.2b01.0203")
                .coerce_to(&DfType::MacAddr, &DfType::Unknown)
                .unwrap(),
            DfValue::from("08:00:2b:01:02:03"),
        );
        // TEXT to MAC
        assert_eq!(
            DfValue::from("08002b010203")
                .coerce_to(&DfType::MacAddr, &DfType::Unknown)
                .unwrap(),
            DfValue::from("08:00:2b:01:02:03"),
        );
        // TEXT to INET
        assert_eq!(
            DfValue::from("feed:0:0::beef")
                .coerce_to(&DfType::Inet, &DfType::Unknown)
                .unwrap(),
            DfValue::from("feed::beef")
        );
        // TEXT to INET (with netmask)
        assert_eq!(
            DfValue::from("feed:0:0::beef/32")
                .coerce_to(&DfType::Inet, &DfType::Unknown)
                .unwrap(),
            DfValue::from("feed::beef/32")
        );
        // TEXT to CIDR
        assert_eq!(
            DfValue::from("feed:0:0::/32")
                .coerce_to(&DfType::Cidr, &DfType::Unknown)
                .unwrap(),
            DfValue::from("feed::/32")
        );
        // TEXT to CIDR (Rejecting host bits)
        DfValue::from("feed:0:0::beef/32")
            .coerce_to(&DfType::Cidr, &DfType::Unknown)
            .unwrap_err();
        // TEXT to ENUM
        let enum_type = DfType::from_enum_variants(
            ["red", "yellow", "green"].into_iter().map(Into::into),
            None,
        );
        assert_eq!(
            DfValue::from("green")
                .coerce_to(&enum_type, &DfType::Unknown)
                .unwrap(),
            DfValue::UnsignedInt(3)
        );
        assert_eq!(
            DfValue::from("ultraviolet")
                .coerce_to(&enum_type, &DfType::Unknown)
                .unwrap(),
            DfValue::UnsignedInt(0)
        );
    }

    #[test]
    fn coerce_non_numeric_text_to_float() {
        // MySQL returns 0.0 for non-numeric strings cast to float/double
        assert_eq!(
            DfValue::from("hello")
                .coerce_to(&DfType::Float, &DfType::Unknown)
                .unwrap(),
            DfValue::Float(0.0),
        );
        assert_eq!(
            DfValue::from("hello")
                .coerce_to(&DfType::Double, &DfType::Unknown)
                .unwrap(),
            DfValue::Double(0.0),
        );
        assert_eq!(
            DfValue::from("")
                .coerce_to(&DfType::Double, &DfType::Unknown)
                .unwrap(),
            DfValue::Double(0.0),
        );
    }

    #[test]
    fn coerce_prefix_numeric_text_to_float() {
        // MySQL extracts the numeric prefix: "123abc" -> 123.0
        assert_eq!(
            DfValue::from("123abc")
                .coerce_to(&DfType::Double, &DfType::Unknown)
                .unwrap(),
            DfValue::Double(123.0),
        );
        assert_eq!(
            DfValue::from("  -45.67xyz")
                .coerce_to(&DfType::Double, &DfType::Unknown)
                .unwrap(),
            DfValue::Double(-45.67),
        );
        assert_eq!(
            DfValue::from("1.5e2junk")
                .coerce_to(&DfType::Float, &DfType::Unknown)
                .unwrap(),
            DfValue::Float(150.0),
        );
        assert_eq!(
            DfValue::from("+7.25rest")
                .coerce_to(&DfType::Double, &DfType::Unknown)
                .unwrap(),
            DfValue::Double(7.25),
        );
    }

    #[test]
    fn coerce_integer_prefix_text_to_integer() {
        assert_eq!(
            DfValue::from("5aaaa")
                .coerce_to(&DfType::Int, &DfType::DEFAULT_TEXT)
                .unwrap(),
            DfValue::UnsignedInt(5),
        );

        assert_eq!(
            DfValue::from("+5aaaa")
                .coerce_to(&DfType::Int, &DfType::DEFAULT_TEXT)
                .unwrap(),
            DfValue::UnsignedInt(5),
        );

        assert_eq!(
            DfValue::from("-5-aaaa")
                .coerce_to(&DfType::Int, &DfType::DEFAULT_TEXT)
                .unwrap(),
            DfValue::Int(-5),
        )
    }

    #[tags(no_retry)]
    #[proptest]
    fn coerce_value_to_citext(input: DfValue) {
        let result = input.coerce_to(&DfType::Text(Collation::Utf8Ci), &DfType::Unknown);
        prop_assume!(result.is_ok());
        prop_assume!(result.as_ref().unwrap().collation().is_some());

        assert_eq!(result.unwrap().collation(), Some(Collation::Utf8Ci));
    }

    #[test]
    fn mediumint_bounds_checks() {
        assert_eq!(
            DfValue::from("-8388608")
                .coerce_to(&DfType::MediumInt, &DfType::DEFAULT_TEXT)
                .unwrap(),
            DfValue::Int(-8388608),
        );

        DfValue::from("-8388609")
            .coerce_to(&DfType::MediumInt, &DfType::DEFAULT_TEXT)
            .unwrap_err();

        assert_eq!(
            DfValue::from("8388607")
                .coerce_to(&DfType::MediumInt, &DfType::DEFAULT_TEXT)
                .unwrap(),
            DfValue::UnsignedInt(8388607),
        );

        DfValue::from("8388608")
            .coerce_to(&DfType::MediumInt, &DfType::DEFAULT_TEXT)
            .unwrap_err();

        assert_eq!(
            DfValue::from("16777215")
                .coerce_to(&DfType::UnsignedMediumInt, &DfType::DEFAULT_TEXT)
                .unwrap(),
            DfValue::UnsignedInt(16777215),
        );

        DfValue::from("16777216")
            .coerce_to(&DfType::UnsignedMediumInt, &DfType::DEFAULT_TEXT)
            .unwrap_err();
    }

    #[test]
    fn text_to_timestamp_strips_timezone() {
        // REA-4147: coercing text with a timezone offset to TIMESTAMP (without tz)
        // should parse and then discard the timezone offset.
        let ts_type = DfType::Timestamp {
            subsecond_digits: 0,
        };
        let val = DfValue::from("2020-01-02 03:04:05+08:00")
            .coerce_to(&ts_type, &DfType::DEFAULT_TEXT)
            .unwrap();
        // The timezone should be ignored — the naive datetime is preserved as-is.
        assert_eq!(val.to_string(), "2020-01-02 03:04:05");

        // Same value without timezone should produce the same result.
        let val_no_tz = DfValue::from("2020-01-02 03:04:05")
            .coerce_to(&ts_type, &DfType::DEFAULT_TEXT)
            .unwrap();
        assert_eq!(val, val_no_tz);
    }

    #[test]
    fn text_to_datetime_converts_tz_to_utc() {
        // REA-6487: MySQL converts timezone-aware literals to session timezone
        // (assumed UTC) when storing as DATETIME.
        let dt_type = DfType::DateTime {
            subsecond_digits: 0,
        };

        // +08:00 offset: 03:04:05 in +08 = 19:04:05 UTC on the previous day.
        let val = DfValue::from("2020-01-02 03:04:05+08:00")
            .coerce_to(&dt_type, &DfType::DEFAULT_TEXT)
            .unwrap();
        assert_eq!(val.to_string(), "2020-01-01 19:04:05");

        // -05:00 offset: 03:04:05 in -05 = 08:04:05 UTC.
        let val = DfValue::from("2020-01-02 03:04:05-05:00")
            .coerce_to(&dt_type, &DfType::DEFAULT_TEXT)
            .unwrap();
        assert_eq!(val.to_string(), "2020-01-02 08:04:05");

        // +00:00 offset: already UTC, no change.
        let val = DfValue::from("2020-01-02 03:04:05+00:00")
            .coerce_to(&dt_type, &DfType::DEFAULT_TEXT)
            .unwrap();
        assert_eq!(val.to_string(), "2020-01-02 03:04:05");

        // No offset: treated as session timezone (UTC), no change.
        let val_no_tz = DfValue::from("2020-01-02 03:04:05")
            .coerce_to(&dt_type, &DfType::DEFAULT_TEXT)
            .unwrap();
        assert_eq!(val_no_tz.to_string(), "2020-01-02 03:04:05");

        // Subsecond digits + timezone offset + date/year boundary crossing.
        let dt_type_6 = DfType::DateTime {
            subsecond_digits: 6,
        };
        let val = DfValue::from("2020-01-01 00:30:00.123456+02:00")
            .coerce_to(&dt_type_6, &DfType::DEFAULT_TEXT)
            .unwrap();
        assert_eq!(val.to_string(), "2019-12-31 22:30:00.123456");
    }

    #[test]
    fn text_to_timestamptz_preserves_timezone() {
        // TimestampTz text coercion preserves the parsed timezone offset.
        let tstz_type = DfType::TimestampTz {
            subsecond_digits: 0,
        };
        let val = DfValue::from("2020-01-02 03:04:05+08:00")
            .coerce_to(&tstz_type, &DfType::DEFAULT_TEXT)
            .unwrap();
        // The offset is preserved in the parsed value.
        assert_eq!(val.to_string(), "2020-01-02 03:04:05+08:00");
    }
}
