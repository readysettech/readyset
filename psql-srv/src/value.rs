use std::error::Error;

use bit_vec::BitVec;
use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime};
use cidr::{IpCidr, IpInet};
use eui48::MacAddress;
use geo_types::{Point, Rect};
use pg_interval::Interval;
use postgres_types::{Date, FromSql, Kind, Timestamp, Type};
use readyset_data::{Array, PassThroughFormat, PostgresPath, Text, TinyText};
use readyset_decimal::Decimal;
use uuid::Uuid;

/// A PostgreSQL data value that can be received from, or sent to, a PostgreSQL frontend.
#[derive(Clone, Debug, PartialEq)]
pub enum PsqlValue {
    Null,
    Bool(bool),
    VarChar(Text),
    Name(Text),
    BpChar(Text),
    Char(i8),
    Int(i32),
    BigInt(i64),
    SmallInt(i16),
    Oid(u32),
    Double(f64),
    Float(f32),
    Numeric(Decimal),
    Text(Text),
    TinyText(TinyText),
    Timestamp(Timestamp<NaiveDateTime>),
    TimestampTz(Timestamp<DateTime<FixedOffset>>),
    Date(Date<NaiveDate>),
    Time(NaiveTime),
    ByteArray(Vec<u8>),
    MacAddress(MacAddress),
    Inet(IpInet),
    Cidr(IpCidr),
    Uuid(Uuid),
    Json(serde_json::Value),
    Jsonb(serde_json::Value),
    Bit(BitVec),
    VarBit(BitVec),
    Point(Point),
    Box(Rect),
    Interval(Interval),
    Path(PostgresPath),
    TsVector(Text),
    Array(Array, Type),
    /// An anonymous composite (`record`) value. The second element is the composite [`Type`], whose
    /// [`Kind::Composite`] fields give the type of each field in the same order.
    Row(Vec<PsqlValue>, Type),
    PassThrough(readyset_data::PassThrough),
}

impl<'a> FromSql<'a> for PsqlValue {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        match ty.kind() {
            Kind::Array(_) => Array::from_sql(ty, raw).map(|a| PsqlValue::Array(a, ty.clone())),
            Kind::Enum(_) => Text::try_from(raw)
                .map(PsqlValue::Text)
                .map_err(|e| e.into()),
            _ => match *ty {
                // Note we have arms here for every PsqlValue variant except OID. We have an OID
                // variant of PsqlValue defined, but we don't support that type, so we'll handle it
                // in the catchall passthrough arm at the end of this match block.
                Type::BOOL => bool::from_sql(ty, raw).map(PsqlValue::Bool),
                Type::VARCHAR => <&str>::from_sql(ty, raw).map(|s| PsqlValue::VarChar(s.into())),
                Type::NAME => <&str>::from_sql(ty, raw).map(|s| PsqlValue::Name(s.into())),
                Type::BPCHAR => <&str>::from_sql(ty, raw).map(|s| PsqlValue::BpChar(s.into())),
                Type::CHAR => i8::from_sql(ty, raw).map(PsqlValue::Char),
                Type::INT4 => i32::from_sql(ty, raw).map(PsqlValue::Int),
                Type::INT8 => i64::from_sql(ty, raw).map(PsqlValue::BigInt),
                Type::INT2 => i16::from_sql(ty, raw).map(PsqlValue::SmallInt),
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
                | Type::REGTYPE => u32::from_sql(ty, raw).map(PsqlValue::Oid),
                Type::FLOAT8 => f64::from_sql(ty, raw).map(PsqlValue::Double),
                Type::FLOAT4 => f32::from_sql(ty, raw).map(PsqlValue::Float),
                Type::NUMERIC => Decimal::from_sql(ty, raw).map(PsqlValue::Numeric),
                Type::TEXT => <&str>::from_sql(ty, raw).map(|s| PsqlValue::Text(s.into())),
                Type::TIMESTAMP => {
                    Timestamp::<NaiveDateTime>::from_sql(ty, raw).map(PsqlValue::Timestamp)
                }
                Type::TIMESTAMPTZ => Timestamp::<DateTime<FixedOffset>>::from_sql(ty, raw)
                    .map(PsqlValue::TimestampTz),
                Type::DATE => Date::<NaiveDate>::from_sql(ty, raw).map(PsqlValue::Date),
                Type::TIME => NaiveTime::from_sql(ty, raw).map(PsqlValue::Time),
                Type::BYTEA => <Vec<u8>>::from_sql(ty, raw).map(PsqlValue::ByteArray),
                Type::MACADDR => MacAddress::from_sql(ty, raw).map(PsqlValue::MacAddress),
                Type::INET => IpInet::from_sql(ty, raw).map(PsqlValue::Inet),
                Type::CIDR => IpCidr::from_sql(ty, raw).map(PsqlValue::Cidr),
                Type::UUID => Uuid::from_sql(ty, raw).map(PsqlValue::Uuid),
                Type::JSON => serde_json::Value::from_sql(ty, raw).map(PsqlValue::Json),
                Type::JSONB => serde_json::Value::from_sql(ty, raw).map(PsqlValue::Jsonb),
                Type::BIT => BitVec::from_sql(ty, raw).map(PsqlValue::Bit),
                Type::VARBIT => BitVec::from_sql(ty, raw).map(PsqlValue::VarBit),
                Type::POINT => Point::from_sql(ty, raw).map(PsqlValue::Point),
                Type::BOX => Rect::from_sql(ty, raw).map(PsqlValue::Box),
                Type::PATH => PostgresPath::from_sql(ty, raw).map(PsqlValue::Path),
                Type::INTERVAL => <Interval as FromSql>::from_sql(ty, raw).map(PsqlValue::Interval),
                _ => Ok(PsqlValue::PassThrough(readyset_data::PassThrough {
                    ty: ty.clone(),
                    format: PassThroughFormat::Binary,
                    data: Box::from(raw),
                })),
            },
        }
    }

    fn from_sql_null(_: &Type) -> Result<Self, Box<dyn Error + Sync + Send>> {
        Ok(PsqlValue::Null)
    }

    fn accepts(_: &Type) -> bool {
        true // Anything we don't support, we can still wrap in PsqlValue::PassThrough
    }
}
