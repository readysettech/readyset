use std::convert::{TryFrom, TryInto};

use cidr::{IpCidr, IpInet};
use eui48::MacAddress;
use postgres_types::Kind;
use ps::PsqlValue;
use ps::util::type_is_oid;
use psql_srv as ps;
use readyset_data::{
    Array, DfValue, map_timestamp, map_timestamp_to_date, parse_box, parse_interval, parse_path,
    parse_point,
};
use readyset_decimal::Decimal;
use tokio_postgres::types::Type;
use tracing::{error, trace};
use uuid::Uuid;

/// An encapsulation of a ReadySet `DfValue` value that facilitates conversion of this `DfValue`
/// into a `psql_srv::PsqlValue`.
pub(crate) struct TypedDfValue<'a> {
    /// A type attribute used to determine which variant of `psql_srv::PsqlValue` the `value`
    /// attribute should be converted to.
    pub col_type: &'a Type,

    /// The data value itself.
    pub value: DfValue,
}

impl TryFrom<TypedDfValue<'_>> for PsqlValue {
    type Error = ps::Error;

    fn try_from(v: TypedDfValue) -> Result<Self, Self::Error> {
        // A row cached from upstream holds the enum's label. A deep cache row holds the label's
        // 1-based position among the variants.
        let convert_enum_value = |vs: &[String], val: DfValue| {
            if let Some(label) = val.as_str() {
                return Ok(label.to_owned());
            }
            let idx = u64::try_from(val).map_err(|e| {
                ps::Error::InternalError(format!("Invalid representation for enum value: {e}"))
            })?;
            if idx == 0 {
                return Err(ps::Error::InternalError("Invalid enum value".into()));
            }
            vs.get((idx - 1) as usize)
                .ok_or_else(|| ps::Error::InternalError("Enum variant index out-of-bounds".into()))
                .cloned()
        };

        match (v.col_type, v.value) {
            (_, DfValue::None) => Ok(PsqlValue::Null),
            (&Type::CHAR, DfValue::Int(v)) => Ok(PsqlValue::Char(v.try_into()?)),
            (&Type::VARCHAR, DfValue::Text(v)) => Ok(PsqlValue::VarChar(v)),
            (&Type::VARCHAR, DfValue::TinyText(t)) => Ok(PsqlValue::TinyText(t)),
            (&Type::NAME, DfValue::Text(t)) => Ok(PsqlValue::Name(t)),
            (&Type::NAME, DfValue::TinyText(t)) => Ok(PsqlValue::Name(t.as_str().into())),
            (&Type::BPCHAR, DfValue::Text(v)) => Ok(PsqlValue::BpChar(v)),
            (&Type::BPCHAR, DfValue::TinyText(t)) => Ok(PsqlValue::BpChar(t.as_str().into())),

            (&Type::INT2, DfValue::Int(v)) => Ok(PsqlValue::SmallInt(v as _)),
            (&Type::INT4, DfValue::Int(v)) => Ok(PsqlValue::Int(v as _)),
            (&Type::INT8, DfValue::Int(v)) => Ok(PsqlValue::BigInt(v as _)),

            (&Type::INT2, DfValue::UnsignedInt(v)) => Ok(PsqlValue::SmallInt(v as _)),
            (&Type::INT4, DfValue::UnsignedInt(v)) => Ok(PsqlValue::Int(v as _)),
            (&Type::INT8, DfValue::UnsignedInt(v)) => Ok(PsqlValue::BigInt(v as _)),

            (ty, DfValue::UnsignedInt(v)) if type_is_oid(ty) => Ok(PsqlValue::Oid(v.try_into()?)),
            (ty, DfValue::Int(v)) if type_is_oid(ty) => Ok(PsqlValue::Oid(v.try_into()?)),

            (&Type::FLOAT4 | &Type::FLOAT8, DfValue::Float(f)) => Ok(PsqlValue::Float(f)),
            (&Type::FLOAT8, DfValue::Double(f)) => Ok(PsqlValue::Double(f)),
            (&Type::NUMERIC, DfValue::Double(f)) => Ok(PsqlValue::Numeric(
                Decimal::try_from(f).map_err(|e| ps::Error::InternalError(e.to_string()))?,
            )),
            (&Type::NUMERIC, DfValue::Numeric(ref d)) => Ok(PsqlValue::Numeric(d.as_ref().clone())),
            (&Type::TEXT, DfValue::Text(v)) => Ok(PsqlValue::Text(v)),
            (&Type::TEXT, DfValue::TinyText(t)) => Ok(PsqlValue::TinyText(t)),
            (ty, DfValue::Text(v)) if ty.name() == "citext" => Ok(PsqlValue::Text(v)),
            (ty, DfValue::TinyText(t)) if ty.name() == "citext" => {
                Ok(PsqlValue::Text(t.as_str().into()))
            }
            (&Type::TIMESTAMP, DfValue::TimestampTz(v)) => Ok(PsqlValue::Timestamp(map_timestamp(
                v.to_chrono_or_infinity(),
                |dt| dt.naive_local(),
            ))),
            (&Type::TIMESTAMPTZ, DfValue::TimestampTz(v)) => {
                Ok(PsqlValue::TimestampTz(v.to_chrono_or_infinity()))
            }
            (&Type::DATE, DfValue::TimestampTz(v)) => Ok(PsqlValue::Date(map_timestamp_to_date(
                v.to_chrono_or_infinity(),
                |dt| dt.naive_local().date(),
            ))),
            (&Type::TIME, DfValue::Time(t)) => Ok(PsqlValue::Time((t).into())),
            (&Type::BOOL, DfValue::UnsignedInt(v)) => Ok(PsqlValue::Bool(v != 0)),
            (&Type::BOOL, DfValue::Int(v)) => Ok(PsqlValue::Bool(v != 0)),
            (&Type::BYTEA, DfValue::ByteArray(b)) => Ok(PsqlValue::ByteArray(
                std::sync::Arc::try_unwrap(b).unwrap_or_else(|v| v.as_ref().to_vec()),
            )),
            (&Type::MACADDR, DfValue::Text(m)) => Ok(PsqlValue::MacAddress(
                MacAddress::parse_str(m.as_str())
                    .map_err(|e| ps::Error::ParseError(e.to_string()))?,
            )),
            (&Type::INET, dt @ (DfValue::Text(_) | DfValue::TinyText(_))) => Ok(PsqlValue::Inet(
                <&str>::try_from(&dt)
                    .unwrap()
                    .parse::<IpInet>()
                    .map_err(|e| ps::Error::ParseError(e.to_string()))?,
            )),
            (&Type::CIDR, dt @ (DfValue::Text(_) | DfValue::TinyText(_))) => Ok(PsqlValue::Cidr(
                <&str>::try_from(&dt)
                    .unwrap()
                    .parse::<IpCidr>()
                    .map_err(|e| ps::Error::ParseError(e.to_string()))?,
            )),
            (&Type::UUID, DfValue::Text(u)) => Ok(PsqlValue::Uuid(
                Uuid::parse_str(u.as_str()).map_err(|e| ps::Error::ParseError(e.to_string()))?,
            )),
            (&Type::JSON, ref d @ (DfValue::Text(_) | DfValue::TinyText(_))) => {
                Ok(PsqlValue::Json(
                    <&str>::try_from(d)
                        .map_err(|e| ps::Error::InternalError(e.to_string()))
                        .and_then(|s| {
                            serde_json::from_str::<serde_json::Value>(s)
                                .map_err(|e| ps::Error::ParseError(e.to_string()))
                        })?,
                ))
            }
            (&Type::JSONB, ref d @ (DfValue::Text(_) | DfValue::TinyText(_))) => {
                Ok(PsqlValue::Jsonb(
                    <&str>::try_from(d)
                        .map_err(|e| ps::Error::InternalError(e.to_string()))
                        .and_then(|s| {
                            serde_json::from_str::<serde_json::Value>(s)
                                .map_err(|e| ps::Error::ParseError(e.to_string()))
                        })?,
                ))
            }
            (&Type::POINT, ref p @ (DfValue::Text(_) | DfValue::TinyText(_))) => {
                Ok(PsqlValue::Point(
                    <&str>::try_from(p)
                        .map_err(|e| ps::Error::InternalError(e.to_string()))
                        .and_then(|s| {
                            parse_point(s).map_err(|e| ps::Error::ParseError(e.to_string()))
                        })?,
                ))
            }
            (&Type::BOX, ref b @ (DfValue::Text(_) | DfValue::TinyText(_))) => Ok(PsqlValue::Box(
                <&str>::try_from(b)
                    .map_err(|e| ps::Error::InternalError(e.to_string()))
                    .and_then(|s| parse_box(s).map_err(|e| ps::Error::ParseError(e.to_string())))?,
            )),
            (&Type::PATH, ref p @ (DfValue::Text(_) | DfValue::TinyText(_))) => {
                Ok(PsqlValue::Path(
                    <&str>::try_from(p)
                        .map_err(|e| ps::Error::InternalError(e.to_string()))
                        .and_then(|s| {
                            parse_path(s).map_err(|e| ps::Error::ParseError(e.to_string()))
                        })?,
                ))
            }
            (&Type::INTERVAL, ref i @ (DfValue::Text(_) | DfValue::TinyText(_))) => {
                Ok(PsqlValue::Interval(
                    <&str>::try_from(i)
                        .map_err(|e| ps::Error::InternalError(e.to_string()))
                        .and_then(|s| {
                            parse_interval(s).map_err(|e| ps::Error::ParseError(e.to_string()))
                        })?,
                ))
            }
            (&Type::TS_VECTOR, DfValue::Text(v)) => Ok(PsqlValue::TsVector(v)),
            (&Type::TS_VECTOR, DfValue::TinyText(t)) => Ok(PsqlValue::TsVector(t.as_str().into())),
            (&Type::BIT, DfValue::BitVector(ref b)) => Ok(PsqlValue::Bit(b.as_ref().clone())),
            (&Type::VARBIT, DfValue::BitVector(ref b)) => Ok(PsqlValue::VarBit(b.as_ref().clone())),
            (t, DfValue::Array(ref arr)) => match t.kind() {
                Kind::Array(member) => {
                    let mut arr = (**arr).clone();
                    if let Kind::Enum(vs) = member.kind() {
                        for val in arr.values_mut().filter(|v| !v.is_none()) {
                            *val = convert_enum_value(vs, val.clone())?.clone().into();
                        }
                    }
                    Ok(PsqlValue::Array(arr, t.clone()))
                }
                // A `ROW` constructor evaluates to a flat, heterogeneous array of its field
                // values; the client expects it back as a composite, so pair each value up with
                // its field type.
                Kind::Composite(field_types) => {
                    if arr.total_len() != field_types.len() {
                        return Err(ps::Error::InternalError(format!(
                            "Row value has {} fields, but its type {t} describes {}",
                            arr.total_len(),
                            field_types.len()
                        )));
                    }
                    let fields = arr
                        .values()
                        .zip(field_types)
                        .map(|(value, field_ty)| {
                            PsqlValue::try_from(TypedDfValue {
                                col_type: field_ty.type_(),
                                value: value.clone(),
                            })
                        })
                        .collect::<Result<_, _>>()?;
                    Ok(PsqlValue::Row(fields, t.clone()))
                }
                _ => Err(ps::Error::InternalError(format!(
                    "Mismatched type for value: expected array or composite type, but got {t}"
                ))),
            },
            // WORKAROUND: PostgreSQL may send empty array parameters as the literal string '{}'
            // rather than a proper array value in certain client scenarios, particularly when
            // casting parameters like `$1::text[]` with the value '{}'. This converts the text
            // literal to the expected empty array representation.
            (t, d) if matches!(t.kind(), Kind::Array(_)) && d.as_str() == Some("{}") => {
                Ok(PsqlValue::Array(Array::from(vec![]), t.clone()))
            }
            (_, DfValue::PassThrough(ref p)) => Ok(PsqlValue::PassThrough((**p).clone())),
            (t, val) => {
                if let Kind::Enum(vs) = t.kind() {
                    Ok(PsqlValue::Text(
                        convert_enum_value(vs, val)?.as_str().into(),
                    ))
                } else {
                    trace!(?t, ?val);
                    error!(
                        psql_type = %t,
                        data_type = ?val.sql_type(),
                        "Tried to serialize value to postgres with unsupported type"
                    );
                    Err(ps::Error::UnsupportedType(t.clone()))
                }
            }
        }
    }
}

/// Convert a tokio_postgres::Row to Vec<DfValue> for shallow cache insertion
pub(crate) fn row_to_df_values(row: &tokio_postgres::Row) -> Result<Vec<DfValue>, ps::Error> {
    let mut values = Vec::with_capacity(row.len());
    for i in 0..row.len() {
        let value: DfValue = row.try_get(i).map_err(|e| {
            ps::Error::InternalError(format!("Failed to convert column {i} to DfValue: {e}"))
        })?;
        values.push(value);
    }
    Ok(values)
}

#[cfg(test)]
mod tests {

    use readyset_data::TinyText;

    use super::*;

    #[test]
    fn i8_char() {
        let val = TypedDfValue {
            col_type: &Type::CHAR,
            value: DfValue::Int(8i8 as _),
        };
        assert_eq!(PsqlValue::try_from(val).unwrap(), PsqlValue::Char(8));
    }

    #[test]
    fn tiny_text_varchar() {
        let val = TypedDfValue {
            col_type: &Type::VARCHAR,
            value: DfValue::TinyText(TinyText::from_arr(b"aaaaaaaaaaaaaa")),
        };
        assert_eq!(
            PsqlValue::try_from(val).unwrap(),
            PsqlValue::TinyText(TinyText::from_arr(b"aaaaaaaaaaaaaa"))
        );
    }

    fn mood() -> Type {
        Type::new(
            "mood".into(),
            16384,
            Kind::Enum(vec!["sad".into(), "ok".into(), "happy".into()]),
            "public".into(),
        )
    }

    #[test]
    fn enum_label_from_upstream() {
        let val = TypedDfValue {
            col_type: &mood(),
            value: DfValue::from("happy"),
        };
        assert_eq!(
            PsqlValue::try_from(val).unwrap(),
            PsqlValue::Text("happy".into())
        );
    }

    #[test]
    fn enum_position_from_deep_cache() {
        let val = TypedDfValue {
            col_type: &mood(),
            value: DfValue::UnsignedInt(3),
        };
        assert_eq!(
            PsqlValue::try_from(val).unwrap(),
            PsqlValue::Text("happy".into())
        );
    }

    #[test]
    fn enum_array_labels_from_upstream() {
        let mood = mood();
        let moods = Type::new("_mood".into(), 16385, Kind::Array(mood), "public".into());
        let labels = Array::from(vec![DfValue::from("sad"), DfValue::from("happy")]);
        let val = TypedDfValue {
            col_type: &moods,
            value: DfValue::from(labels.clone()),
        };
        assert_eq!(
            PsqlValue::try_from(val).unwrap(),
            PsqlValue::Array(labels, moods)
        );
    }

    #[test]
    fn enum_array_with_null_element() {
        let mood = mood();
        let moods = Type::new("_mood".into(), 16385, Kind::Array(mood), "public".into());
        let val = TypedDfValue {
            col_type: &moods,
            value: DfValue::from(Array::from(vec![DfValue::UnsignedInt(1), DfValue::None])),
        };
        assert_eq!(
            PsqlValue::try_from(val).unwrap(),
            PsqlValue::Array(
                Array::from(vec![DfValue::from("sad"), DfValue::None]),
                moods
            )
        );
    }

    #[test]
    fn tiny_text_text() {
        let val = TypedDfValue {
            col_type: &Type::TEXT,
            value: DfValue::TinyText(TinyText::from_arr(b"aaaaaaaaaaaaaa")),
        };
        assert_eq!(
            PsqlValue::try_from(val).unwrap(),
            PsqlValue::TinyText(TinyText::from_arr(b"aaaaaaaaaaaaaa"))
        );
    }

    #[test]
    fn empty_text_array_literal_from_tiny_text() {
        let val = TypedDfValue {
            col_type: &Type::TEXT_ARRAY,
            value: DfValue::TinyText(TinyText::from_arr(b"{}")),
        };
        let result = PsqlValue::try_from(val).unwrap();
        match result {
            PsqlValue::Array(arr, ty) => {
                assert!(arr.is_empty());
                assert_eq!(ty, Type::TEXT_ARRAY);
            }
            other => panic!("Expected PsqlValue::Array, got {:?}", other),
        }
    }

    #[test]
    fn empty_text_array_literal_from_text() {
        let val = TypedDfValue {
            col_type: &Type::TEXT_ARRAY,
            value: DfValue::from("{}"),
        };
        let result = PsqlValue::try_from(val).unwrap();
        match result {
            PsqlValue::Array(arr, ty) => {
                assert!(arr.is_empty());
                assert_eq!(ty, Type::TEXT_ARRAY);
            }
            other => panic!("Expected PsqlValue::Array, got {:?}", other),
        }
    }

    #[test]
    fn empty_int_array_literal_from_tiny_text() {
        let val = TypedDfValue {
            col_type: &Type::INT4_ARRAY,
            value: DfValue::TinyText(TinyText::from_arr(b"{}")),
        };
        let result = PsqlValue::try_from(val).unwrap();
        match result {
            PsqlValue::Array(arr, ty) => {
                assert!(arr.is_empty());
                assert_eq!(ty, Type::INT4_ARRAY);
            }
            other => panic!("Expected PsqlValue::Array, got {:?}", other),
        }
    }

    #[test]
    fn non_empty_array_literal_errors() {
        let val = TypedDfValue {
            col_type: &Type::TEXT_ARRAY,
            value: DfValue::TinyText(TinyText::from_arr(b"{foo}")),
        };
        let result = PsqlValue::try_from(val);
        assert!(result.is_err());
    }
}
