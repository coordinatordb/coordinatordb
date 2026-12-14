/*!
 * The default value of every type: what a non-`Nullable` column gets for a NULL or a
 * missing value, what `OrDefault` conversions fall back to, and what the engine's
 * `default_value_for_type` returns.
 */

use super::{DataType, GeoKind};
use crate::num::{I256, U256};
use crate::time::DATE32_DEFAULT_DAY;
use crate::{BitmapValue, JsonObject, Value};

impl DataType {
    /**
     * The type's default value: zero for numbers, decimals, intervals, and the IP and
     * `UUID` types; the empty string; `FixedString(N)`'s N zero bytes; 1970-01-01 and
     * midnight for the temporal types, except 1900-01-01 for `Date32`; `false`; an `Enum`'s element with the smallest
     * number; NULL for `Nullable`, `Variant`, and `Dynamic`; empty arrays and maps; a JSON
     * object holding only the defaults of its declared paths; and a tuple of its elements'
     * defaults. A `QBit` defaults to a vector of
     * zeros, and an `AggregateFunction` to the empty state, which its function reads as
     * "no rows aggregated". `Nothing` has no values, and its default is NULL.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::{DataType, Value};
     *
     * let t = DataType::from_name("Tuple(Enum8('b' = 2, 'a' = -3), FixedString(2), Nullable(Int8))").unwrap();
     * assert_eq!(
     *     t.default_value(),
     *     Value::Tuple(Box::new([Value::Int64(-3), Value::string([0, 0]), Value::Null]))
     * );
     * ```
     */
    pub fn default_value(&self) -> Value {
        match self {
            DataType::Nothing
            | DataType::Nullable(_)
            | DataType::Variant(_)
            | DataType::Dynamic { .. }
            | DataType::Geo(GeoKind::Geometry) => Value::Null,
            DataType::Bool
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date
            | DataType::DateTime(_)
            | DataType::IPv4 => Value::UInt64(0),
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::DateTime64(..)
            | DataType::Time
            | DataType::Time64(_)
            | DataType::Interval(_) => Value::Int64(0),
            // a `Date32` defaults to the first day it holds, not the epoch.
            DataType::Date32 => Value::Int64(DATE32_DEFAULT_DAY),
            DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
                Value::Float64(0.0)
            }
            DataType::UInt128 | DataType::Uuid | DataType::IPv6 => Value::from_u128(0),
            DataType::Int128 => Value::from_i128(0),
            DataType::UInt256 => Value::UInt256(Box::new(U256::ZERO)),
            DataType::Int256 => Value::Int256(Box::new(I256::ZERO)),
            DataType::Decimal { precision, .. } => match precision {
                0..=18 => Value::Int64(0),
                19..=38 => Value::from_i128(0),
                _ => Value::Int256(Box::new(I256::ZERO)),
            },
            DataType::String => Value::String(Box::new([])),
            DataType::FixedString(n) => Value::String(vec![0; *n as usize].into()),
            DataType::Enum8(def) | DataType::Enum16(def) => Value::Int64(def.min_value() as i64),
            DataType::LowCardinality(inner) => inner.default_value(),
            DataType::Array(_) | DataType::Nested(_) => Value::Array(Box::new([])),
            DataType::Tuple(def) => {
                Value::Tuple(def.elements.iter().map(DataType::default_value).collect())
            }
            DataType::Map(_) => Value::Map(Box::new([])),
            DataType::Json(def) => Value::Json(Box::new(JsonObject {
                paths: def
                    .typed_paths
                    .iter()
                    .map(|(path, ty)| (path.clone(), ty.default_value()))
                    .collect(),
            })),
            DataType::AggregateFunction(_) => Value::AggState(Box::new([])),
            DataType::SimpleAggregateFunction(sig) => sig.args[0].default_value(),
            DataType::QBit(def) => {
                let zero = def.element.default_value();
                Value::Array(vec![zero; def.dimension as usize].into())
            }
            DataType::Geo(kind) => kind.storage_type().default_value(),
            DataType::Bitmap => Value::Bitmap(BitmapValue::empty()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn default_of(name: &str) -> Value {
        DataType::from_name(name).unwrap().default_value()
    }

    #[test]
    fn defaults_follow_the_representation() {
        assert_eq!(default_of("Bool"), Value::UInt64(0));
        assert_eq!(default_of("Date32"), Value::Int64(DATE32_DEFAULT_DAY));
        assert_eq!(default_of("DateTime64(3, 'UTC')"), Value::Int64(0));
        assert_eq!(default_of("Decimal(9, 2)"), Value::Int64(0));
        assert_eq!(default_of("Decimal(38, 2)"), Value::from_i128(0));
        assert_eq!(
            default_of("Decimal(39, 2)"),
            Value::Int256(Box::new(I256::ZERO))
        );
        assert_eq!(default_of("LowCardinality(Nullable(String))"), Value::Null);
        assert_eq!(
            default_of("Point"),
            Value::Tuple(Box::new([Value::Float64(0.0), Value::Float64(0.0)]))
        );
        assert_eq!(default_of("Polygon"), Value::Array(Box::new([])));
        assert_eq!(default_of("Geometry"), Value::Null);
        assert_eq!(
            default_of("QBit(Int8, 2)"),
            Value::Array(Box::new([Value::Int64(0), Value::Int64(0)]))
        );
        assert_eq!(
            default_of("SimpleAggregateFunction(max, UInt8)"),
            Value::UInt64(0)
        );
        assert_eq!(default_of("Map(String, UInt8)"), Value::Map(Box::new([])));
        // The engine: default_value_for_type('JSON(a Int64, b.c Nullable(String))') is {"a":0,"b":{"c":null}}.
        assert_eq!(
            default_of("JSON(a Int64, b.c Nullable(String))"),
            Value::Json(Box::new(JsonObject {
                paths: Box::new([("a".into(), Value::Int64(0)), ("b.c".into(), Value::Null)])
            }))
        );
    }
}
