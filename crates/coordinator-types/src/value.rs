/*!
 * [`Value`], one value of a [`DataType`](crate::DataType), in the representation every
 * type-aware part of the engine shares: the row and key codecs, CAST, comparison, and
 * the text formats.
 *
 * A `Value` is untyped on its own: it has one variant per
 * physical representation, and the type's parameters (a `Decimal`'s scale, a
 * `DateTime`'s zone, an `Enum`'s names) live in the `DataType` that always travels
 * with it. The table below is the contract between a type and its variant; every
 * producer of values keeps it, and every consumer relies on it.
 *
 * | Types | Variant | Content |
 * |---|---|---|
 * | `UInt8`..`UInt64`, `Bool` | `UInt64` | the value; `Bool` is 0 or 1 |
 * | `Date` | `UInt64` | days since 1970-01-01, 0..=65535 |
 * | `DateTime` | `UInt64` | seconds since the epoch, 0..=4294967295 |
 * | `IPv4` | `UInt64` | the address as a 32-bit number, `1.2.3.4` = `0x01020304` |
 * | `Int8`..`Int64` | `Int64` | the value |
 * | `Date32` | `Int64` | days since 1970-01-01 (negative before) |
 * | `DateTime64(P)` | `Int64` | ticks of 10^-P seconds since the epoch |
 * | `Time` | `Int64` | seconds, -3599999..=3599999 from text and `CAST`; arithmetic may leave the range (within `Int32`), and the text clamps to it |
 * | `Time64(P)` | `Int64` | ticks of 10^-P seconds, within ±999:59:59.999... from text and `CAST`; arithmetic may leave the range, and the text clamps to it |
 * | `Decimal(P, S)`, P <= 18 | `Int64` | the value times 10^S |
 * | `Enum8`, `Enum16` | `Int64` | the element's number |
 * | `Interval*` | `Int64` | the count of units |
 * | `Float16`, `BFloat16`, `Float32`, `Float64` | `Float64` | the value, widened exactly |
 * | `UInt128`, `UUID`, `IPv6` | `UInt128` | the value; a UUID or IPv6 address as its 16 bytes read big-endian |
 * | `Int128`, `Decimal(P, S)`, 19 <= P <= 38 | `Int128` | the value (times 10^S) |
 * | `UInt256` | `UInt256` | the value |
 * | `Int256`, `Decimal(P, S)`, P >= 39 | `Int256` | the value (times 10^S) |
 * | `String`, `FixedString(N)` | `String` | the bytes; exactly N for `FixedString` |
 * | `Array(T)`, `Nested`, `QBit(T, N)`, `Ring`..`MultiPolygon` | `Array` | the elements |
 * | `Tuple`, `Point` | `Tuple` | one value per element |
 * | `Map(K, V)` | `Map` | the entries in their stored order |
 * | `Variant` | `Variant` | the discriminator and the member's value |
 * | `Dynamic` | `Dynamic` | the value's own type and value |
 * | `JSON` | `Json` | the paths and their values |
 * | `AggregateFunction` | `AggState` | the serialized state |
 * | `Nullable(T)`, `Variant`, `Dynamic`, `JSON` paths | `Null` | NULL |
 *
 * `LowCardinality(T)` and `SimpleAggregateFunction(f, T)` values are `T`'s values: the
 * dictionary of a `LowCardinality` column is a storage detail, not part of the value.
 * `Nothing` has no values.
 *
 * Wide values are stored as `u64` limbs, least significant first, rather than as
 * `u128`: a `u128` field would raise the enum's alignment to 16 and its size to 32
 * bytes, while the limbs keep every value at 24 bytes.
 */

use std::hash::{Hash, Hasher};

use crate::num::{I256, U256, u128_from_limbs, u128_to_limbs};
use crate::{BitmapValue, DataType, DecimalWidth};

/**
 * One value of a data type; see the module documentation for which variant each type
 * uses.
 *
 * Equality and hashing are identity: two values are equal when they have the same
 * variant and the same content, with floats compared by their bits (so NaN equals
 * itself and `-0.0` differs from `0.0`). This is how `GROUP BY` and `DISTINCT` tell
 * keys apart. The order of a type, which `ORDER BY` sorts by, depends
 * on the type and lives in [`compare_values`](crate::compare_values).
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{DataType, Value};
 *
 * let row = [Value::UInt64(7), Value::from_u128(1 << 100), Value::string("abc"), Value::Null];
 * assert_eq!(row[1].as_u128(), Some(1 << 100));
 * assert_eq!(row[2].as_bytes(), Some(&b"abc"[..]));
 * assert!(row[3].is_null());
 * assert_eq!(DataType::Int32.default_value(), Value::Int64(0));
 * ```
 */
#[derive(Debug, Clone)]
pub enum Value {
    /** NULL of a `Nullable`, `Variant`, `Dynamic`, or a `JSON` path. */
    Null,
    UInt64(u64),
    Int64(i64),
    Float64(f64),
    /** Limbs of a `u128`, least significant first. */
    UInt128([u64; 2]),
    /** Limbs of an `i128` in two's complement, least significant first. */
    Int128([u64; 2]),
    UInt256(Box<U256>),
    Int256(Box<I256>),
    String(Box<[u8]>),
    Array(Box<[Value]>),
    Tuple(Box<[Value]>),
    Map(Box<[(Value, Value)]>),
    /** The discriminator of the member (its index in the `Variant`'s members) and its value. */
    Variant(Box<(u8, Value)>),
    /** A `Dynamic` value: its type, which is never `Nullable`, and its value. */
    Dynamic(Box<(DataType, Value)>),
    Json(Box<JsonObject>),
    /** The serialized state of an aggregate function, in the function's own versioned format. */
    AggState(Box<[u8]>),
    /** A 64-bit Roaring bitmap value, shared behind an `Arc` for O(1) clones and copy-on-write set ops. */
    Bitmap(BitmapValue),
}

const _: () = assert!(std::mem::size_of::<Value>() == 24);

/**
 * The value of a `JSON` column: its paths, sorted by path, unique. Every path declared
 * in the type is present and holds a value of its declared type, NULL only when that
 * type is `Nullable`; any other path is present only when it is not NULL, and holds a
 * `Value::Dynamic`.
 */
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct JsonObject {
    pub paths: Box<[(Box<str>, Value)]>,
}

impl Value {
    /** A `UInt128`, `UUID`, or `IPv6` value. */
    pub const fn from_u128(v: u128) -> Value {
        Value::UInt128(u128_to_limbs(v))
    }

    /** An `Int128` or wide `Decimal` value. */
    pub const fn from_i128(v: i128) -> Value {
        Value::Int128(u128_to_limbs(v as u128))
    }

    /**
     * A `Decimal` value of `width` holding `unscaled`, the value times 10^S: an `Int64`
     * for the 32- and 64-bit widths, an `Int128`, or an `Int256`.
     *
     * `unscaled` must fit the width's native integer (see
     * [`fits_width`](crate::fits_width)); the producers of decimals check that first.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::{DecimalWidth, Value, I256};
     *
     * assert_eq!(Value::from_decimal(I256::from_i64(-150), DecimalWidth::W32), Value::Int64(-150));
     * assert_eq!(Value::from_decimal(I256::from_i64(7), DecimalWidth::W128), Value::from_i128(7));
     * ```
     */
    pub fn from_decimal(unscaled: I256, width: DecimalWidth) -> Value {
        debug_assert!(
            crate::fits_width(unscaled, width),
            "{unscaled} does not fit {width:?}"
        );
        match width {
            DecimalWidth::W32 | DecimalWidth::W64 => Value::Int64(unscaled.low_i64()),
            DecimalWidth::W128 => Value::from_i128(unscaled.low_i128()),
            DecimalWidth::W256 => Value::Int256(Box::new(unscaled)),
        }
    }

    /** A `String` value holding a copy of `bytes`. */
    pub fn string(bytes: impl AsRef<[u8]>) -> Value {
        Value::String(bytes.as_ref().into())
    }

    /** True for `Value::Null`. */
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    /**
     * This value, of type `ty`, as a `Dynamic` value holds it: with its own type, which
     * drops `Nullable` (`LowCardinality(Nullable(T))` holds a `LowCardinality(T)`), and
     * for a `Variant` the type of the member it holds. NULL, and a value of a `Dynamic`
     * type, stay as they are.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::{DataType, Value};
     *
     * let ty = DataType::from_name("Nullable(UInt8)").unwrap();
     * assert_eq!(Value::UInt64(1).into_dynamic(&ty), Value::Dynamic(Box::new((DataType::UInt8, Value::UInt64(1)))));
     * assert_eq!(Value::Null.into_dynamic(&ty), Value::Null);
     * ```
     */
    pub fn into_dynamic(self, ty: &DataType) -> Value {
        if self.is_null() {
            return Value::Null;
        }
        match ty {
            DataType::Dynamic { .. } => self,
            DataType::Nullable(inner) => self.into_dynamic(inner),
            DataType::LowCardinality(inner) if inner.is_nullable() => Value::Dynamic(Box::new((
                DataType::LowCardinality(std::sync::Arc::new(inner.remove_nullable().clone())),
                self,
            ))),
            _ => match (ty.storage_type(), self) {
                (DataType::Variant(def), Value::Variant(held)) => {
                    let (d, value) = *held;
                    Value::Dynamic(Box::new((def.members[d as usize].clone(), value)))
                }
                (_, value) => Value::Dynamic(Box::new((ty.clone(), value))),
            },
        }
    }

    /** The value of a `UInt64` value. */
    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Value::UInt64(v) => Some(*v),
            _ => None,
        }
    }

    /** The value of an `Int64` value. */
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Value::Int64(v) => Some(*v),
            _ => None,
        }
    }

    /** The value of a `Float64` value. */
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Value::Float64(v) => Some(*v),
            _ => None,
        }
    }

    /** The value of a `UInt128` value. */
    pub fn as_u128(&self) -> Option<u128> {
        match self {
            Value::UInt128(l) => Some(u128_from_limbs(*l)),
            _ => None,
        }
    }

    /** The value of an `Int128` value. */
    pub fn as_i128(&self) -> Option<i128> {
        match self {
            Value::Int128(l) => Some(u128_from_limbs(*l) as i128),
            _ => None,
        }
    }

    /**
     * The value of any signed value widened to 256 bits: an `Int64`, `Int128`, or
     * `Int256` value, which is how a `Decimal` of any width holds its unscaled value.
     */
    pub fn as_i256(&self) -> Option<I256> {
        match self {
            Value::Int64(v) => Some(I256::from_i64(*v)),
            Value::Int128(l) => Some(I256::from_i128(u128_from_limbs(*l) as i128)),
            Value::Int256(v) => Some(**v),
            _ => None,
        }
    }

    /** The value of any unsigned value widened to 256 bits: a `UInt64`, `UInt128`, or `UInt256` value. */
    pub fn as_u256(&self) -> Option<U256> {
        match self {
            Value::UInt64(v) => Some(U256::from_u64(*v)),
            Value::UInt128(l) => Some(U256::from_u128(u128_from_limbs(*l))),
            Value::UInt256(v) => Some(**v),
            _ => None,
        }
    }

    /** The bytes of a `String` value. */
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Value::String(b) => Some(b),
            _ => None,
        }
    }

    /** The elements of an `Array` or `Tuple` value. */
    pub fn as_slice(&self) -> Option<&[Value]> {
        match self {
            Value::Array(items) | Value::Tuple(items) => Some(items),
            _ => None,
        }
    }

    /** The 64-bit Roaring bitmap of a `Bitmap` value. */
    pub fn as_bitmap(&self) -> Option<&BitmapValue> {
        match self {
            Value::Bitmap(bm) => Some(bm),
            _ => None,
        }
    }
}

impl PartialEq for Value {
    fn eq(&self, other: &Value) -> bool {
        match (self, other) {
            (Value::Null, Value::Null) => true,
            (Value::UInt64(a), Value::UInt64(b)) => a == b,
            (Value::Int64(a), Value::Int64(b)) => a == b,
            (Value::Float64(a), Value::Float64(b)) => a.to_bits() == b.to_bits(),
            (Value::UInt128(a), Value::UInt128(b)) | (Value::Int128(a), Value::Int128(b)) => a == b,
            (Value::UInt256(a), Value::UInt256(b)) => a == b,
            (Value::Int256(a), Value::Int256(b)) => a == b,
            (Value::String(a), Value::String(b)) | (Value::AggState(a), Value::AggState(b)) => {
                a == b
            }
            (Value::Array(a), Value::Array(b)) | (Value::Tuple(a), Value::Tuple(b)) => a == b,
            (Value::Map(a), Value::Map(b)) => a == b,
            (Value::Variant(a), Value::Variant(b)) => a == b,
            (Value::Dynamic(a), Value::Dynamic(b)) => a == b,
            (Value::Json(a), Value::Json(b)) => a == b,
            (Value::Bitmap(a), Value::Bitmap(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for Value {}

impl Hash for Value {
    fn hash<H: Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            Value::Null => {}
            Value::UInt64(v) => v.hash(state),
            Value::Int64(v) => v.hash(state),
            Value::Float64(v) => v.to_bits().hash(state),
            Value::UInt128(l) | Value::Int128(l) => l.hash(state),
            Value::UInt256(v) => v.0.hash(state),
            Value::Int256(v) => v.0.hash(state),
            Value::String(b) | Value::AggState(b) => b.hash(state),
            Value::Array(items) | Value::Tuple(items) => items.hash(state),
            Value::Map(entries) => entries.hash(state),
            Value::Variant(v) => v.hash(state),
            Value::Dynamic(v) => v.hash(state),
            Value::Json(v) => v.hash(state),
            Value::Bitmap(v) => v.hash(state),
        }
    }
}

/** One row: one [`Value`] per column, each a value of its column's type. */
pub type Row = Vec<Value>;

/**
 * The bytes `value` takes in memory: the value itself and what it holds on the heap (a
 * string's bytes, the items of an array, a tuple, or a map, recursively). What a table engine counts
 * of its buffers and what a statement counts against its memory budget.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{value_bytes, Value};
 *
 * assert_eq!(value_bytes(&Value::UInt64(7)), 24);
 * assert_eq!(value_bytes(&Value::string("abc")), 27);
 * assert_eq!(value_bytes(&Value::Array(vec![Value::UInt64(1)].into())), 48);
 * ```
 */
pub fn value_bytes(value: &Value) -> usize {
    std::mem::size_of::<Value>()
        + match value {
            Value::String(bytes) | Value::AggState(bytes) => bytes.len(),
            Value::UInt256(_) | Value::Int256(_) => 32,
            Value::Array(items) | Value::Tuple(items) => items.iter().map(value_bytes).sum(),
            Value::Map(entries) => entries
                .iter()
                .map(|(k, v)| value_bytes(k) + value_bytes(v))
                .sum(),
            Value::Variant(boxed) => value_bytes(&boxed.1),
            Value::Dynamic(boxed) => std::mem::size_of::<DataType>() + value_bytes(&boxed.1),
            Value::Json(object) => object
                .paths
                .iter()
                .map(|(path, v)| path.len() + value_bytes(v))
                .sum(),
            Value::Bitmap(bm) => bm.memory_bytes(),
            _ => 0,
        }
}

/**
 * A query's result set: the column names and types, in `SELECT` order, and the rows. A
 * value is read through its column's type, since the same [`Value`] is a different
 * value of different types: `Value::UInt64(19723)` is the number 19723 in a `UInt16`
 * column and the day 2024-01-01 in a `Date` column.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{write_text, DataType, QueryResult, TextStyle, Value};
 *
 * let result = QueryResult {
 *     columns: vec!["d".into()],
 *     types: vec![DataType::Date],
 *     rows: vec![vec![Value::UInt64(19723)]],
 * };
 * let mut text = Vec::new();
 * write_text(&result.types[0], &result.rows[0][0], TextStyle::Plain, &mut text);
 * assert_eq!(text, b"2024-01-01");
 * ```
 */
#[derive(Debug, Clone)]
pub struct QueryResult {
    /** The result column names, in `SELECT` order. */
    pub columns: Vec<String>,
    /** The type of each result column, parallel to `columns`. */
    pub types: Vec<DataType>,
    /** The result rows; each has one value per entry in `columns`, of that column's type. */
    pub rows: Vec<Row>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wide_values_round_trip_through_limbs() {
        for v in [0u128, 1, u64::MAX as u128 + 1, u128::MAX] {
            assert_eq!(Value::from_u128(v).as_u128(), Some(v));
        }
        for v in [0i128, -1, i128::MIN, i128::MAX, -(1 << 70)] {
            assert_eq!(Value::from_i128(v).as_i128(), Some(v));
        }
        assert_eq!(Value::from_u128(5).as_i128(), None);
    }

    #[test]
    fn equality_is_identity() {
        assert_eq!(Value::Float64(f64::NAN), Value::Float64(f64::NAN));
        assert_ne!(Value::Float64(0.0), Value::Float64(-0.0));
        assert_ne!(Value::UInt64(1), Value::Int64(1));
        assert_ne!(Value::Array(Box::new([])), Value::Tuple(Box::new([])));
        assert_eq!(
            Value::Variant(Box::new((1, Value::string("a")))),
            Value::Variant(Box::new((1, Value::string("a"))))
        );
    }
}
