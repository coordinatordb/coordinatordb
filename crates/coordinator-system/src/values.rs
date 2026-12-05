/*!
 * The values of the system tables' column types, in the representation `Value`
 * documents for each type, and the defaults the engine shows where a column has no
 * meaning here.
 */

use coordinator_types::Value;

/** A `String`. */
pub(crate) fn string(text: &str) -> Value {
    Value::string(text)
}

/** A `UInt8`, `UInt32`, `UInt64`, `DateTime` (seconds), or `Date` (days). */
pub(crate) fn uint(n: u64) -> Value {
    Value::UInt64(n)
}

/** A `UInt8` flag. */
pub(crate) fn flag(set: bool) -> Value {
    Value::UInt64(u64::from(set))
}

/** An `Int32` or `Int64`, saturating a block number past `i64::MAX`. */
pub(crate) fn int(n: u64) -> Value {
    Value::Int64(i64::try_from(n).unwrap_or(i64::MAX))
}

/** A `Nullable(UInt64)`. */
pub(crate) fn nullable(n: Option<u64>) -> Value {
    n.map_or(Value::Null, Value::UInt64)
}

/** A `Nullable(String)`. */
pub(crate) fn nullable_string(text: Option<&str>) -> Value {
    text.map_or(Value::Null, Value::string)
}

/** An `Array(String)`. */
pub(crate) fn strings<'a>(items: impl IntoIterator<Item = &'a str>) -> Value {
    Value::Array(items.into_iter().map(Value::string).collect())
}

/** The empty array of any element type. */
pub(crate) fn empty_array() -> Value {
    Value::Array(Box::new([]))
}

/** The nil UUID, `00000000-0000-0000-0000-000000000000`. */
pub(crate) fn nil_uuid() -> Value {
    Value::from_u128(0)
}

/**
 * A `Tuple(UInt64, UInt64, UUID)` transaction id: the engine shows `(1, 1, nil)` (its
 * "prehistoric" id) as the creator of every part written outside its experimental
 * transactions, and `(0, 0, nil)` as the remover of a part nothing removes.
 */
pub(crate) fn transaction_id(start_csn: u64, local_tid: u64) -> Value {
    Value::Tuple(Box::new([
        Value::UInt64(start_csn),
        Value::UInt64(local_tid),
        nil_uuid(),
    ]))
}
