/*! Native rendering of typed values for string functions. */
use std::borrow::Cow;

use coordinator_types::{DataType, TextStyle, Value, write_text};

/**
 * The plain type and value inside `v`, a value of `ty`: `Nullable` and `LowCardinality`
 * looked through, a `Variant` value as its member, a `Dynamic` value as the value it
 * holds. NULL stays NULL.
 */
pub(crate) fn plain<'a>(ty: &'a DataType, v: &'a Value) -> (&'a DataType, &'a Value) {
    match (ty, v) {
        (DataType::Nullable(inner) | DataType::LowCardinality(inner), _) => plain(inner, v),
        (DataType::Variant(def), Value::Variant(member)) => {
            match def.members.get(member.0 as usize) {
                Some(t) => plain(t, &member.1),
                None => (ty, v),
            }
        }
        (DataType::Dynamic { .. }, Value::Dynamic(typed)) => plain(&typed.0, &typed.1),
        _ => (ty, v),
    }
}

/**
 * The text of `v`, a value of `ty`: the bytes of a string (a `FixedString` with its zero
 * padding), the text `to_string` gives for any other value, and the empty text for NULL.
 */
pub(crate) fn text_of<'a>(ty: &DataType, v: &'a Value) -> Cow<'a, [u8]> {
    match v {
        Value::Null => Cow::Borrowed(&[]),
        Value::String(bytes) if plain(ty, v).0.is_string_or_fixed_string() => Cow::Borrowed(bytes),
        _ => {
            let mut out = Vec::new();
            write_text(ty, v, TextStyle::Plain, &mut out);
            Cow::Owned(out)
        }
    }
}
