/*!
 * Deterministic byte accounting for MemoryStore table caps, exposed through
 * [`ColumnBuffer::allocated_bytes`](crate::ColumnBuffer::allocated_bytes). This models
 * a padded column layout rather than the Rust buffers' retained allocations.
 *
 * The model assigns one array of fixed-width elements per
 * stream of the column, padded by 64 bytes before (rounded up to a whole number of
 * elements and to 16 bytes) and 63 after (rounded up to a whole number of elements), its
 * allocation rounded up to a power of two when the array is sized for `n` elements at
 * once. A column of `n` rows built in one piece therefore takes, per array of `n`
 * elements of `w` bytes, `pow2(n·w + pad_left + pad_right)` ([`pod_bytes`]); an array
 * never allocated takes its padding alone. The column types are laid out:
 *
 * | Type | Arrays |
 * |---|---|
 * | a scalar of a fixed width `w` | `n` elements of `w` |
 * | `String` | its bytes (`w` = 1, no terminating zero), and `n` `UInt64` ends |
 * | `FixedString(N)` | `n·N` bytes (`w` = 1) |
 * | `Nullable(T)` | `T`'s, and a null map of `n` bytes |
 * | `Array(T)` | `n` `UInt64` ends, and `T`'s for all the elements |
 * | `Map(K, V)` | `n` `UInt64` ends, and `K`'s and `V`'s for all the entries |
 * | `Tuple(T1, ...)` | each element's |
 *
 * `LowCardinality(T)` is counted as `T`, and domains as the types they are views
 * of (`Point` as `Tuple(Float64, Float64)`). The types without a layout of fixed arrays
 * (`Variant`, `Dynamic`, `JSON`, `AggregateFunction`, `QBit`, `Nothing`) are counted by
 * what their values take here ([`value_bytes`]).
 *
 * # Examples
 *
 * ```
 * use coordinator_columns::ColumnBuffer;
 * use coordinator_types::{DataType, Value};
 *
 * # fn main() -> coordinator_types::Result<()> {
 * let mut column = ColumnBuffer::new(&DataType::UInt32);
 * for i in 0..1600 {
 *     column.push(Value::UInt64(i))?;
 * }
 * // 1600 · 4 bytes and 128 of padding, rounded up to a power of two.
 * assert_eq!(column.allocated_bytes(), 8192);
 * # Ok(())
 * # }
 * ```
 */

use coordinator_fileformat::value_codec::fixed_size;
use coordinator_types::{DataType, Value, value_bytes};

/** Padding after the modeled array's elements, before rounding. */
const PAD_RIGHT: u64 = 63;
/** Padding before the modeled array's elements, before rounding. */
const PAD_LEFT: u64 = 64;

/**
 * The modeled bytes of a padded array of `elements` elements of `width` bytes,
 * sized for them at once: the elements and the padding, rounded up to a power of two; an
 * array of no element, never allocated, counts its padding alone.
 *
 * # Examples
 *
 * ```ignore
 * assert_eq!(pod_bytes(100, 4), 1024); // 400 + 64 + 64, rounded up
 * assert_eq!(pod_bytes(0, 1), 127); // 64 + 63
 * ```
 */
pub(crate) fn pod_bytes(elements: u64, width: u64) -> u64 {
    let width = width.max(1);
    let pad_right = PAD_RIGHT.next_multiple_of(width);
    let pad_left = PAD_LEFT.next_multiple_of(lcm(width, 16));
    if elements == 0 {
        return pad_left + pad_right;
    }
    elements
        .saturating_mul(width)
        .saturating_add(pad_left + pad_right)
        .checked_next_power_of_two()
        .unwrap_or(u64::MAX)
}

/** The least common multiple of `a` and `b`, both above 0. */
fn lcm(a: u64, b: u64) -> u64 {
    let (mut x, mut y) = (a, b);
    while y != 0 {
        (x, y) = (y, x % y);
    }
    a / x * b
}

/**
 * The modeled bytes of the `values` of a column of type `ty` (see the [module documentation](self)). A NULL counts as the
 * type's default value, which occupies the nested column beneath the null map.
 */
pub(crate) fn values_bytes(ty: &DataType, values: &[&Value]) -> u64 {
    let n = values.len() as u64;
    match ty.storage_type() {
        DataType::Nullable(inner) => pod_bytes(n, 1) + values_bytes(&inner, values),
        DataType::LowCardinality(inner) => values_bytes(&inner, values),
        DataType::String => {
            let chars = values
                .iter()
                .map(|v| {
                    if let Value::String(s) = v {
                        s.len() as u64
                    } else {
                        0
                    }
                })
                .sum();
            pod_bytes(chars, 1) + pod_bytes(n, 8)
        }
        DataType::Bitmap => {
            let bytes = values
                .iter()
                .map(|v| {
                    if let Value::Bitmap(bm) = v {
                        bm.encoded_len() as u64
                    } else {
                        0
                    }
                })
                .sum();
            pod_bytes(bytes, 1) + pod_bytes(n, 8)
        }
        DataType::FixedString(width) => pod_bytes(n * u64::from(width), 1),
        DataType::Array(element) => {
            if let Some(bytes) = primitive_array_bytes(&element, values.iter().copied(), n) {
                return bytes;
            }
            let items: Vec<&Value> = values
                .iter()
                .flat_map(|v| match v {
                    Value::Array(items) => &items[..],
                    _ => &[],
                })
                .collect();
            pod_bytes(n, 8) + values_bytes(&element, &items)
        }
        DataType::Map(def) => {
            let entries: Vec<&(Value, Value)> = values
                .iter()
                .flat_map(|v| match v {
                    Value::Map(entries) => &entries[..],
                    _ => &[],
                })
                .collect();
            let keys: Vec<&Value> = entries.iter().map(|(k, _)| k).collect();
            let items: Vec<&Value> = entries.iter().map(|(_, v)| v).collect();
            pod_bytes(n, 8) + values_bytes(&def.key, &keys) + values_bytes(&def.value, &items)
        }
        DataType::Tuple(def) => def
            .elements
            .iter()
            .enumerate()
            .map(|(i, element)| {
                let column: Vec<&Value> = values
                    .iter()
                    .map(|v| match v {
                        Value::Tuple(items) => items.get(i).unwrap_or(&Value::Null),
                        _ => &Value::Null,
                    })
                    .collect();
                values_bytes(element, &column)
            })
            .sum(),
        storage => match fixed_size(&storage) {
            Some(width) if width > 0 => pod_bytes(n, width as u64),
            _ => values.iter().map(|v| value_bytes(v) as u64).sum(),
        },
    }
}

/** Fixed-width numeric array elements occupy one stream regardless of their values. */
pub(crate) fn primitive_array_bytes<'a>(
    element: &DataType,
    rows: impl Iterator<Item = &'a Value>,
    count: u64,
) -> Option<u64> {
    let width = element.number_size()?;
    let elements = rows
        .map(|row| match row {
            Value::Array(items) => items.len() as u64,
            _ => 0,
        })
        .sum();
    Some(pod_bytes(count, 8) + pod_bytes(elements, width as u64))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pod_bytes_follows_the_padded_pod_array() {
        // The UInt32 blocks of the engine's Memory cap examples.
        assert_eq!(pod_bytes(100, 4), 1024);
        assert_eq!(pod_bytes(1000, 4), 8192);
        assert_eq!(pod_bytes(1600, 4), 8192);
        assert_eq!(pod_bytes(10000, 4), 65536);
        // Padding rounds to whole elements: 63 → 64 for 8 bytes, 64 → 64 (lcm(8, 16) = 16).
        assert_eq!(pod_bytes(1, 8), 256);
        // 32-byte elements: 63 → 64 after, 64 → 64 before (lcm(32, 16) = 32).
        assert_eq!(pod_bytes(1, 32), 256);
        // 3-byte elements: 63 → 63 after, 64 → 96 before (lcm(3, 16) = 48).
        assert_eq!(pod_bytes(10, 3), 256);
        assert_eq!(pod_bytes(0, 1), 127);
        assert_eq!(pod_bytes(0, 4), 128);
    }

    #[test]
    fn composites_count_their_arrays() {
        let ty = DataType::from_name("Array(UInt8)").unwrap();
        let rows = [
            Value::Array(vec![Value::UInt64(1), Value::UInt64(2)].into()),
            Value::Array(Box::new([])),
        ];
        // Two ends (256), two UInt8 elements (2 + 127 → 256).
        assert_eq!(
            values_bytes(&ty, &rows.iter().collect::<Vec<_>>()),
            256 + 256
        );
        let ty = DataType::from_name("Tuple(UInt8, String)").unwrap();
        let rows = [Value::Tuple(
            vec![Value::UInt64(1), Value::string("ab")].into(),
        )];
        // UInt8 (1 + 127 → 128), chars (2 + 127 → 256), ends (8 + 128 → 256).
        assert_eq!(
            values_bytes(&ty, &rows.iter().collect::<Vec<_>>()),
            128 + 256 + 256
        );
        let ty = DataType::from_name("Map(String, UInt64)").unwrap();
        let rows = [Value::Map(
            vec![(Value::string("k"), Value::UInt64(1))].into(),
        )];
        // Ends (256), the key's chars (1 + 127 → 128) and ends (256), the value (256).
        assert_eq!(
            values_bytes(&ty, &rows.iter().collect::<Vec<_>>()),
            256 + (128 + 256) + 256
        );
        let ty = DataType::from_name("Nullable(String)").unwrap();
        let rows = [Value::Null, Value::string("x")];
        // The null map (2 + 127 → 256), the chars (1 + 127 → 128), the ends (256).
        assert_eq!(
            values_bytes(&ty, &rows.iter().collect::<Vec<_>>()),
            256 + 128 + 256
        );
    }
}
