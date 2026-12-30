use std::cmp::Ordering;

use coordinator_columns::Column;
use coordinator_types::{
    Collation, DataType, NullOrder, Value, compare_bytes, compare_values, compare_with_sort_key,
    sort_key_bytes,
};

/** One column's canonical key: a [`Value`] whose `Eq` and `Hash` tell groups apart. */
pub(crate) type CellKey = Value;

pub(crate) fn cell_key(v: &Value, c: Collation) -> CellKey {
    match v {
        Value::Float64(f) if f.is_nan() => Value::Float64(f64::NAN),
        Value::String(bytes) if !c.is_binary() => Value::String(sort_key_bytes(bytes, c)),
        Value::Array(items) => Value::Array(items.iter().map(|it| cell_key(it, c)).collect()),
        Value::Tuple(items) => Value::Tuple(items.iter().map(|it| cell_key(it, c)).collect()),
        Value::Map(entries) => Value::Map(
            entries
                .iter()
                .map(|(k, v)| (nested_key(k), nested_key(v)))
                .collect(),
        ),
        Value::Variant(member) => Value::Variant(Box::new((member.0, nested_key(&member.1)))),
        other => other.clone(),
    }
}

/** The key of a value nested in a container: a collation applies at the top level only. */
fn nested_key(v: &Value) -> Value {
    cell_key(v, Collation::Binary)
}

/**
 * The whole-row key: one [`CellKey`] per column under its collation. If `collations`
 * is shorter than the row (or empty, as for the recursive-CTE `UNION` dedup in `ops::cte`,
 * whose plan carries no per-column collation), the remaining columns default to
 * [`Collation::Binary`]. The collation-aware callers (`DISTINCT`, `GROUP BY`, compound set
 * ops, and window `PARTITION BY`) pass a full per-column `collations` slice resolved at
 * plan time.
 */
pub(crate) fn row_key(row: &[Value], collations: &[Collation]) -> Vec<CellKey> {
    row.iter()
        .enumerate()
        .map(|(i, v)| cell_key(v, collations.get(i).copied().unwrap_or(Collation::Binary)))
        .collect()
}

/**
 * The key a hash join matches `v` by under collation `c`, or `None` when `v` matches
 * nothing: NULL. Floating keys use their exact bits, as the engine hash joins do:
 * equal NaN representations match, while `0.0` and `-0.0` remain separate keys.
 */
pub(crate) fn join_key(v: &Value, c: Collation) -> Option<CellKey> {
    match v {
        Value::Null => None,
        Value::Float64(_) => Some(v.clone()),
        _ => Some(cell_key(v, c)),
    }
}

/** A scalar hash/sort key read directly from a column. */
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum BlockKey {
    Null,
    Unsigned(u64),
    Signed(i64),
    Float(u64),
    String(Box<[u8]>),
    /** Pre-computed ICU locale sort-key bytes (compared & hashed directly bytewise). */
    SortKey(Box<[u8]>),
    Value(Value),
}

impl BlockKey {
    pub(crate) fn bytes(&self) -> u64 {
        (size_of::<BlockKey>()
            + match self {
                Self::String(bytes) | Self::SortKey(bytes) => bytes.len(),
                Self::Value(value) => coordinator_types::value_bytes(value),
                _ => 0,
            }) as u64
    }

    pub(crate) fn compare(
        &self,
        other: &Self,
        ty: &DataType,
        nulls: NullOrder,
        collation: Collation,
    ) -> Ordering {
        let null_order = || match nulls {
            NullOrder::Greatest => Ordering::Greater,
            NullOrder::Least => Ordering::Less,
        };
        match (self, other) {
            (Self::Null, Self::Null) => Ordering::Equal,
            (Self::Null, _) => null_order(),
            (_, Self::Null) => null_order().reverse(),
            (Self::Unsigned(a), Self::Unsigned(b)) => a.cmp(b),
            (Self::Signed(a), Self::Signed(b)) => a.cmp(b),
            (Self::Float(a), Self::Float(b)) => {
                let a = f64::from_bits(*a);
                let b = f64::from_bits(*b);
                match (a.is_nan(), b.is_nan()) {
                    (true, true) => Ordering::Equal,
                    (true, false) => null_order(),
                    (false, true) => null_order().reverse(),
                    (false, false) => a.partial_cmp(&b).unwrap_or(Ordering::Equal),
                }
            }
            (Self::String(a), Self::String(b)) => compare_bytes(a, b, collation),
            (Self::SortKey(a), Self::SortKey(b)) => a.cmp(b),
            (Self::String(a), Self::SortKey(b)) => compare_with_sort_key(a, b, collation),
            (Self::SortKey(a), Self::String(b)) => compare_with_sort_key(b, a, collation).reverse(),
            // `BlockKey::Value` stores canonical `cell_key` values whose nested strings are
            // already pre-computed locale sort keys; compare bytewise so non-binary collations
            // are never applied a second time to binary sort-key bytes.
            (Self::Value(a), Self::Value(b)) => compare_values(ty, a, b, nulls, Collation::Binary),
            _ => compare_values(ty, &self.value(), &other.value(), nulls, collation),
        }
    }

    pub(crate) fn value(&self) -> Value {
        match self {
            Self::Null => Value::Null,
            Self::Unsigned(value) => Value::UInt64(*value),
            Self::Signed(value) => Value::Int64(*value),
            Self::Float(bits) => Value::Float64(f64::from_bits(*bits)),
            Self::String(bytes) | Self::SortKey(bytes) => Value::String(bytes.clone()),
            Self::Value(value) => value.clone(),
        }
    }

    pub(crate) fn from_value(value: Value, collation: Collation) -> Self {
        match cell_key(&value, collation) {
            Value::Null => Self::Null,
            Value::UInt64(value) => Self::Unsigned(value),
            Value::Int64(value) => Self::Signed(value),
            Value::Float64(value) => Self::Float(if value.is_nan() {
                f64::NAN.to_bits()
            } else {
                value.to_bits()
            }),
            Value::String(value) if !collation.is_binary() => Self::SortKey(value),
            Value::String(value) => Self::String(value),
            value => Self::Value(value),
        }
    }
}

/** Read one canonical key without constructing a `Value` for primitive types. */
pub(crate) fn column_key(column: &Column, row: usize, collation: Collation) -> BlockKey {
    if column.is_null(row) {
        return BlockKey::Null;
    }
    match column
        .data_type()
        .remove_low_cardinality_recursive()
        .remove_nullable()
    {
        DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
            let value = column.as_f64(row).unwrap_or_default();
            BlockKey::Float(if value.is_nan() {
                f64::NAN.to_bits()
            } else {
                value.to_bits()
            })
        }
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Date32
        | DataType::Time
        | DataType::DateTime64(..)
        | DataType::Time64(_)
        | DataType::Interval(_)
        | DataType::Enum8(_)
        | DataType::Enum16(_) => BlockKey::Signed(column.as_i64(row).unwrap_or_default()),
        DataType::Bool
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Date
        | DataType::DateTime(_)
        | DataType::IPv4 => BlockKey::Unsigned(column.as_u64(row).unwrap_or_default()),
        DataType::String | DataType::FixedString(_) => {
            let bytes = column.as_bytes(row).unwrap_or_default();
            if collation.is_binary() {
                BlockKey::String(bytes.into())
            } else {
                BlockKey::SortKey(sort_key_bytes(bytes, collation))
            }
        }
        _ => BlockKey::Value(cell_key(
            &column.value(row).unwrap_or(Value::Null),
            collation,
        )),
    }
}

/** Read one equijoin key directly from a column; NULL never joins. */
pub(crate) fn column_join_key(
    column: &Column,
    row: usize,
    collation: Collation,
) -> Option<BlockKey> {
    if column.is_null(row) {
        return None;
    }
    if matches!(
        column
            .data_type()
            .remove_low_cardinality_recursive()
            .remove_nullable(),
        DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64
    ) {
        return Some(BlockKey::Float(column.as_f64(row)?.to_bits()));
    }
    match column_key(column, row, collation) {
        BlockKey::Null => None,
        key => Some(key),
    }
}

pub(crate) fn compare_key_lists(
    left: &[BlockKey],
    right: &[BlockKey],
    keys: &[coordinator_expr::SortKey],
) -> Ordering {
    for (position, key) in keys.iter().enumerate() {
        let nulls = key.order().null_order();
        let ordering = left[position].compare(&right[position], &key.ty, nulls, key.collation);
        let ordering = if key.desc {
            ordering.reverse()
        } else {
            ordering
        };
        if ordering != Ordering::Equal {
            return ordering;
        }
    }
    Ordering::Equal
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(text: &str) -> Value {
        Value::string(text)
    }

    #[test]
    fn every_nan_is_one_key_and_signed_zeros_differ() {
        let nan = cell_key(&Value::Float64(f64::NAN), Collation::Binary);
        assert_eq!(cell_key(&Value::Float64(-f64::NAN), Collation::Binary), nan);
        assert_ne!(
            cell_key(&Value::Float64(0.0), Collation::Binary),
            cell_key(&Value::Float64(-0.0), Collation::Binary)
        );
        let in_array = |f: f64| {
            cell_key(
                &Value::Array(Box::new([Value::Float64(f)])),
                Collation::Binary,
            )
        };
        assert_eq!(in_array(f64::NAN), in_array(-f64::NAN));
    }

    #[test]
    fn values_of_different_variants_do_not_collide() {
        assert_ne!(
            cell_key(&Value::UInt64(2), Collation::Binary),
            cell_key(&Value::Int64(2), Collation::Binary)
        );
        assert_ne!(
            cell_key(&Value::UInt64(2), Collation::Binary),
            cell_key(&s("2"), Collation::Binary)
        );
        assert_ne!(
            cell_key(&Value::Null, Collation::Binary),
            cell_key(&Value::UInt64(0), Collation::Binary)
        );
    }

    #[test]
    fn row_key_defaults_extra_columns_to_binary() {
        let k1 = row_key(&[s("ABC"), s("ABC")], &[Collation::Binary]);
        let k2 = row_key(&[s("abc"), s("abc")], &[Collation::Binary]);
        assert_ne!(k1[0], k2[0]);
        assert_ne!(k1[1], k2[1]);
    }

    #[test]
    fn joins_skip_null_and_preserve_floating_key_bits() {
        assert_eq!(join_key(&Value::Null, Collation::Binary), None);
        assert_eq!(
            join_key(&Value::Float64(f64::NAN), Collation::Binary),
            Some(Value::Float64(f64::NAN))
        );
        assert_ne!(
            join_key(&Value::Float64(0.0), Collation::Binary),
            join_key(&Value::Float64(-0.0), Collation::Binary)
        );
        assert_eq!(join_key(&s("A"), Collation::Binary), Some(s("A")));
    }

    #[test]
    fn block_key_compare_does_not_double_collate_compound_values() {
        use std::sync::Arc;

        use coordinator_columns::{Column, ColumnBuffer};
        use coordinator_types::{TextCollator, intern_collator};

        struct InvertBytesCollator;
        impl TextCollator for InvertBytesCollator {
            fn name(&self) -> &str {
                "test_invert_bytes_keys"
            }
            fn write_sort_key(&self, bytes: &[u8], out: &mut Vec<u8>) {
                // Applying this collator twice inverts the order back, exposing double-collation.
                out.extend(bytes.iter().map(|b| !b));
            }
        }

        let collation = intern_collator("test_invert_bytes_keys", |_| {
            Ok(Arc::new(InvertBytesCollator))
        })
        .unwrap();

        let array_ty = DataType::from_name("Array(String)").unwrap();
        let mut array_buf = ColumnBuffer::new(&array_ty);
        array_buf
            .push(Value::Array(Box::new([s("alpha")])))
            .unwrap();
        array_buf.push(Value::Array(Box::new([s("beta")]))).unwrap();
        let array_col = Column::new(Arc::new(array_buf));
        let ka = column_key(&array_col, 0, collation);
        let kb = column_key(&array_col, 1, collation);
        assert_eq!(
            ka.compare(&kb, &array_ty, NullOrder::Greatest, collation),
            Ordering::Greater
        );
        assert_eq!(
            ka.compare(&ka, &array_ty, NullOrder::Greatest, collation),
            Ordering::Equal
        );

        let tuple_ty = DataType::from_name("Tuple(String, Int64)").unwrap();
        let ta = BlockKey::from_value(
            Value::Tuple(Box::new([s("alpha"), Value::Int64(1)])),
            collation,
        );
        let tb = BlockKey::from_value(
            Value::Tuple(Box::new([s("beta"), Value::Int64(1)])),
            collation,
        );
        assert_eq!(
            ta.compare(&tb, &tuple_ty, NullOrder::Greatest, collation),
            Ordering::Greater
        );
    }
}
