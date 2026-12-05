/*!
 * [`Key`]: the sorting key of an open table, as the engine compares it.
 */

use std::cmp::Ordering;

use coordinator_catalog::TableDef;
use coordinator_columns::ColumnBuffer;
use coordinator_types::{Collation, DataType, NullOrder, Result, Value, compare_values};

use crate::bad_definition;

/**
 * The sorting key of a table: its columns, their names and types, and how many of them
 * form the primary key. Keys compare column by column with `compare_values` under the binary
 * collation, NaN last (`NullOrder::Greatest`), the order the engine sorts a `MergeTree`
 * table in; the key's types hold no NULL (the binder refuses `Nullable` key columns).
 *
 * # Examples
 *
 * ```ignore
 * let key = Key::of(&table)?; // ORDER BY (b, a) PRIMARY KEY b
 * assert_eq!((key.columns.as_slice(), key.primary_len), (&[1, 0][..], 1));
 * ```
 */
#[derive(Debug, Clone, PartialEq)]
pub struct Key {
    /** The positions of the key's columns in the table's rows, in key order. */
    pub columns: Vec<usize>,
    /**
     * The names of those columns, as a part records them: `CHANGE TABLE ... ADD COLUMN ...
     * FIRST` moves a column's position and leaves its name.
     */
    pub names: Vec<String>,
    /** The types of those columns. */
    pub types: Vec<DataType>,
    /** How many of the columns, from the first, are the primary key. */
    pub primary_len: usize,
}

impl Key {
    /**
     * The key of `table`, as the registry resolved it when it bound the table.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when the binding has no key: the table was not bound by a registry
     * that knows the engine has a sorting key.
     */
    pub fn of(table: &TableDef) -> Result<Key> {
        let Some(key) = &table.storage.sorting_key else {
            return Err(bad_definition(
                table,
                "the table has no resolved sorting key",
            ));
        };
        let types = key
            .columns
            .iter()
            .map(|&c| table.columns[c].data_type.clone())
            .collect();
        let names = key
            .columns
            .iter()
            .map(|&c| table.columns[c].name.clone())
            .collect();
        Ok(Key {
            columns: key.columns.clone(),
            names,
            types,
            primary_len: key.primary_len,
        })
    }

    /** The types of the primary key's columns. */
    pub fn primary_types(&self) -> &[DataType] {
        &self.types[..self.primary_len]
    }
}

/** Compare two values of the key column type `ty` in key order. */
pub fn compare_key_values(ty: &DataType, a: &Value, b: &Value) -> Ordering {
    compare_values(ty, a, b, NullOrder::Greatest, Collation::Binary)
}

/**
 * Compare row `a_row` of the key column `a` with row `b_row` of `b`, a buffer of the same
 * column, in key order: the order of [`compare_key_values`] on their values, without
 * making them.
 */
pub fn compare_key_rows(
    a: &ColumnBuffer,
    a_row: usize,
    b: &ColumnBuffer,
    b_row: usize,
) -> Ordering {
    a.compare_at(a_row, b, b_row, NullOrder::Greatest)
}

/**
 * Compare the key tuples `a` and `b`, of the leading columns of a key whose types are
 * `types`, column by column; only the columns both hold are compared, so a prefix equals
 * every key it starts.
 *
 * # Examples
 *
 * ```
 * use std::cmp::Ordering;
 * use coordinator_storage_mergecolumns::compare_keys;
 * use coordinator_types::{DataType, Value};
 *
 * let types = [DataType::Int64, DataType::Float64];
 * let a = [Value::Int64(1), Value::Float64(f64::NAN)];
 * let b = [Value::Int64(1), Value::Float64(2.0)];
 * assert_eq!(compare_keys(&types, &a, &b), Ordering::Greater); // NaN sorts last
 * assert_eq!(compare_keys(&types, &a[..1], &b), Ordering::Equal);
 * ```
 */
pub fn compare_keys(types: &[DataType], a: &[Value], b: &[Value]) -> Ordering {
    for ((ty, a), b) in types.iter().zip(a).zip(b) {
        match compare_key_values(ty, a, b) {
            Ordering::Equal => {}
            other => return other,
        }
    }
    Ordering::Equal
}
