/*!
 * The sorting key of a table of an engine with [`Capability::SortingKey`]: its storage
 * clause's `ORDER BY` and `PRIMARY KEY`, resolved against the table's columns. The
 * engine registry resolves it when it binds the table ([`EngineRegistry`]), so every
 * engine with the capability, and the planner, read the same key
 * ([`StorageBinding::sorting_key`]).
 *
 * Sorting-key rules for keys
 * of bare columns:
 *
 * | Clause | Sorting key | Primary key |
 * |---|---|---|
 * | neither | empty: rows keep the order they are written in | empty |
 * | `ORDER BY k` | `k` | `k` |
 * | `PRIMARY KEY k` | `k` | `k` |
 * | `ORDER BY s PRIMARY KEY p` | `s` | `p`, which must be a prefix of `s` |
 *
 * A key is a column name, a parenthesized list of them, or `tuple(...)` of them; `()` and
 * `tuple()` are the empty key. Each column must be a stored column of the table, at most
 * once in the key, of a type whose values compare and hold no NULL
 * ([`DataType::validate_primary_key`]): parts are merged by comparing keys, so a key the
 * engine could not order is refused when the table is created.
 *
 * [`Capability::SortingKey`]: coordinator_catalog::Capability::SortingKey
 * [`EngineRegistry`]: crate::EngineRegistry
 * [`StorageBinding::sorting_key`]: coordinator_catalog::StorageBinding::sorting_key
 * [`DataType::validate_primary_key`]: coordinator_types::DataType::validate_primary_key
 */

use coordinator_catalog::{SortingKey, TableDef};
use coordinator_sql::{Expr, StorageClause, StorageKey};
use coordinator_types::{Error, ErrorCode, Result};

/**
 * Resolve the sorting key `clause` gives `table`.
 *
 * # Arguments
 *
 * * `table` - The table's definition: its columns, by name.
 * * `clause` - The table's storage clause; `None` (or one without `ORDER BY` and
 *   `PRIMARY KEY`) gives the empty key.
 *
 * # Returns
 *
 * The key as column positions, with the length of its primary-key prefix.
 *
 * # Errors
 *
 * * `SORTING_KEY_ELEMENT_NOT_A_STORED_COLUMN` - an element is an expression or a
 *   constant rather than a column name, or names a `VIRTUAL` generated column.
 * * `UNKNOWN_COLUMN` - an element names no column of the table.
 * * `DUPLICATE_SORTING_KEY_COLUMN` - `ORDER BY` or `PRIMARY KEY` names a column twice.
 * * `PRIMARY_KEY_NOT_PREFIX_OF_SORTING_KEY` - both are given, and `PRIMARY KEY` is not a
 *   prefix of `ORDER BY`.
 * * `ILLEGAL_TYPE_OF_ARGUMENT` - a key column's type is `Nullable`, holds one, or has
 *   values that do not compare.
 *
 * # Examples
 *
 * ```ignore
 * // CREATE TABLE t(a Int64, b String, c Float64) ORDER BY (b, a) PRIMARY KEY b
 * let key = resolve_sorting_key(&table, Some(&clause))?;
 * assert_eq!((key.columns, key.primary_len), (vec![1, 0], 1));
 * ```
 */
pub(crate) fn resolve_sorting_key(
    table: &TableDef,
    clause: Option<&StorageClause>,
) -> Result<SortingKey> {
    let order_by = clause
        .and_then(|c| c.order_by.as_ref())
        .map(StorageKey::items);
    let primary_key = clause
        .and_then(|c| c.primary_key.as_ref())
        .map(StorageKey::items);
    let columns = match (order_by, primary_key) {
        (Some(key), _) => key_columns(table, key, "ORDER BY")?,
        (None, Some(key)) => key_columns(table, key, "PRIMARY KEY")?,
        (None, None) => Vec::new(),
    };
    let primary_len = match (order_by, primary_key) {
        (Some(_), Some(key)) => {
            let primary = key_columns(table, key, "PRIMARY KEY")?;
            if !columns.starts_with(&primary) {
                return Err(Error::new(
                    ErrorCode::PrimaryKeyNotPrefixOfSortingKey,
                    format!(
                        "PRIMARY KEY ({}) of table {} is not a prefix of its ORDER BY ({})",
                        names(table, &primary),
                        table.name,
                        names(table, &columns)
                    ),
                ));
            }
            primary.len()
        }
        _ => columns.len(),
    };
    for &position in &columns {
        let column = &table.columns[position];
        column.data_type.validate_primary_key().map_err(|e| {
            e.with_context(format_args!(
                "sorting key column {}.{}",
                table.name, column.name
            ))
        })?;
    }
    Ok(SortingKey {
        columns,
        primary_len,
    })
}

/**
 * The column positions of the key items `elements` ([`StorageKey::items`]) of the clause
 * named `clause` (`ORDER BY` or `PRIMARY KEY`, for the messages).
 *
 * # Errors
 *
 * `SORTING_KEY_ELEMENT_NOT_A_STORED_COLUMN`, `UNKNOWN_COLUMN`, and
 * `DUPLICATE_SORTING_KEY_COLUMN`, as [`resolve_sorting_key`].
 */
fn key_columns(table: &TableDef, elements: &[Expr], clause: &str) -> Result<Vec<usize>> {
    let mut columns: Vec<usize> = Vec::with_capacity(elements.len());
    for (number, element) in elements.iter().enumerate() {
        let Expr::Column {
            schema: None,
            table: None,
            name,
        } = element
        else {
            return Err(Error::new(
                ErrorCode::SortingKeyElementNotAStoredColumn,
                format!(
                    "element {} of {clause} of table {} is not a column name: a sorting key is made of columns",
                    number + 1,
                    table.name
                ),
            ));
        };
        let Some(position) = table
            .columns
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(name))
        else {
            return Err(Error::new(
                ErrorCode::UnknownColumn,
                format!("table {} has no column named {name}", table.name),
            ));
        };
        if !table.stores_column(position) {
            return Err(Error::new(
                ErrorCode::SortingKeyElementNotAStoredColumn,
                format!(
                    "column {}.{} of {clause} is not stored (a VIRTUAL generated column), so it cannot be in a sorting key",
                    table.name, table.columns[position].name
                ),
            ));
        }
        if columns.contains(&position) {
            return Err(Error::new(
                ErrorCode::DuplicateSortingKeyColumn,
                format!(
                    "column {} appears twice in {clause} of table {}",
                    table.columns[position].name, table.name
                ),
            ));
        }
        columns.push(position);
    }
    Ok(columns)
}

/** The names of the columns at `positions`, comma-separated, for a message. */
fn names(table: &TableDef, positions: &[usize]) -> String {
    positions
        .iter()
        .map(|&p| table.columns[p].name.as_str())
        .collect::<Vec<_>>()
        .join(", ")
}
