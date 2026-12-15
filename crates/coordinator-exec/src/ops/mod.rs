pub(crate) mod aggregate;
pub(crate) mod block;
pub(crate) mod block_limit;
pub(crate) mod column_sort;
pub(crate) mod cte;
pub(crate) mod distinct;
pub(crate) mod distinct_on;
pub(crate) mod expand;
pub(crate) mod explain;
pub(crate) mod fill;
pub(crate) mod filter;
pub(crate) mod join;
pub(crate) mod lateral;
pub(crate) mod limit;
pub(crate) mod limit_by;
pub(crate) mod parallel;
pub(crate) mod project;
mod projection;
mod ranked;
pub(crate) mod scan;
pub(crate) mod setop;
pub(crate) mod sort;
pub(crate) mod system_scan;
pub(crate) mod table_function;
pub(crate) mod unpivot;
pub(crate) mod values;
pub(crate) mod window;

pub(crate) mod sortkey;

/** CHECK and Nested-size validation for logical rows. */
pub(crate) mod constraints;
/** Row-addressed `UPDATE`, `DELETE`, and `MERGE` cursors with `RETURNING` and `CHECK` enforcement. */
pub(crate) mod dml;
/** Dependency-ordered ALIAS evaluation and stored row fills. */
pub(crate) mod generated;
/** Stream rows into an append-only engine after defaults and constraints are evaluated. */
pub(crate) mod insert;
/** Stream rows into a writable external table function (`INSERT INTO FUNCTION s3/r2`). */
pub(crate) mod insert_function;
/** Runtime execution of compiled SQL triggers (`BEFORE`/`AFTER`, `ROW`/`STATEMENT`). */
pub(crate) mod trigger;

use coordinator_types::{Row, Value};

/**
 * Prepend the `outer` row to a leaf's `local` row (`outer ++ local`). Empty `outer`
 * (the common top-level case) returns `local` unchanged with no allocation or copy;
 * otherwise the outer columns (cloned) come first, then `local`, in one allocation sized
 * to the final width.
 */
pub(crate) fn with_outer(outer: &[Value], mut local: Row) -> Row {
    if outer.is_empty() {
        return local;
    }
    let mut row = Vec::with_capacity(outer.len() + local.len());
    row.extend(outer.iter().cloned());
    row.append(&mut local);
    row
}
