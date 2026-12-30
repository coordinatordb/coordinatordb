use std::cmp::Ordering;

use coordinator_columns::{Column, ColumnView, OffsetsView, RowSelection};
use coordinator_expr::SortKey;
use coordinator_types::{
    Collation, NullOrder, Result, Value, compare_bytes, compare_values, compare_with_sort_key,
};

use crate::keys::{BlockKey, cell_key};

/** A dense, non-null native key column that can compare rows without per-row accessors. */
pub(crate) enum KeySlice<'a> {
    U8(&'a [u8]),
    U16(&'a [u16]),
    U32(&'a [u32]),
    I8(&'a [i8]),
    I16(&'a [i16]),
    I32(&'a [i32]),
    U64(&'a [u64]),
    I64(&'a [i64]),
    F64(&'a [f64]),
    String {
        ends: OffsetsView<'a>,
        bytes: &'a [u8],
        start: usize,
    },
}

fn string_row<'a>(ends: OffsetsView<'a>, bytes: &'a [u8], row: usize) -> &'a [u8] {
    let start = if row == 0 { 0 } else { ends.end(row - 1) };
    &bytes[start..ends.end(row)]
}

/**
 * Dense native view of one key column, or `None` when the column needs the generic path.
 */
pub(crate) fn dense_key_slice(column: &Column) -> Option<KeySlice<'_>> {
    let Column::Buffer { values, selection } = column else {
        return None;
    };
    let (start, end) = match selection {
        RowSelection::All => (0, values.len()),
        RowSelection::Range { start, end } => (*start as usize, *end as usize),
        RowSelection::Indices(_) => return None,
    };
    let view = values.view();
    if view.nulls.is_some() {
        return None;
    }
    match view.values {
        ColumnView::UInt8(values) => Some(KeySlice::U8(&values[start..end])),
        ColumnView::UInt16(values) => Some(KeySlice::U16(&values[start..end])),
        ColumnView::UInt32(values) => Some(KeySlice::U32(&values[start..end])),
        ColumnView::Int8(values) => Some(KeySlice::I8(&values[start..end])),
        ColumnView::Int16(values) => Some(KeySlice::I16(&values[start..end])),
        ColumnView::Int32(values) => Some(KeySlice::I32(&values[start..end])),
        ColumnView::UInt64(values) => Some(KeySlice::U64(&values[start..end])),
        ColumnView::Int64(values) => Some(KeySlice::I64(&values[start..end])),
        ColumnView::Float64(values) => Some(KeySlice::F64(&values[start..end])),
        ColumnView::Strings { ends, bytes } => Some(KeySlice::String { ends, bytes, start }),
        _ => None,
    }
}

/**
 * Dense native views of the key columns, or `None` when any column needs the generic path
 * (an index selection, NULLs, a constant, or a non-native representation). A range
 * selection is dense: the slice simply starts at the range's first row.
 */
pub(crate) fn dense_key_slices(columns: &[Column]) -> Option<Vec<KeySlice<'_>>> {
    columns.iter().map(dense_key_slice).collect()
}

/**
 * Compare two rows that may reside in different dense native key batches.
 * Returns `Ordering::Equal` when all sort keys match so the caller can apply a
 * stability tie-breaker (`(block, row)`).
 */
pub(crate) fn compare_dense_block_positions(
    left_slices: &[KeySlice<'_>],
    left: usize,
    right_slices: &[KeySlice<'_>],
    right: usize,
    keys: &[SortKey],
) -> Ordering {
    for ((lslice, rslice), key) in left_slices.iter().zip(right_slices).zip(keys) {
        let order = match (lslice, rslice) {
            (KeySlice::U8(lv), KeySlice::U8(rv)) => lv[left].cmp(&rv[right]),
            (KeySlice::U16(lv), KeySlice::U16(rv)) => lv[left].cmp(&rv[right]),
            (KeySlice::U32(lv), KeySlice::U32(rv)) => lv[left].cmp(&rv[right]),
            (KeySlice::U64(lv), KeySlice::U64(rv)) => lv[left].cmp(&rv[right]),
            (KeySlice::I8(lv), KeySlice::I8(rv)) => lv[left].cmp(&rv[right]),
            (KeySlice::I16(lv), KeySlice::I16(rv)) => lv[left].cmp(&rv[right]),
            (KeySlice::I32(lv), KeySlice::I32(rv)) => lv[left].cmp(&rv[right]),
            (KeySlice::I64(lv), KeySlice::I64(rv)) => lv[left].cmp(&rv[right]),
            (
                KeySlice::String {
                    ends: lends,
                    bytes: lbytes,
                    start: lstart,
                },
                KeySlice::String {
                    ends: rends,
                    bytes: rbytes,
                    start: rstart,
                },
            ) => compare_bytes(
                string_row(*lends, lbytes, lstart + left),
                string_row(*rends, rbytes, rstart + right),
                key.collation,
            ),
            (KeySlice::F64(lv), KeySlice::F64(rv)) => {
                lv[left].partial_cmp(&rv[right]).unwrap_or_else(|| {
                    let cmp = lv[left].is_nan().cmp(&rv[right].is_nan());
                    if key.order().null_order() == NullOrder::Least {
                        cmp.reverse()
                    } else {
                        cmp
                    }
                })
            }
            _ => unreachable!("key columns share the same physical representation across blocks"),
        };
        if !order.is_eq() {
            return if key.desc { order.reverse() } else { order };
        }
    }
    Ordering::Equal
}

/** Compare two positions of the same native key batch. Input order resolves ties. */
pub(crate) fn compare_dense_positions(
    slices: &[KeySlice],
    keys: &[SortKey],
    left: usize,
    right: usize,
) -> Ordering {
    compare_dense_block_positions(slices, left, slices, right, keys).then(left.cmp(&right))
}

/** Keep rows whose leading key could beat the initial threshold, including ties. */
pub(crate) fn competitive_leading_rows(
    column: &KeySlice<'_>,
    bound: &BlockKey,
    key: &SortKey,
    rows: usize,
) -> Option<Vec<u32>> {
    let competitive = |ordering: Ordering| {
        if key.desc {
            !ordering.is_lt()
        } else {
            !ordering.is_gt()
        }
    };
    macro_rules! select {
        ($values:expr, $bound:expr, $ty:ty) => {
            $values
                .iter()
                .enumerate()
                .filter(|&(_, value)| competitive((*value as $ty).cmp($bound)))
                .map(|(row, _)| row as u32)
                .collect()
        };
    }
    Some(match (column, bound) {
        (KeySlice::U8(values), BlockKey::Unsigned(bound)) => select!(values, bound, u64),
        (KeySlice::U16(values), BlockKey::Unsigned(bound)) => select!(values, bound, u64),
        (KeySlice::U32(values), BlockKey::Unsigned(bound)) => select!(values, bound, u64),
        (KeySlice::U64(values), BlockKey::Unsigned(bound)) => {
            let bound = *bound;
            let mut out = Vec::new();
            let (chunks, tail) = values.as_chunks::<8>();
            if key.desc {
                for (ci, c) in chunks.iter().enumerate() {
                    if (c[0] >= bound)
                        | (c[1] >= bound)
                        | (c[2] >= bound)
                        | (c[3] >= bound)
                        | (c[4] >= bound)
                        | (c[5] >= bound)
                        | (c[6] >= bound)
                        | (c[7] >= bound)
                    {
                        let base = ci * 8;
                        for (j, &v) in c.iter().enumerate() {
                            if v >= bound {
                                out.push((base + j) as u32);
                            }
                        }
                    }
                }
                let base = chunks.len() * 8;
                for (j, &v) in tail.iter().enumerate() {
                    if v >= bound {
                        out.push((base + j) as u32);
                    }
                }
            } else {
                for (ci, c) in chunks.iter().enumerate() {
                    if (c[0] <= bound)
                        | (c[1] <= bound)
                        | (c[2] <= bound)
                        | (c[3] <= bound)
                        | (c[4] <= bound)
                        | (c[5] <= bound)
                        | (c[6] <= bound)
                        | (c[7] <= bound)
                    {
                        let base = ci * 8;
                        for (j, &v) in c.iter().enumerate() {
                            if v <= bound {
                                out.push((base + j) as u32);
                            }
                        }
                    }
                }
                let base = chunks.len() * 8;
                for (j, &v) in tail.iter().enumerate() {
                    if v <= bound {
                        out.push((base + j) as u32);
                    }
                }
            }
            out
        }
        (KeySlice::I8(values), BlockKey::Signed(bound)) => select!(values, bound, i64),
        (KeySlice::I16(values), BlockKey::Signed(bound)) => select!(values, bound, i64),
        (KeySlice::I32(values), BlockKey::Signed(bound)) => select!(values, bound, i64),
        (KeySlice::I64(values), BlockKey::Signed(bound)) => select!(values, bound, i64),
        (KeySlice::F64(values), BlockKey::Float(bits)) => {
            let bound = f64::from_bits(*bits);
            let least = key.order().null_order() == NullOrder::Least;
            let mut out = Vec::new();
            if bound.is_nan() {
                if key.desc == least {
                    return Some((0..values.len() as u32).collect());
                }
                let (chunks, tail) = values.as_chunks::<8>();
                for (ci, c) in chunks.iter().enumerate() {
                    if c[0].is_nan()
                        | c[1].is_nan()
                        | c[2].is_nan()
                        | c[3].is_nan()
                        | c[4].is_nan()
                        | c[5].is_nan()
                        | c[6].is_nan()
                        | c[7].is_nan()
                    {
                        let base = ci * 8;
                        for (j, &v) in c.iter().enumerate() {
                            if v.is_nan() {
                                out.push((base + j) as u32);
                            }
                        }
                    }
                }
                let base = chunks.len() * 8;
                for (j, &v) in tail.iter().enumerate() {
                    if v.is_nan() {
                        out.push((base + j) as u32);
                    }
                }
            } else if key.desc {
                let (chunks, tail) = values.as_chunks::<8>();
                if least {
                    for (ci, c) in chunks.iter().enumerate() {
                        if (c[0] >= bound)
                            | (c[1] >= bound)
                            | (c[2] >= bound)
                            | (c[3] >= bound)
                            | (c[4] >= bound)
                            | (c[5] >= bound)
                            | (c[6] >= bound)
                            | (c[7] >= bound)
                        {
                            let base = ci * 8;
                            for (j, &v) in c.iter().enumerate() {
                                if v >= bound {
                                    out.push((base + j) as u32);
                                }
                            }
                        }
                    }
                    let base = chunks.len() * 8;
                    for (j, &v) in tail.iter().enumerate() {
                        if v >= bound {
                            out.push((base + j) as u32);
                        }
                    }
                } else {
                    // De Morgan check: skip a chunk only when all 8 values are strictly `< bound`.
                    // NaN yields `false` for `<`, so NaN rows stay competitive under NullOrder::Greatest.
                    #[allow(clippy::neg_cmp_op_on_partial_ord)]
                    {
                        for (ci, c) in chunks.iter().enumerate() {
                            if !((c[0] < bound)
                                & (c[1] < bound)
                                & (c[2] < bound)
                                & (c[3] < bound)
                                & (c[4] < bound)
                                & (c[5] < bound)
                                & (c[6] < bound)
                                & (c[7] < bound))
                            {
                                let base = ci * 8;
                                for (j, &v) in c.iter().enumerate() {
                                    if !(v < bound) {
                                        out.push((base + j) as u32);
                                    }
                                }
                            }
                        }
                        let base = chunks.len() * 8;
                        for (j, &v) in tail.iter().enumerate() {
                            if !(v < bound) {
                                out.push((base + j) as u32);
                            }
                        }
                    }
                }
            } else {
                let (chunks, tail) = values.as_chunks::<8>();
                if least {
                    // De Morgan check: skip a chunk only when all 8 values are strictly `> bound`.
                    // NaN yields `false` for `>`, so NaN rows stay competitive under NullOrder::Least.
                    #[allow(clippy::neg_cmp_op_on_partial_ord)]
                    {
                        for (ci, c) in chunks.iter().enumerate() {
                            if !((c[0] > bound)
                                & (c[1] > bound)
                                & (c[2] > bound)
                                & (c[3] > bound)
                                & (c[4] > bound)
                                & (c[5] > bound)
                                & (c[6] > bound)
                                & (c[7] > bound))
                            {
                                let base = ci * 8;
                                for (j, &v) in c.iter().enumerate() {
                                    if !(v > bound) {
                                        out.push((base + j) as u32);
                                    }
                                }
                            }
                        }
                        let base = chunks.len() * 8;
                        for (j, &v) in tail.iter().enumerate() {
                            if !(v > bound) {
                                out.push((base + j) as u32);
                            }
                        }
                    }
                } else {
                    for (ci, c) in chunks.iter().enumerate() {
                        if (c[0] <= bound)
                            | (c[1] <= bound)
                            | (c[2] <= bound)
                            | (c[3] <= bound)
                            | (c[4] <= bound)
                            | (c[5] <= bound)
                            | (c[6] <= bound)
                            | (c[7] <= bound)
                        {
                            let base = ci * 8;
                            for (j, &v) in c.iter().enumerate() {
                                if v <= bound {
                                    out.push((base + j) as u32);
                                }
                            }
                        }
                    }
                    let base = chunks.len() * 8;
                    for (j, &v) in tail.iter().enumerate() {
                        if v <= bound {
                            out.push((base + j) as u32);
                        }
                    }
                }
            }
            out
        }
        (KeySlice::String { ends, bytes, start }, BlockKey::String(bound))
            if key.collation == coordinator_types::Collation::Binary =>
        {
            let mut out = Vec::new();
            let bound = bound.as_ref();
            let desc = key.desc;
            match *ends {
                OffsetsView::U32(e) => {
                    let mut prev = if *start == 0 {
                        0usize
                    } else {
                        e[*start - 1] as usize
                    };
                    for (row, &end) in e[*start..*start + rows].iter().enumerate() {
                        let end = end as usize;
                        let s = &bytes[prev..end];
                        prev = end;
                        if if desc { s >= bound } else { s <= bound } {
                            out.push(row as u32);
                        }
                    }
                }
                OffsetsView::U64(e) => {
                    let mut prev = if *start == 0 {
                        0usize
                    } else {
                        e[*start - 1] as usize
                    };
                    for (row, &end) in e[*start..*start + rows].iter().enumerate() {
                        let end = end as usize;
                        let s = &bytes[prev..end];
                        prev = end;
                        if if desc { s >= bound } else { s <= bound } {
                            out.push(row as u32);
                        }
                    }
                }
            }
            out
        }
        _ => return None,
    })
}

/**
 * Compare a row of dense native key columns with retained key values under the sort
 * modifiers. Returns `None` when a retained value does not match the column's native
 * type; the caller then falls back to the generic comparison.
 */
pub(crate) fn compare_dense_row(
    slices: &[KeySlice],
    row: usize,
    retained: &[Value],
    keys: &[SortKey],
) -> Option<Ordering> {
    for (position, key) in keys.iter().enumerate() {
        let nulls = key.order().null_order();
        let null_order = || match nulls {
            NullOrder::Greatest => Ordering::Greater,
            NullOrder::Least => Ordering::Less,
        };
        let mut ordering = match (&slices[position], &retained[position]) {
            (KeySlice::U8(values), Value::UInt64(other)) => u64::from(values[row]).cmp(other),
            (KeySlice::U16(values), Value::UInt64(other)) => u64::from(values[row]).cmp(other),
            (KeySlice::U32(values), Value::UInt64(other)) => u64::from(values[row]).cmp(other),
            (KeySlice::I8(values), Value::Int64(other)) => i64::from(values[row]).cmp(other),
            (KeySlice::I16(values), Value::Int64(other)) => i64::from(values[row]).cmp(other),
            (KeySlice::I32(values), Value::Int64(other)) => i64::from(values[row]).cmp(other),
            (KeySlice::U64(values), Value::UInt64(other)) => values[row].cmp(other),
            (KeySlice::I64(values), Value::Int64(other)) => values[row].cmp(other),
            (KeySlice::F64(values), Value::Float64(other)) => {
                let left = values[row];
                match (left.is_nan(), other.is_nan()) {
                    (true, true) => Ordering::Equal,
                    (true, false) => null_order(),
                    (false, true) => null_order().reverse(),
                    (false, false) => left.partial_cmp(other).unwrap_or(Ordering::Equal),
                }
            }
            (KeySlice::String { ends, bytes, start }, Value::String(other)) => {
                compare_bytes(string_row(*ends, bytes, start + row), other, key.collation)
            }
            _ => return None,
        };
        if key.desc {
            ordering = ordering.reverse();
        }
        if ordering != Ordering::Equal {
            return Some(ordering);
        }
    }
    Some(Ordering::Equal)
}

/**
 * Compare two rows by their precomputed key values under the sort modifiers. The
 * first key that is not `Equal` decides; all-equal is `Equal`.
 *
 * A key-value vector shorter than `keys` (which a correct caller never produces —
 * each caller sizes its vector to `keys.len()`) stops at the missing index with
 * `Equal` rather than panicking.
 */
pub(crate) fn compare_sort_keys(a: &[Value], b: &[Value], keys: &[SortKey]) -> Ordering {
    for (i, key) in keys.iter().enumerate() {
        let (av, bv) = match (a.get(i), b.get(i)) {
            (Some(av), Some(bv)) => (av, bv),
            _ => return Ordering::Equal,
        };
        let ord = key.order().compare(&key.ty, av, bv);
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

/** Compare a row still resident in key columns with retained key values. */
pub(crate) fn compare_column_keys(
    columns: &[Column],
    row: usize,
    retained: &[Value],
    keys: &[SortKey],
) -> Result<Ordering> {
    for (position, key) in keys.iter().enumerate() {
        let ordering = compare_column_value(&columns[position], row, &retained[position], key)?;
        if ordering != Ordering::Equal {
            return Ok(ordering);
        }
    }
    Ok(Ordering::Equal)
}

/** Compare a row still resident in key columns with retained canonical block keys. */
pub(crate) fn compare_column_block_keys(
    columns: &[Column],
    row: usize,
    retained: &[BlockKey],
    keys: &[SortKey],
) -> Result<Ordering> {
    let null_order = |nulls| match nulls {
        NullOrder::Greatest => Ordering::Greater,
        NullOrder::Least => Ordering::Less,
    };
    for (position, key) in keys.iter().enumerate() {
        let column = &columns[position];
        let other = &retained[position];
        let nulls = key.order().null_order();
        let mut ordering = if column.is_null(row) {
            match other {
                BlockKey::Null => Ordering::Equal,
                _ => null_order(nulls),
            }
        } else {
            match other {
                BlockKey::Null => null_order(nulls).reverse(),
                BlockKey::Unsigned(value) => column.as_u64(row).unwrap_or_default().cmp(value),
                BlockKey::Signed(value) => column.as_i64(row).unwrap_or_default().cmp(value),
                BlockKey::Float(bits) => {
                    let left = column.as_f64(row).unwrap_or_default();
                    let right = f64::from_bits(*bits);
                    match (left.is_nan(), right.is_nan()) {
                        (true, true) => Ordering::Equal,
                        (true, false) => null_order(nulls),
                        (false, true) => null_order(nulls).reverse(),
                        (false, false) => left.partial_cmp(&right).unwrap_or(Ordering::Equal),
                    }
                }
                BlockKey::String(bytes) => compare_bytes(
                    column.as_bytes(row).unwrap_or_default(),
                    bytes,
                    key.collation,
                ),
                BlockKey::SortKey(sort_key) => compare_with_sort_key(
                    column.as_bytes(row).unwrap_or_default(),
                    sort_key,
                    key.collation,
                ),
                BlockKey::Value(value) => {
                    // Retained `BlockKey::Value` holds canonical `cell_key` values whose
                    // nested strings are pre-computed locale sort keys. Canonicalize the
                    // incoming raw value under `key.collation` and compare bytewise.
                    let left = column.value(row)?;
                    if key.collation.is_binary() {
                        compare_values(&key.ty, &left, value, nulls, Collation::Binary)
                    } else {
                        let left_key = cell_key(&left, key.collation);
                        compare_values(&key.ty, &left_key, value, nulls, Collation::Binary)
                    }
                }
            }
        };
        if key.desc {
            ordering = ordering.reverse();
        }
        if ordering != Ordering::Equal {
            return Ok(ordering);
        }
    }
    Ok(Ordering::Equal)
}

/** Compare a dense native row with retained canonical block keys, or `None` on type mismatch. */
pub(crate) fn compare_dense_block_keys(
    slices: &[KeySlice],
    row: usize,
    retained: &[BlockKey],
    keys: &[SortKey],
) -> Option<Ordering> {
    let null_order = |nulls| match nulls {
        NullOrder::Greatest => Ordering::Greater,
        NullOrder::Least => Ordering::Less,
    };
    for (position, key) in keys.iter().enumerate() {
        let nulls = key.order().null_order();
        let mut ordering = match (&slices[position], &retained[position]) {
            (KeySlice::U8(values), BlockKey::Unsigned(other)) => u64::from(values[row]).cmp(other),
            (KeySlice::U16(values), BlockKey::Unsigned(other)) => u64::from(values[row]).cmp(other),
            (KeySlice::U32(values), BlockKey::Unsigned(other)) => u64::from(values[row]).cmp(other),
            (KeySlice::I8(values), BlockKey::Signed(other)) => i64::from(values[row]).cmp(other),
            (KeySlice::I16(values), BlockKey::Signed(other)) => i64::from(values[row]).cmp(other),
            (KeySlice::I32(values), BlockKey::Signed(other)) => i64::from(values[row]).cmp(other),
            (KeySlice::U64(values), BlockKey::Unsigned(other)) => values[row].cmp(other),
            (KeySlice::I64(values), BlockKey::Signed(other)) => values[row].cmp(other),
            (KeySlice::F64(values), BlockKey::Float(bits)) => {
                let left = values[row];
                let right = f64::from_bits(*bits);
                match (left.is_nan(), right.is_nan()) {
                    (true, true) => Ordering::Equal,
                    (true, false) => null_order(nulls),
                    (false, true) => null_order(nulls).reverse(),
                    (false, false) => left.partial_cmp(&right).unwrap_or(Ordering::Equal),
                }
            }
            (KeySlice::String { ends, bytes, start }, BlockKey::String(other)) => {
                compare_bytes(string_row(*ends, bytes, start + row), other, key.collation)
            }
            (KeySlice::String { ends, bytes, start }, BlockKey::SortKey(other)) => {
                compare_with_sort_key(string_row(*ends, bytes, start + row), other, key.collation)
            }
            _ => return None,
        };
        if key.desc {
            ordering = ordering.reverse();
        }
        if ordering != Ordering::Equal {
            return Some(ordering);
        }
    }
    Some(Ordering::Equal)
}

pub(crate) fn compare_column_value(
    column: &Column,
    row: usize,
    retained: &Value,
    key: &SortKey,
) -> Result<Ordering> {
    let nulls = key.order().null_order();
    let null_order = || match nulls {
        NullOrder::Greatest => Ordering::Greater,
        NullOrder::Least => Ordering::Less,
    };
    let mut ordering = if column.is_null(row) {
        if retained.is_null() {
            Ordering::Equal
        } else {
            null_order()
        }
    } else if retained.is_null() {
        null_order().reverse()
    } else {
        match retained {
            Value::UInt64(value) => {
                if let Some(left) = column.as_u64(row) {
                    left.cmp(value)
                } else {
                    compare_values(&key.ty, &column.value(row)?, retained, nulls, key.collation)
                }
            }
            Value::Int64(value) => {
                if let Some(left) = column.as_i64(row) {
                    left.cmp(value)
                } else {
                    compare_values(&key.ty, &column.value(row)?, retained, nulls, key.collation)
                }
            }
            Value::Float64(value) => {
                if let Some(left) = column.as_f64(row) {
                    match (left.is_nan(), value.is_nan()) {
                        (true, true) => Ordering::Equal,
                        (true, false) => null_order(),
                        (false, true) => null_order().reverse(),
                        (false, false) => left.partial_cmp(value).unwrap_or(Ordering::Equal),
                    }
                } else {
                    compare_values(&key.ty, &column.value(row)?, retained, nulls, key.collation)
                }
            }
            Value::String(value) => {
                if let Some(left) = column.as_bytes(row) {
                    compare_bytes(left, value, key.collation)
                } else {
                    compare_values(&key.ty, &column.value(row)?, retained, nulls, key.collation)
                }
            }
            _ => compare_values(&key.ty, &column.value(row)?, retained, nulls, key.collation),
        }
    };
    if key.desc {
        ordering = ordering.reverse();
    }
    Ok(ordering)
}

#[cfg(test)]
mod tests {
    use super::{compare_dense_block_keys, compare_sort_keys, dense_key_slices};
    use std::cmp::Ordering;

    use coordinator_expr::{EvalExpr, SortKey};
    use coordinator_types::{Collation, DataType, Value};

    /**
     * A `SortKey` over `ty` with a dummy expr (the comparator reads precomputed values,
     * not the expr) and the given modifiers.
     */
    fn key(ty: &str, desc: bool, nulls_first: Option<bool>, collation: Collation) -> SortKey {
        let ty = DataType::from_name(ty).unwrap();
        SortKey {
            expr: EvalExpr::Column(0),
            ty,
            desc,
            nulls_first,
            collation,
        }
    }

    fn asc() -> SortKey {
        key("Nullable(Int64)", false, None, Collation::Binary)
    }

    fn desc() -> SortKey {
        key("Nullable(Int64)", true, None, Collation::Binary)
    }

    fn cmp1(a: Value, b: Value, k: SortKey) -> Ordering {
        compare_sort_keys(&[a], &[b], std::slice::from_ref(&k))
    }

    fn i(n: i64) -> Value {
        Value::Int64(n)
    }

    #[test]
    fn nulls_sort_last_for_asc_and_desc_by_default() {
        assert_eq!(cmp1(Value::Null, i(1), asc()), Ordering::Greater);
        assert_eq!(cmp1(Value::Null, i(1), desc()), Ordering::Greater);
    }

    #[test]
    fn explicit_nulls_first_puts_them_first() {
        let k = key("Nullable(Int64)", true, Some(true), Collation::Binary);
        assert_eq!(cmp1(Value::Null, i(1), k), Ordering::Less);
        let k = key("Nullable(Int64)", false, Some(true), Collation::Binary);
        assert_eq!(cmp1(Value::Null, i(1), k), Ordering::Less);
    }

    #[test]
    fn both_null_is_equal() {
        assert_eq!(cmp1(Value::Null, Value::Null, asc()), Ordering::Equal);
        assert_eq!(cmp1(Value::Null, Value::Null, desc()), Ordering::Equal);
    }

    #[test]
    fn non_nulls_compare_by_value_and_desc_reverses() {
        assert_eq!(cmp1(i(1), i(2), asc()), Ordering::Less);
        assert_eq!(cmp1(i(1), i(2), desc()), Ordering::Greater);
        assert_eq!(cmp1(i(-3), i(2), asc()), Ordering::Less);
        assert_eq!(cmp1(i(2), i(2), asc()), Ordering::Equal);
    }

    #[test]
    fn nan_sorts_after_numbers_and_before_null() {
        let k = || key("Nullable(Float64)", false, None, Collation::Binary);
        assert_eq!(
            cmp1(Value::Float64(f64::NAN), Value::Float64(1e300), k()),
            Ordering::Greater
        );
        assert_eq!(
            cmp1(Value::Float64(f64::NAN), Value::Null, k()),
            Ordering::Less
        );
    }

    #[test]
    fn an_unsigned_key_orders_by_its_type() {
        let k = key("UInt64", false, None, Collation::Binary);
        assert_eq!(
            cmp1(Value::UInt64(u64::MAX), Value::UInt64(1), k),
            Ordering::Greater
        );
    }

    #[test]
    fn text_equality_compares_bytes() {
        let binary = key("String", false, None, Collation::Binary);
        assert_ne!(
            cmp1(Value::string("abc"), Value::string("ABC"), binary),
            Ordering::Equal
        );
    }

    #[test]
    fn first_unequal_key_decides_then_ties_fall_through() {
        let keys = [asc(), asc()];
        assert_eq!(
            compare_sort_keys(&[i(1), i(2)], &[i(1), i(3)], &keys),
            Ordering::Less
        );
        assert_eq!(
            compare_sort_keys(&[i(5), i(2)], &[i(1), i(9)], &keys),
            Ordering::Greater
        );
    }

    #[test]
    fn mixed_direction_keys() {
        let keys = [asc(), desc()];
        assert_eq!(
            compare_sort_keys(&[i(1), i(2)], &[i(1), i(3)], &keys),
            Ordering::Greater
        );
    }

    #[test]
    fn short_key_vector_stops_without_panicking() {
        let keys = [asc(), asc()];
        assert_eq!(compare_sort_keys(&[i(1)], &[i(1)], &keys), Ordering::Equal);
    }

    #[test]
    fn dense_string_keys_compare_direct_bytes() {
        let mut column = coordinator_columns::ColumnBuffer::new(&DataType::String);
        for value in ["event_02", "event_01", "event_02"] {
            column.push(Value::string(value)).unwrap();
        }
        let columns = [coordinator_columns::Column::new(std::sync::Arc::new(
            column,
        ))];
        let slices = dense_key_slices(&columns).unwrap();
        let retained = [crate::keys::BlockKey::String(b"event_02".as_slice().into())];
        let keys = [key("String", false, None, Collation::Binary)];
        assert_eq!(
            compare_dense_block_keys(&slices, 0, &retained, &keys),
            Some(Ordering::Equal)
        );
        assert_eq!(
            compare_dense_block_keys(&slices, 1, &retained, &keys),
            Some(Ordering::Less)
        );
    }

    #[test]
    fn compare_column_block_keys_handles_collated_compound_keys() {
        use std::sync::Arc;

        use super::compare_column_block_keys;
        use crate::keys::column_key;
        use coordinator_columns::{Column, ColumnBuffer};
        use coordinator_types::{TextCollator, intern_collator};

        struct InvertBytesCollator;
        impl TextCollator for InvertBytesCollator {
            fn name(&self) -> &str {
                "test_invert_bytes_sortkey"
            }
            fn write_sort_key(&self, bytes: &[u8], out: &mut Vec<u8>) {
                out.extend(bytes.iter().map(|b| !b));
            }
        }

        let collation = intern_collator("test_invert_bytes_sortkey", |_| {
            Ok(Arc::new(InvertBytesCollator))
        })
        .unwrap();

        let array_ty = DataType::from_name("Array(String)").unwrap();
        let mut buf = ColumnBuffer::new(&array_ty);
        buf.push(Value::Array(Box::new([Value::string("alpha")])))
            .unwrap();
        buf.push(Value::Array(Box::new([Value::string("beta")])))
            .unwrap();
        let columns = [Column::new(Arc::new(buf))];
        let retained = [column_key(&columns[0], 0, collation)];
        let keys = [key("Array(String)", false, None, collation)];

        assert_eq!(
            compare_column_block_keys(&columns, 0, &retained, &keys).unwrap(),
            Ordering::Equal
        );
        // Under inverted byte order, "beta" sorts before "alpha".
        assert_eq!(
            compare_column_block_keys(&columns, 1, &retained, &keys).unwrap(),
            Ordering::Less
        );

        let desc_keys = [key("Array(String)", true, None, collation)];
        assert_eq!(
            compare_column_block_keys(&columns, 1, &retained, &desc_keys).unwrap(),
            Ordering::Greater
        );
    }
}
