/*!
 * Typed block evaluation for scalar and tuple `IN (...)` list membership.
 */

use super::comparison::push_truth;
use super::numeric::{UIntInput, map_uint, uint_at, uint_input};
use super::*;

/**
 * Probe a constant binary tuple `IN (...)` list directly on typed column views without
 * allocating a `Value::Tuple` or cloning strings per row.
 *
 * Returns `Ok(None)` for nullable tuple elements, non-binary collations, or unsupported
 * element types so the caller falls back to the general row evaluator.
 */
pub(super) fn typed_tuple_in_list(
    subjects: &[EvalExpr],
    set: &InSet,
    negated: bool,
    ty: &DataType,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    if set.collation != Collation::Binary
        || !matches!(ty, DataType::Bool | DataType::UInt8)
        || subjects.is_empty()
    {
        return Ok(None);
    }
    let DataType::Tuple(tuple_ty) = &set.ty else {
        return Ok(None);
    };
    if tuple_ty.elements.len() != subjects.len()
        || tuple_ty.elements.iter().any(DataType::holds_null)
    {
        return Ok(None);
    }
    if !set.values.iter().all(|value| {
        matches!(
            value,
            Value::Tuple(elements)
                if elements.len() == subjects.len()
                    && elements.iter().all(|element| !element.is_null())
        )
    }) {
        return Ok(None);
    }
    let rows = block.rows();
    if set.values.is_empty() {
        return Ok(Some(Column::constant(
            ty.clone(),
            Value::UInt64(u64::from(negated)),
            rows,
        )));
    }
    let mut columns = Vec::with_capacity(subjects.len());
    for (subject, element_ty) in subjects.iter().zip(&tuple_ty.elements) {
        let column = eval_block(subject, element_ty, block, ctx)?;
        if column.data_type().holds_null() {
            return Ok(None);
        }
        columns.push(column);
    }
    if let [first, second] = columns.as_slice()
        && set.values.len() <= 32
    {
        let is_uint = |col: &Column| {
            matches!(
                col.data_type().remove_low_cardinality(),
                DataType::Bool
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Date
                    | DataType::DateTime(_)
            )
        };
        let is_bytes = |col: &Column| col.data_type().remove_low_cardinality() == &DataType::String;
        // Check the fixed-width unsigned integer element first so non-matching rows never
        // touch variable-length string bytes.
        let uint_and_bytes = if is_uint(first) && is_bytes(second) {
            Some((0usize, 1usize))
        } else if is_bytes(first) && is_uint(second) {
            Some((1usize, 0usize))
        } else {
            None
        };
        if let Some((uint_pos, bytes_pos)) = uint_and_bytes
            && let Some(input) = uint_input(&columns[uint_pos])
        {
            let mut pairs = Vec::with_capacity(set.values.len());
            for value in set.values.iter() {
                let Value::Tuple(elements) = value else {
                    return Ok(None);
                };
                let (Some(key), Some(bytes)) =
                    (elements[uint_pos].as_u64(), elements[bytes_pos].as_bytes())
                else {
                    return Ok(None);
                };
                pairs.push((key, bytes));
            }
            let mut mask = vec![u8::from(negated); rows];
            match_uint_bytes(&input, &pairs, &columns[bytes_pos], negated, &mut mask);
            return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u8(
                ty, mask,
            )?))));
        }
        if is_uint(first)
            && is_uint(second)
            && let (Some(left), Some(right)) = (uint_input(first), uint_input(second))
        {
            let mut pairs = Vec::with_capacity(set.values.len());
            for value in set.values.iter() {
                let Value::Tuple(elements) = value else {
                    return Ok(None);
                };
                let (Some(a), Some(b)) = (elements[0].as_u64(), elements[1].as_u64()) else {
                    return Ok(None);
                };
                pairs.push((a, b));
            }
            let mut mask = vec![u8::from(negated); rows];
            let hit = u8::from(!negated);
            for (row, slot) in mask.iter_mut().enumerate() {
                let a = uint_at(&left, row);
                if pairs.iter().any(|&(k0, _)| k0 == a) {
                    let b = uint_at(&right, row);
                    if pairs.iter().any(|&(k0, k1)| k0 == a && k1 == b) {
                        *slot = hit;
                    }
                }
            }
            return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u8(
                ty, mask,
            )?))));
        }
    }
    Ok(None)
}

fn match_uint_bytes(
    input: &UIntInput<'_>,
    pairs: &[(u64, &[u8])],
    bytes_col: &Column,
    negated: bool,
    mask: &mut [u8],
) {
    let read_bytes = bytes_col.string_reader();
    let hit = u8::from(!negated);
    match input {
        UIntInput::Buffer(values, selection) => {
            if let Some(dense) = selection.contiguous(values) {
                for (row, (&key, slot)) in dense.iter().zip(mask.iter_mut()).enumerate() {
                    if pairs.iter().any(|&(k, _)| k == key)
                        && let Some(bytes) = read_bytes(row)
                        && pairs
                            .iter()
                            .any(|&(k, expected)| k == key && expected == bytes)
                    {
                        *slot = hit;
                    }
                }
            } else {
                for (row, slot) in mask.iter_mut().enumerate() {
                    let key = values[selection.source_row(row)];
                    if pairs.iter().any(|&(k, _)| k == key)
                        && let Some(bytes) = read_bytes(row)
                        && pairs
                            .iter()
                            .any(|&(k, expected)| k == key && expected == bytes)
                    {
                        *slot = hit;
                    }
                }
            }
        }
        UIntInput::View(view, selection) => {
            for (row, slot) in mask.iter_mut().enumerate() {
                let key = view
                    .as_u64(selection.source_row(row))
                    .expect("unsigned input has an unsigned view");
                if pairs.iter().any(|&(k, _)| k == key)
                    && let Some(bytes) = read_bytes(row)
                    && pairs
                        .iter()
                        .any(|&(k, expected)| k == key && expected == bytes)
                {
                    *slot = hit;
                }
            }
        }
        UIntInput::Constant(key) => {
            if pairs.iter().any(|&(k, _)| k == *key) {
                for (row, slot) in mask.iter_mut().enumerate() {
                    if let Some(bytes) = read_bytes(row)
                        && pairs
                            .iter()
                            .any(|&(k, expected)| k == *key && expected == bytes)
                    {
                        *slot = hit;
                    }
                }
            }
        }
    }
}

/** Probe a constant binary set without constructing a Value for each input row. */
pub(super) fn typed_in_list(
    column: &Column,
    set: &InSet,
    negated: bool,
    ty: &DataType,
) -> Result<Option<Column>> {
    let Column::Buffer { values, selection } = column else {
        return Ok(None);
    };
    if set.collation != Collation::Binary || values.data_type().base() != &set.ty {
        return Ok(None);
    }
    let view = values.view();
    let rows = selection.len(values.len());
    if matches!(ty, DataType::Bool | DataType::UInt8)
        && let [first, last] = set.values.as_ref()
        && let (Some(first), Some(last)) = (first.as_u64(), last.as_u64())
        && let Some(input) = uint_input(column)
    {
        let bytes = map_uint(input, rows, |value| {
            u8::from(((value == first) | (value == last)) != negated)
        });
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u8(
            ty, bytes,
        )?))));
    }
    if matches!(ty, DataType::Bool | DataType::UInt8)
        && matches!(
            set.ty,
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        )
        && (4..=rows / 4).contains(&set.values.len())
        && let (Some(low), Some(high)) = (
            set.values.first().and_then(Value::as_u64),
            set.values.last().and_then(Value::as_u64),
        )
        && high.checked_sub(low).is_some_and(|span| span < 65_536)
        && let Some(input) = uint_input(column)
    {
        // Build a bounded membership mask once per block. Wide or sparse domains
        // retain the sorted lookup, and nullable probes retain three-valued logic.
        let mut words = vec![0u64; ((high - low) as usize / 64) + 1];
        for value in set.values.iter() {
            let key = value.as_u64().expect("unsigned set key") - low;
            words[key as usize / 64] |= 1 << (key % 64);
        }
        let mask = map_uint(input, rows, |value| {
            let key = value.wrapping_sub(low);
            let found = key <= high - low && words[key as usize / 64] & (1 << (key % 64)) != 0;
            u8::from(found != negated)
        });
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u8(
            ty, mask,
        )?))));
    }
    let output = match &view.values {
        ColumnView::UInt8(_)
        | ColumnView::UInt16(_)
        | ColumnView::UInt32(_)
        | ColumnView::UInt64(_)
            if set.ty.is_unsigned_integer() =>
        {
            in_list_mask(&view, selection, rows, negated, ty, |row| {
                let value = view.as_u64(row).expect("unsigned column");
                set.values
                    .binary_search_by(|key| {
                        key.as_u64()
                            .map_or(Ordering::Greater, |key| key.cmp(&value))
                    })
                    .is_ok()
            })?
        }
        ColumnView::Int8(_)
        | ColumnView::Int16(_)
        | ColumnView::Int32(_)
        | ColumnView::Int64(_)
            if set.ty.is_integer() =>
        {
            in_list_mask(&view, selection, rows, negated, ty, |row| {
                let value = view.as_i64(row).expect("signed column");
                set.values
                    .binary_search_by(|key| {
                        key.as_i64()
                            .map_or(Ordering::Greater, |key| key.cmp(&value))
                    })
                    .is_ok()
            })?
        }
        ColumnView::Strings { .. } | ColumnView::Fixed { .. }
            if set.ty.is_string_or_fixed_string() =>
        {
            let contains = |value: &[u8]| {
                set.values
                    .binary_search_by(|key| {
                        key.as_bytes()
                            .map_or(Ordering::Greater, |key| key.cmp(value))
                    })
                    .is_ok()
            };
            if view.nulls.is_none()
                && matches!(ty, DataType::UInt8 | DataType::Bool)
                && let Some(mask) =
                    column.map_string_cycles(|_, value| Ok(u8::from(contains(value) != negated)))?
            {
                return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u8(
                    ty, mask,
                )?))));
            }
            in_list_mask(&view, selection, rows, negated, ty, |row| {
                contains(view.as_bytes(row).expect("string column"))
            })?
        }
        _ => return Ok(None),
    };
    Ok(Some(Column::new(Arc::new(output))))
}

pub(super) fn in_list_mask(
    view: &ColumnViewWithNulls<'_>,
    selection: &RowSelection,
    rows: usize,
    negated: bool,
    ty: &DataType,
    contains: impl Fn(usize) -> bool,
) -> Result<ColumnBuffer> {
    if view.nulls.is_none() && *ty == DataType::UInt8 {
        let bytes = (0..rows)
            .map(|row| u8::from(contains(selection.source_row(row)) != negated))
            .collect();
        return ColumnBuffer::from_u8(ty, bytes);
    }
    let mut output = ColumnBuffer::new(ty);
    output.reserve(rows);
    for row in 0..rows {
        let source = selection.source_row(row);
        let truth = (!view.is_null(source)).then(|| contains(source) != negated);
        push_truth(&mut output, truth)?;
    }
    Ok(output)
}
