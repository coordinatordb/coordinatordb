/*!
 * Block fast paths for element lookup on constructed maps.
 */

use super::numeric::dense_f64;
use super::*;

/** Gather directly from value columns when a map constructor uses constant UInt64
 * keys. Search in constructor order so the first occurrence of a duplicate key wins. */
pub(super) fn constructed_map_element(
    kernel: &dyn crate::ScalarKernel,
    args: &[EvalExpr],
    ty: &DataType,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let Some((name, signature, _)) = kernel.signature() else {
        return Ok(None);
    };
    let [
        DataType::Map(map),
        index_ty @ (DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64),
    ] = signature
    else {
        return Ok(None);
    };
    if !name.eq_ignore_ascii_case("array_element")
        || map.key != DataType::UInt64
        || map.value != *ty
    {
        return Ok(None);
    }
    let [
        EvalExpr::Func {
            kernel: constructor,
            args: pairs,
            ..
        },
        index,
    ] = args
    else {
        return Ok(None);
    };
    let Some((name, types, _)) = constructor.signature() else {
        return Ok(None);
    };
    if !name.eq_ignore_ascii_case("map")
        || pairs.len() != types.len()
        || !pairs.len().is_multiple_of(2)
    {
        return Ok(None);
    }
    let mut entries = Vec::with_capacity(pairs.len() / 2);
    for (pair, types) in pairs
        .as_chunks::<2>()
        .0
        .iter()
        .zip(types.as_chunks::<2>().0)
    {
        let [
            EvalExpr::Literal(Value::UInt64(key)),
            value @ (EvalExpr::Column(_) | EvalExpr::Literal(_)),
        ] = pair
        else {
            return Ok(None);
        };
        if types[0] != map.key || types[1] != map.value {
            return Ok(None);
        }
        entries.push((*key, eval_block(value, ty, block, ctx)?));
    }
    let index = eval_block(index, index_ty, block, ctx)?;
    if ty == &DataType::Float64
        && let [(a, xs), (b, ys)] = entries.as_slice()
        && let (Some(xs), Some(ys)) = (dense_f64(xs), dense_f64(ys))
        && let Some((keys, selection)) = index.buffer()
    {
        let range = match selection {
            RowSelection::All => Some(0..keys.len()),
            RowSelection::Range { start, end } => Some(*start as usize..*end as usize),
            _ => None,
        };
        if let Some(range) = range {
            macro_rules! select {
                ($keys:expr) => {
                    $keys[range]
                        .iter()
                        .zip(xs)
                        .zip(ys)
                        .map(|((&k, &x), &y)| {
                            if k as u64 == *a {
                                x
                            } else if k as u64 == *b {
                                y
                            } else {
                                0.0
                            }
                        })
                        .collect()
                };
            }
            let values = match keys.view().values {
                ColumnView::UInt8(k) => Some(select!(k)),
                ColumnView::UInt16(k) => Some(select!(k)),
                ColumnView::UInt32(k) => Some(select!(k)),
                ColumnView::UInt64(k) => Some(select!(k)),
                _ => None,
            };
            if let Some(values) = values {
                return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_f64(values)))));
            }
        }
    }
    let mut out = ColumnBuffer::new(ty);
    out.reserve(block.rows());
    for r in 0..block.rows() {
        let key = index.as_u64(r).expect("non-null UInt64 map index");
        if let Some((_, values)) = entries.iter().find(|(k, _)| *k == key) {
            out.push_column_row(values, r)?;
        } else {
            out.push_default();
        }
    }
    Ok(Some(Column::new(Arc::new(out))))
}
