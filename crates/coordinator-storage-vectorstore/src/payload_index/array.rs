/*!
 * `Array(String)` / `Array(Int)` element membership (`array_contains*`) and array-length
 * (`length`, `is_empty`, `is_not_empty`) predicate evaluation.
 */

use coordinator_expr::EvalExpr;
use coordinator_types::{ComparisonOp, DataType, Result, Value};
use roaring::RoaringBitmap;

use super::helpers::{
    all_docs, extract_column, extract_literal, is_integer_like, union_bitmaps,
    union_index_range_smart, value_to_i128,
};
use super::{ColumnPayloadIndex, SegmentFilterSource};

pub(super) fn extract_literal_array(expr: &EvalExpr) -> Option<Vec<&Value>> {
    match expr {
        EvalExpr::Literal(Value::Array(items)) => Some(items.iter().collect()),
        EvalExpr::Cast { operand, .. } => extract_literal_array(operand),
        EvalExpr::Func { kernel, args, .. }
            if kernel
                .signature()
                .is_some_and(|(name, _, _)| name == "array") =>
        {
            args.iter()
                .map(|a| match a {
                    EvalExpr::Cast { operand, .. } => extract_literal(operand),
                    other => extract_literal(other),
                })
                .collect()
        }
        _ => None,
    }
}

pub(super) fn lookup_inverted_value(
    pidx: &ColumnPayloadIndex,
    needle: &Value,
) -> Option<RoaringBitmap> {
    let pidx = match pidx {
        ColumnPayloadIndex::InvertedArray { elements, .. } => elements.as_ref(),
        other => other,
    };
    match pidx {
        ColumnPayloadIndex::InvertedBytes {
            keys,
            offsets,
            blobs,
            ..
        } => {
            let Value::String(b) = needle else {
                return None;
            };
            match keys.binary_search_by(|k| k.as_slice().cmp(b.as_ref())) {
                Ok(idx) => Some(ColumnPayloadIndex::decode_blob(offsets, blobs, idx)),
                Err(_) => Some(RoaringBitmap::new()),
            }
        }
        ColumnPayloadIndex::InvertedInt {
            keys,
            offsets,
            blobs,
            ..
        } => {
            let k = value_to_i128(needle)?;
            match keys.binary_search(&k) {
                Ok(idx) => Some(ColumnPayloadIndex::decode_blob(offsets, blobs, idx)),
                Err(_) => Some(RoaringBitmap::new()),
            }
        }
        _ => None,
    }
}

pub(super) fn eval_array_membership(
    row_count: u32,
    pidx: &ColumnPayloadIndex,
    func_name: &str,
    rhs: &EvalExpr,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    match func_name {
        "array_contains" => {
            let Some(v) = extract_literal(rhs) else {
                return Ok(None);
            };
            if matches!(v, Value::Null) {
                return Ok(Some(RoaringBitmap::new()));
            }
            Ok(lookup_inverted_value(pidx, v))
        }
        "array_contains_any" => {
            let Some(vals) = extract_literal_array(rhs) else {
                return Ok(None);
            };
            if vals.is_empty() {
                return Ok(Some(RoaringBitmap::new()));
            }
            let mut parts = Vec::with_capacity(vals.len());
            for v in vals {
                if matches!(v, Value::Null) {
                    continue;
                }
                let Some(bm) = lookup_inverted_value(pidx, v) else {
                    return Ok(None);
                };
                if !bm.is_empty() {
                    parts.push(bm);
                }
            }
            Ok(Some(union_bitmaps(parts)))
        }
        "array_contains_all" => {
            let Some(vals) = extract_literal_array(rhs) else {
                return Ok(None);
            };
            if vals.is_empty() {
                return Ok(Some(match restrict {
                    Some(r) => r.clone(),
                    None => all_docs(row_count),
                }));
            }
            let mut acc: Option<RoaringBitmap> = restrict.cloned();
            for v in vals {
                if matches!(v, Value::Null) {
                    return Ok(Some(RoaringBitmap::new()));
                }
                let Some(bm) = lookup_inverted_value(pidx, v) else {
                    return Ok(None);
                };
                acc = Some(match acc {
                    Some(prev) => prev & bm,
                    None => bm,
                });
                if acc.as_ref().is_some_and(RoaringBitmap::is_empty) {
                    return Ok(Some(RoaringBitmap::new()));
                }
            }
            Ok(Some(acc.unwrap_or_default()))
        }
        _ => Ok(None),
    }
}

pub(super) fn is_indexable_array(ty: &DataType) -> bool {
    if ty.is_nullable() {
        return false;
    }
    let DataType::Array(elem_ty) = ty.remove_low_cardinality() else {
        return false;
    };
    if elem_ty.is_nullable() {
        return false;
    }
    let elem_inner = elem_ty.remove_low_cardinality();
    is_integer_like(elem_inner) || matches!(elem_inner, DataType::String)
}

pub(super) fn extract_array_length_call(expr: &EvalExpr) -> Option<usize> {
    let EvalExpr::Func { kernel, args, .. } = expr else {
        return None;
    };
    if args.len() != 1
        || !kernel
            .signature()
            .is_some_and(|(name, _, _)| name == "length")
    {
        return None;
    }
    extract_column(&args[0])
}

pub(super) fn eval_array_len_compare(
    source: &dyn SegmentFilterSource,
    col: usize,
    op: ComparisonOp,
    rhs: &Value,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    let Some(target) = value_to_i128(rhs) else {
        return Ok(None);
    };
    let Some((seg_col, meta)) = source.column_meta(col) else {
        return Ok(None);
    };
    if !is_indexable_array(&meta.data_type) {
        return Ok(None);
    }
    let Some(ColumnPayloadIndex::InvertedArray {
        len_keys,
        len_offsets,
        len_blobs,
        nulls,
        ..
    }) = source.payload_index(seg_col)?
    else {
        return Ok(None);
    };
    let rows = source.row_count();
    let max_k = i128::from(u32::MAX);
    match op {
        ComparisonOp::Equals => {
            if target < 0 || target > max_k {
                return Ok(Some(RoaringBitmap::new()));
            }
            match len_keys.binary_search(&(target as u32)) {
                Ok(idx) => Ok(Some(ColumnPayloadIndex::decode_blob(
                    len_offsets,
                    len_blobs,
                    idx,
                ))),
                Err(_) => Ok(Some(RoaringBitmap::new())),
            }
        }
        ComparisonOp::NotEquals => {
            let mut out = match restrict {
                Some(r) => r.clone(),
                None => all_docs(rows),
            };
            if target >= 0
                && target <= max_k
                && let Ok(idx) = len_keys.binary_search(&(target as u32))
            {
                out -= ColumnPayloadIndex::decode_blob(len_offsets, len_blobs, idx);
            }
            Ok(Some(out))
        }
        ComparisonOp::Less => {
            if target <= 0 {
                return Ok(Some(RoaringBitmap::new()));
            }
            let t = target.min(max_k) as u32;
            let end = len_keys.partition_point(|&k| k < t);
            Ok(Some(union_index_range_smart(
                rows,
                nulls,
                len_offsets,
                len_blobs,
                len_keys.len(),
                0,
                end,
            )))
        }
        ComparisonOp::LessOrEquals => {
            if target < 0 {
                return Ok(Some(RoaringBitmap::new()));
            }
            let t = target.min(max_k) as u32;
            let end = len_keys.partition_point(|&k| k <= t);
            Ok(Some(union_index_range_smart(
                rows,
                nulls,
                len_offsets,
                len_blobs,
                len_keys.len(),
                0,
                end,
            )))
        }
        ComparisonOp::Greater => {
            if target >= max_k {
                return Ok(Some(RoaringBitmap::new()));
            }
            let start = if target < 0 {
                0
            } else {
                len_keys.partition_point(|&k| k <= target as u32)
            };
            Ok(Some(union_index_range_smart(
                rows,
                nulls,
                len_offsets,
                len_blobs,
                len_keys.len(),
                start,
                len_keys.len(),
            )))
        }
        ComparisonOp::GreaterOrEquals => {
            if target > max_k {
                return Ok(Some(RoaringBitmap::new()));
            }
            let start = if target <= 0 {
                0
            } else {
                len_keys.partition_point(|&k| k < target as u32)
            };
            Ok(Some(union_index_range_smart(
                rows,
                nulls,
                len_offsets,
                len_blobs,
                len_keys.len(),
                start,
                len_keys.len(),
            )))
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn eval_array_len_range(
    source: &dyn SegmentFilterSource,
    col: usize,
    lo_val: &Value,
    lo_inc: bool,
    hi_val: &Value,
    hi_inc: bool,
    negated: bool,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    let (Some(lo_i), Some(hi_i)) = (value_to_i128(lo_val), value_to_i128(hi_val)) else {
        return Ok(None);
    };
    let Some((seg_col, meta)) = source.column_meta(col) else {
        return Ok(None);
    };
    if !is_indexable_array(&meta.data_type) {
        return Ok(None);
    }
    let Some(ColumnPayloadIndex::InvertedArray {
        len_keys,
        len_offsets,
        len_blobs,
        nulls,
        ..
    }) = source.payload_index(seg_col)?
    else {
        return Ok(None);
    };
    let rows = source.row_count();
    let max_k = i128::from(u32::MAX);
    let mut matched = if lo_i > hi_i || hi_i < 0 || lo_i > max_k {
        RoaringBitmap::new()
    } else {
        let start = if lo_i < 0 {
            0
        } else if lo_inc {
            len_keys.partition_point(|&k| k < lo_i as u32)
        } else {
            len_keys.partition_point(|&k| k <= lo_i as u32)
        };
        let end = if hi_i > max_k {
            len_keys.len()
        } else if hi_inc {
            len_keys.partition_point(|&k| k <= hi_i as u32)
        } else {
            len_keys.partition_point(|&k| k < hi_i as u32)
        };
        union_index_range_smart(
            rows,
            nulls,
            len_offsets,
            len_blobs,
            len_keys.len(),
            start,
            end,
        )
    };
    if negated {
        let mut base = match restrict {
            Some(r) => r.clone(),
            None => all_docs(rows),
        };
        base -= matched;
        matched = base;
    }
    Ok(Some(matched))
}

pub(super) fn eval_array_len_in_list(
    source: &dyn SegmentFilterSource,
    col: usize,
    values: &[Value],
    negated: bool,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    let Some((seg_col, meta)) = source.column_meta(col) else {
        return Ok(None);
    };
    if !is_indexable_array(&meta.data_type) {
        return Ok(None);
    }
    let Some(ColumnPayloadIndex::InvertedArray {
        len_keys,
        len_offsets,
        len_blobs,
        ..
    }) = source.payload_index(seg_col)?
    else {
        return Ok(None);
    };
    let mut parts = Vec::with_capacity(values.len());
    for v in values {
        if let Some(n) = value_to_i128(v)
            && let Ok(u) = u32::try_from(n)
            && let Ok(idx) = len_keys.binary_search(&u)
        {
            parts.push(ColumnPayloadIndex::decode_blob(len_offsets, len_blobs, idx));
        }
    }
    let mut matched = union_bitmaps(parts);
    if negated {
        let mut base = match restrict {
            Some(r) => r.clone(),
            None => all_docs(source.row_count()),
        };
        base -= matched;
        matched = base;
    }
    Ok(Some(matched))
}
