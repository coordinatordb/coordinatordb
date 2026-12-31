/*!
 * Scalar column predicate evaluation: comparisons, range queries, bucketed float ranges,
 * modulo/bitand arithmetic comparisons, and sorted-hash string equality lookups.
 */

use coordinator_types::{ArithmeticOp, ComparisonOp, DataType, Result, Value};
use roaring::RoaringBitmap;

use crate::codec::OpenColumnFile;

use super::fixed_scan::{
    binary_search_sorted_float, binary_search_sorted_int, filter_restricted_float_compare,
    filter_restricted_float_range, filter_restricted_int_compare, filter_restricted_int_range,
    lower_bound_float, lower_bound_int, scan_fixed_float_compare, scan_fixed_float_range,
    scan_fixed_int_arith_compare, scan_fixed_int_compare, scan_fixed_int_range,
};
use super::helpers::{
    all_docs, cmp_i128, is_float_like, is_integer_like, is_plain_integer_type, is_signed_int,
    sorted_docs_range_smart, union_bitmaps, union_index_range_smart, value_to_bytes, value_to_f64,
    value_to_i128,
};
use super::{ColumnPayloadIndex, RESTRICTED_SCAN_LIMIT, SegmentFilterSource, hash_bytes64};

pub(super) fn eval_col_compare(
    source: &dyn SegmentFilterSource,
    col: usize,
    op: ComparisonOp,
    rhs: &Value,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    let Some((seg_col, meta)) = source.column_meta(col) else {
        return Ok(None);
    };
    let inner = meta.data_type.remove_nullable().remove_low_cardinality();
    if matches!(
        inner,
        DataType::Array(_) | DataType::Map(_) | DataType::Json(_)
    ) {
        return Ok(None);
    }

    // Fast restricted scan for small candidate sets on non-nullable fixed numeric columns
    // without touching/loading the payload index at all!
    if let Some(r) = restrict
        && r.len() <= RESTRICTED_SCAN_LIMIT
        && !meta.data_type.is_nullable()
        && op != ComparisonOp::Equals
        && (is_integer_like(inner) || is_float_like(inner))
        && let Ok(open) = source.open_column(seg_col)
        && let Some((file, width, _)) = open.fixed_file()
    {
        if is_float_like(inner)
            && let Some(target) = value_to_f64(rhs)
        {
            return Ok(Some(filter_restricted_float_compare(
                file, width, r, op, target,
            )?));
        } else if is_integer_like(inner)
            && let Some(target) = value_to_i128(rhs)
        {
            return Ok(Some(filter_restricted_int_compare(
                file,
                width,
                is_signed_int(inner),
                r,
                op,
                target,
            )?));
        }
    }

    let Some(pidx) = source.payload_index(seg_col)? else {
        return Ok(None);
    };

    match pidx {
        ColumnPayloadIndex::InvertedInt {
            keys,
            offsets,
            blobs,
            nulls,
        } => {
            let Some(target) = value_to_i128(rhs) else {
                return Ok(None);
            };
            match op {
                ComparisonOp::Equals => match keys.binary_search(&target) {
                    Ok(idx) => Ok(Some(ColumnPayloadIndex::decode_blob(offsets, blobs, idx))),
                    Err(_) => Ok(Some(RoaringBitmap::new())),
                },
                ComparisonOp::NotEquals => {
                    let mut out = match restrict {
                        Some(r) => r.clone(),
                        None => all_docs(source.row_count()),
                    };
                    out -= nulls;
                    if let Ok(idx) = keys.binary_search(&target) {
                        out -= ColumnPayloadIndex::decode_blob(offsets, blobs, idx);
                    }
                    Ok(Some(out))
                }
                ComparisonOp::Less => {
                    let end = keys.partition_point(|&k| k < target);
                    Ok(Some(union_index_range_smart(
                        source.row_count(),
                        nulls,
                        offsets,
                        blobs,
                        keys.len(),
                        0,
                        end,
                    )))
                }
                ComparisonOp::LessOrEquals => {
                    let end = keys.partition_point(|&k| k <= target);
                    Ok(Some(union_index_range_smart(
                        source.row_count(),
                        nulls,
                        offsets,
                        blobs,
                        keys.len(),
                        0,
                        end,
                    )))
                }
                ComparisonOp::Greater => {
                    let start = keys.partition_point(|&k| k <= target);
                    Ok(Some(union_index_range_smart(
                        source.row_count(),
                        nulls,
                        offsets,
                        blobs,
                        keys.len(),
                        start,
                        keys.len(),
                    )))
                }
                ComparisonOp::GreaterOrEquals => {
                    let start = keys.partition_point(|&k| k < target);
                    Ok(Some(union_index_range_smart(
                        source.row_count(),
                        nulls,
                        offsets,
                        blobs,
                        keys.len(),
                        start,
                        keys.len(),
                    )))
                }
            }
        }
        ColumnPayloadIndex::InvertedBytes {
            keys,
            offsets,
            blobs,
            nulls,
        } => {
            let mut uuid_buf = [0u8; 16];
            let Some(t) = value_to_bytes(rhs, &meta.data_type, &mut uuid_buf) else {
                return Ok(None);
            };
            match op {
                ComparisonOp::Equals => match keys.binary_search_by(|k| k.as_slice().cmp(t)) {
                    Ok(idx) => Ok(Some(ColumnPayloadIndex::decode_blob(offsets, blobs, idx))),
                    Err(_) => Ok(Some(RoaringBitmap::new())),
                },
                ComparisonOp::NotEquals => {
                    let mut out = match restrict {
                        Some(r) => r.clone(),
                        None => all_docs(source.row_count()),
                    };
                    out -= nulls;
                    if let Ok(idx) = keys.binary_search_by(|k| k.as_slice().cmp(t)) {
                        out -= ColumnPayloadIndex::decode_blob(offsets, blobs, idx);
                    }
                    Ok(Some(out))
                }
                ComparisonOp::Less => {
                    let end = keys.partition_point(|k| k.as_slice() < t);
                    Ok(Some(union_index_range_smart(
                        source.row_count(),
                        nulls,
                        offsets,
                        blobs,
                        keys.len(),
                        0,
                        end,
                    )))
                }
                ComparisonOp::LessOrEquals => {
                    let end = keys.partition_point(|k| k.as_slice() <= t);
                    Ok(Some(union_index_range_smart(
                        source.row_count(),
                        nulls,
                        offsets,
                        blobs,
                        keys.len(),
                        0,
                        end,
                    )))
                }
                ComparisonOp::Greater => {
                    let start = keys.partition_point(|k| k.as_slice() <= t);
                    Ok(Some(union_index_range_smart(
                        source.row_count(),
                        nulls,
                        offsets,
                        blobs,
                        keys.len(),
                        start,
                        keys.len(),
                    )))
                }
                ComparisonOp::GreaterOrEquals => {
                    let start = keys.partition_point(|k| k.as_slice() < t);
                    Ok(Some(union_index_range_smart(
                        source.row_count(),
                        nulls,
                        offsets,
                        blobs,
                        keys.len(),
                        start,
                        keys.len(),
                    )))
                }
            }
        }
        ColumnPayloadIndex::NumericMeta {
            signed,
            min,
            max,
            sorted_asc,
            nulls,
        } => {
            let Some(target) = value_to_i128(rhs) else {
                return Ok(None);
            };
            match op {
                ComparisonOp::Equals if target < *min || target > *max => {
                    return Ok(Some(RoaringBitmap::new()));
                }
                ComparisonOp::Less if target <= *min => return Ok(Some(RoaringBitmap::new())),
                ComparisonOp::LessOrEquals if target < *min => {
                    return Ok(Some(RoaringBitmap::new()));
                }
                ComparisonOp::Greater if target >= *max => return Ok(Some(RoaringBitmap::new())),
                ComparisonOp::GreaterOrEquals if target > *max => {
                    return Ok(Some(RoaringBitmap::new()));
                }
                ComparisonOp::Less if target > *max => {
                    let mut all = all_docs(source.row_count());
                    all -= nulls;
                    return Ok(Some(all));
                }
                ComparisonOp::LessOrEquals if target >= *max => {
                    let mut all = all_docs(source.row_count());
                    all -= nulls;
                    return Ok(Some(all));
                }
                ComparisonOp::Greater if target < *min => {
                    let mut all = all_docs(source.row_count());
                    all -= nulls;
                    return Ok(Some(all));
                }
                ComparisonOp::GreaterOrEquals if target <= *min => {
                    let mut all = all_docs(source.row_count());
                    all -= nulls;
                    return Ok(Some(all));
                }
                _ => {}
            }
            let open = source.open_column(seg_col)?;
            let Some((file, width, _)) = open.fixed_file() else {
                return Ok(None);
            };
            let rows = source.row_count();
            let mut bm = if *sorted_asc {
                binary_search_sorted_int(file, width, *signed, rows, op, target)?
            } else if let Some(r) = restrict
                && r.len() <= RESTRICTED_SCAN_LIMIT
                && nulls.is_empty()
            {
                filter_restricted_int_compare(file, width, *signed, r, op, target)?
            } else {
                scan_fixed_int_compare(file, width, *signed, rows, op, target)?
            };
            if !nulls.is_empty() {
                bm -= nulls;
            }
            Ok(Some(bm))
        }
        ColumnPayloadIndex::BinnedFloat {
            min,
            max,
            bucket_mins,
            bucket_maxs,
            offsets,
            blobs,
            nulls,
        } => {
            let Some(target) = value_to_f64(rhs) else {
                return Ok(None);
            };
            if target.is_nan() {
                // IEEE-754 and SQL `CompareKernel` evaluate `x != NaN` as true for every non-NULL row.
                return Ok(Some(if op == ComparisonOp::NotEquals {
                    let mut out = match restrict {
                        Some(r) => r.clone(),
                        None => all_docs(source.row_count()),
                    };
                    out -= nulls;
                    out
                } else {
                    RoaringBitmap::new()
                }));
            }
            match op {
                ComparisonOp::Equals => eval_binned_float_range(
                    source,
                    seg_col,
                    *min,
                    *max,
                    bucket_mins,
                    bucket_maxs,
                    offsets,
                    blobs,
                    nulls,
                    target,
                    true,
                    target,
                    true,
                    restrict,
                ),
                ComparisonOp::NotEquals => {
                    let Some(eq_bm) = eval_binned_float_range(
                        source,
                        seg_col,
                        *min,
                        *max,
                        bucket_mins,
                        bucket_maxs,
                        offsets,
                        blobs,
                        nulls,
                        target,
                        true,
                        target,
                        true,
                        restrict,
                    )?
                    else {
                        return Ok(None);
                    };
                    let mut out = match restrict {
                        Some(r) => r.clone(),
                        None => all_docs(source.row_count()),
                    };
                    out -= nulls;
                    out -= eq_bm;
                    Ok(Some(out))
                }
                ComparisonOp::Less | ComparisonOp::LessOrEquals => eval_binned_float_range(
                    source,
                    seg_col,
                    *min,
                    *max,
                    bucket_mins,
                    bucket_maxs,
                    offsets,
                    blobs,
                    nulls,
                    f64::NEG_INFINITY,
                    true,
                    target,
                    op == ComparisonOp::LessOrEquals,
                    restrict,
                ),
                ComparisonOp::Greater | ComparisonOp::GreaterOrEquals => eval_binned_float_range(
                    source,
                    seg_col,
                    *min,
                    *max,
                    bucket_mins,
                    bucket_maxs,
                    offsets,
                    blobs,
                    nulls,
                    target,
                    op == ComparisonOp::GreaterOrEquals,
                    f64::INFINITY,
                    true,
                    restrict,
                ),
            }
        }
        ColumnPayloadIndex::NumericMetaFloat {
            min,
            max,
            sorted_asc,
            nulls,
        } => {
            let Some(target) = value_to_f64(rhs) else {
                return Ok(None);
            };
            if target.is_nan() {
                // IEEE-754 and SQL `CompareKernel` evaluate `x != NaN` as true for every non-NULL row.
                return Ok(Some(if op == ComparisonOp::NotEquals {
                    let mut out = match restrict {
                        Some(r) => r.clone(),
                        None => all_docs(source.row_count()),
                    };
                    out -= nulls;
                    out
                } else {
                    RoaringBitmap::new()
                }));
            }
            match op {
                ComparisonOp::Equals if target < *min || target > *max => {
                    return Ok(Some(RoaringBitmap::new()));
                }
                ComparisonOp::Less if target <= *min => return Ok(Some(RoaringBitmap::new())),
                ComparisonOp::LessOrEquals if target < *min => {
                    return Ok(Some(RoaringBitmap::new()));
                }
                ComparisonOp::Greater if target >= *max => return Ok(Some(RoaringBitmap::new())),
                ComparisonOp::GreaterOrEquals if target > *max => {
                    return Ok(Some(RoaringBitmap::new()));
                }
                ComparisonOp::Less if target > *max => {
                    let mut all = all_docs(source.row_count());
                    all -= nulls;
                    return Ok(Some(all));
                }
                ComparisonOp::LessOrEquals if target >= *max => {
                    let mut all = all_docs(source.row_count());
                    all -= nulls;
                    return Ok(Some(all));
                }
                ComparisonOp::Greater if target < *min => {
                    let mut all = all_docs(source.row_count());
                    all -= nulls;
                    return Ok(Some(all));
                }
                ComparisonOp::GreaterOrEquals if target <= *min => {
                    let mut all = all_docs(source.row_count());
                    all -= nulls;
                    return Ok(Some(all));
                }
                _ => {}
            }
            let open = source.open_column(seg_col)?;
            let Some((file, width, _)) = open.fixed_file() else {
                return Ok(None);
            };
            let rows = source.row_count();
            let mut bm = if *sorted_asc {
                binary_search_sorted_float(file, width, rows, op, target)?
            } else if let Some(r) = restrict
                && r.len() <= RESTRICTED_SCAN_LIMIT
                && nulls.is_empty()
            {
                filter_restricted_float_compare(file, width, r, op, target)?
            } else {
                scan_fixed_float_compare(file, width, rows, op, target)?
            };
            if !nulls.is_empty() {
                bm -= nulls;
            }
            Ok(Some(bm))
        }
        ColumnPayloadIndex::SortedInt {
            min,
            max,
            keys,
            docs,
            nulls,
            ..
        } => {
            let Some(target) = value_to_i128(rhs) else {
                return Ok(None);
            };
            match op {
                ComparisonOp::Equals => {
                    if target < *min || target > *max {
                        return Ok(Some(RoaringBitmap::new()));
                    }
                    let t64 = target as i64;
                    let lo = keys.partition_point(|&k| k < t64);
                    let mut out = RoaringBitmap::new();
                    let mut i = lo;
                    while i < keys.len() && keys[i] == t64 {
                        out.insert(docs[i]);
                        i += 1;
                    }
                    Ok(Some(out))
                }
                ComparisonOp::NotEquals => {
                    let mut out = match restrict {
                        Some(r) => r.clone(),
                        None => all_docs(source.row_count()),
                    };
                    out -= nulls;
                    if target >= *min && target <= *max {
                        let t64 = target as i64;
                        let lo = keys.partition_point(|&k| k < t64);
                        let mut i = lo;
                        while i < keys.len() && keys[i] == t64 {
                            out.remove(docs[i]);
                            i += 1;
                        }
                    }
                    Ok(Some(out))
                }
                ComparisonOp::Less => {
                    if target <= *min {
                        return Ok(Some(RoaringBitmap::new()));
                    }
                    if target > *max {
                        let mut out = all_docs(source.row_count());
                        out -= nulls;
                        return Ok(Some(out));
                    }
                    let end = keys.partition_point(|&k| k < target as i64);
                    Ok(Some(sorted_docs_range_smart(
                        source.row_count(),
                        nulls,
                        docs,
                        0,
                        end,
                        restrict,
                    )))
                }
                ComparisonOp::LessOrEquals => {
                    if target < *min {
                        return Ok(Some(RoaringBitmap::new()));
                    }
                    if target >= *max {
                        let mut out = all_docs(source.row_count());
                        out -= nulls;
                        return Ok(Some(out));
                    }
                    let end = keys.partition_point(|&k| k <= target as i64);
                    Ok(Some(sorted_docs_range_smart(
                        source.row_count(),
                        nulls,
                        docs,
                        0,
                        end,
                        restrict,
                    )))
                }
                ComparisonOp::Greater => {
                    if target >= *max {
                        return Ok(Some(RoaringBitmap::new()));
                    }
                    if target < *min {
                        let mut out = all_docs(source.row_count());
                        out -= nulls;
                        return Ok(Some(out));
                    }
                    let start = keys.partition_point(|&k| k <= target as i64);
                    Ok(Some(sorted_docs_range_smart(
                        source.row_count(),
                        nulls,
                        docs,
                        start,
                        docs.len(),
                        restrict,
                    )))
                }
                ComparisonOp::GreaterOrEquals => {
                    if target > *max {
                        return Ok(Some(RoaringBitmap::new()));
                    }
                    if target <= *min {
                        let mut out = all_docs(source.row_count());
                        out -= nulls;
                        return Ok(Some(out));
                    }
                    let start = keys.partition_point(|&k| k < target as i64);
                    Ok(Some(sorted_docs_range_smart(
                        source.row_count(),
                        nulls,
                        docs,
                        start,
                        docs.len(),
                        restrict,
                    )))
                }
            }
        }
        ColumnPayloadIndex::SortedHashBytes {
            hashes,
            docs,
            nulls,
        } => {
            let mut uuid_buf = [0u8; 16];
            let Some(target) = value_to_bytes(rhs, &meta.data_type, &mut uuid_buf) else {
                return Ok(None);
            };
            match op {
                ComparisonOp::Equals => {
                    let mut out = RoaringBitmap::new();
                    let mut scratch = Vec::new();
                    let mut open_col = None;
                    lookup_sorted_hash_bytes(
                        source,
                        seg_col,
                        hashes,
                        docs,
                        target,
                        &mut open_col,
                        &mut scratch,
                        &mut out,
                    )?;
                    Ok(Some(out))
                }
                ComparisonOp::NotEquals => {
                    let mut eq_bm = RoaringBitmap::new();
                    let mut scratch = Vec::new();
                    let mut open_col = None;
                    lookup_sorted_hash_bytes(
                        source,
                        seg_col,
                        hashes,
                        docs,
                        target,
                        &mut open_col,
                        &mut scratch,
                        &mut eq_bm,
                    )?;
                    let mut out = match restrict {
                        Some(r) => r.clone(),
                        None => all_docs(source.row_count()),
                    };
                    out -= nulls;
                    out -= eq_bm;
                    Ok(Some(out))
                }
                _ => Ok(None),
            }
        }
        ColumnPayloadIndex::InvertedArray { .. } => Ok(None),
    }
}

pub(super) fn eval_range(
    source: &dyn SegmentFilterSource,
    col: usize,
    lo: &Value,
    lo_inc: bool,
    hi: &Value,
    hi_inc: bool,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    let Some((seg_col, meta)) = source.column_meta(col) else {
        return Ok(None);
    };
    let inner = meta.data_type.remove_nullable().remove_low_cardinality();
    if matches!(
        inner,
        DataType::Array(_) | DataType::Map(_) | DataType::Json(_)
    ) {
        return Ok(None);
    }

    // Fast path for compound `AND` filters (e.g. `tenant_id = X AND price BETWEEN 100 AND 800`):
    // when an earlier conjunct already narrowed candidates to <= 2048 rows, filter those rows
    // directly from `col_<i>.bin` WITHOUT even opening `pidx_<i>.bin` or unioning hundreds of bitmaps!
    if let Some(r) = restrict
        && r.len() <= RESTRICTED_SCAN_LIMIT
        && !meta.data_type.is_nullable()
        && (is_integer_like(inner) || (is_float_like(inner) && r.len() <= 64))
        && let Ok(open) = source.open_column(seg_col)
        && let Some((file, width, _)) = open.fixed_file()
    {
        if is_float_like(inner)
            && let (Some(lo_f), Some(hi_f)) = (value_to_f64(lo), value_to_f64(hi))
        {
            if lo_f.is_nan() || hi_f.is_nan() || lo_f > hi_f {
                return Ok(Some(RoaringBitmap::new()));
            }
            return Ok(Some(filter_restricted_float_range(
                file, width, r, lo_f, lo_inc, hi_f, hi_inc,
            )?));
        } else if is_integer_like(inner)
            && let (Some(lo_i), Some(hi_i)) = (value_to_i128(lo), value_to_i128(hi))
        {
            if lo_i > hi_i {
                return Ok(Some(RoaringBitmap::new()));
            }
            return Ok(Some(filter_restricted_int_range(
                file,
                width,
                is_signed_int(inner),
                r,
                lo_i,
                lo_inc,
                hi_i,
                hi_inc,
            )?));
        }
    }

    let Some(pidx) = source.payload_index(seg_col)? else {
        return Ok(None);
    };

    match pidx {
        ColumnPayloadIndex::InvertedInt {
            keys,
            offsets,
            blobs,
            nulls,
        } => {
            let (Some(lo_i), Some(hi_i)) = (value_to_i128(lo), value_to_i128(hi)) else {
                return Ok(None);
            };
            if lo_i > hi_i {
                return Ok(Some(RoaringBitmap::new()));
            }
            let start = if lo_inc {
                keys.partition_point(|&k| k < lo_i)
            } else {
                keys.partition_point(|&k| k <= lo_i)
            };
            let end = if hi_inc {
                keys.partition_point(|&k| k <= hi_i)
            } else {
                keys.partition_point(|&k| k < hi_i)
            };
            Ok(Some(union_index_range_smart(
                source.row_count(),
                nulls,
                offsets,
                blobs,
                keys.len(),
                start,
                end,
            )))
        }
        ColumnPayloadIndex::InvertedBytes {
            keys,
            offsets,
            blobs,
            nulls,
        } => {
            let mut lo_uuid = [0u8; 16];
            let mut hi_uuid = [0u8; 16];
            let (Some(lo_b), Some(hi_b)) = (
                value_to_bytes(lo, &meta.data_type, &mut lo_uuid),
                value_to_bytes(hi, &meta.data_type, &mut hi_uuid),
            ) else {
                return Ok(None);
            };
            if lo_b > hi_b {
                return Ok(Some(RoaringBitmap::new()));
            }
            let start = if lo_inc {
                keys.partition_point(|k| k.as_slice() < lo_b)
            } else {
                keys.partition_point(|k| k.as_slice() <= lo_b)
            };
            let end = if hi_inc {
                keys.partition_point(|k| k.as_slice() <= hi_b)
            } else {
                keys.partition_point(|k| k.as_slice() < hi_b)
            };
            Ok(Some(union_index_range_smart(
                source.row_count(),
                nulls,
                offsets,
                blobs,
                keys.len(),
                start,
                end,
            )))
        }
        ColumnPayloadIndex::NumericMeta {
            signed,
            min,
            max,
            sorted_asc,
            nulls,
        } => {
            let (Some(lo_i), Some(hi_i)) = (value_to_i128(lo), value_to_i128(hi)) else {
                return Ok(None);
            };
            if lo_i > hi_i || hi_i < *min || lo_i > *max {
                return Ok(Some(RoaringBitmap::new()));
            }
            if ((lo_inc && lo_i <= *min) || (!lo_inc && lo_i < *min))
                && ((hi_inc && hi_i >= *max) || (!hi_inc && hi_i > *max))
            {
                let mut all = all_docs(source.row_count());
                if !nulls.is_empty() {
                    all -= nulls;
                }
                return Ok(Some(all));
            }
            let open = source.open_column(seg_col)?;
            let Some((file, width, _)) = open.fixed_file() else {
                return Ok(None);
            };
            let rows = source.row_count();
            let mut bm = if *sorted_asc {
                let start = lower_bound_int(file, width, *signed, rows, lo_i, !lo_inc)?;
                let end = lower_bound_int(file, width, *signed, rows, hi_i, hi_inc)?;
                let mut bm = RoaringBitmap::new();
                if start < end {
                    bm.insert_range(start..end);
                }
                bm
            } else {
                scan_fixed_int_range(file, width, *signed, rows, lo_i, lo_inc, hi_i, hi_inc)?
            };
            if !nulls.is_empty() {
                bm -= nulls;
            }
            Ok(Some(bm))
        }
        ColumnPayloadIndex::BinnedFloat {
            min,
            max,
            bucket_mins,
            bucket_maxs,
            offsets,
            blobs,
            nulls,
        } => {
            let (Some(lo_f), Some(hi_f)) = (value_to_f64(lo), value_to_f64(hi)) else {
                return Ok(None);
            };
            eval_binned_float_range(
                source,
                seg_col,
                *min,
                *max,
                bucket_mins,
                bucket_maxs,
                offsets,
                blobs,
                nulls,
                lo_f,
                lo_inc,
                hi_f,
                hi_inc,
                restrict,
            )
        }
        ColumnPayloadIndex::NumericMetaFloat {
            min,
            max,
            sorted_asc,
            nulls,
        } => {
            let (Some(lo_f), Some(hi_f)) = (value_to_f64(lo), value_to_f64(hi)) else {
                return Ok(None);
            };
            if lo_f.is_nan() || hi_f.is_nan() || lo_f > hi_f || hi_f < *min || lo_f > *max {
                return Ok(Some(RoaringBitmap::new()));
            }
            let open = source.open_column(seg_col)?;
            let Some((file, width, _)) = open.fixed_file() else {
                return Ok(None);
            };
            let rows = source.row_count();
            let mut bm = if *sorted_asc {
                let start = lower_bound_float(file, width, rows, lo_f, !lo_inc)?;
                let end = lower_bound_float(file, width, rows, hi_f, hi_inc)?;
                let mut bm = RoaringBitmap::new();
                if start < end {
                    bm.insert_range(start..end);
                }
                bm
            } else if let Some(r) = restrict
                && r.len() <= RESTRICTED_SCAN_LIMIT
                && nulls.is_empty()
            {
                filter_restricted_float_range(file, width, r, lo_f, lo_inc, hi_f, hi_inc)?
            } else {
                scan_fixed_float_range(file, width, rows, lo_f, lo_inc, hi_f, hi_inc)?
            };
            if !nulls.is_empty() {
                bm -= nulls;
            }
            Ok(Some(bm))
        }
        ColumnPayloadIndex::SortedInt {
            min,
            max,
            keys,
            docs,
            nulls,
            ..
        } => {
            let (Some(lo_i), Some(hi_i)) = (value_to_i128(lo), value_to_i128(hi)) else {
                return Ok(None);
            };
            if lo_i > hi_i || hi_i < *min || lo_i > *max {
                return Ok(Some(RoaringBitmap::new()));
            }
            if ((lo_inc && lo_i <= *min) || (!lo_inc && lo_i < *min))
                && ((hi_inc && hi_i >= *max) || (!hi_inc && hi_i > *max))
            {
                let mut all = all_docs(source.row_count());
                if !nulls.is_empty() {
                    all -= nulls;
                }
                return Ok(Some(all));
            }
            let start = if lo_i < *min {
                0
            } else if lo_inc {
                keys.partition_point(|&k| k < lo_i as i64)
            } else {
                keys.partition_point(|&k| k <= lo_i as i64)
            };
            let end = if hi_i > *max {
                keys.len()
            } else if hi_inc {
                keys.partition_point(|&k| k <= hi_i as i64)
            } else {
                keys.partition_point(|&k| k < hi_i as i64)
            };
            Ok(Some(sorted_docs_range_smart(
                source.row_count(),
                nulls,
                docs,
                start,
                end,
                restrict,
            )))
        }
        ColumnPayloadIndex::SortedHashBytes { .. } | ColumnPayloadIndex::InvertedArray { .. } => {
            Ok(None)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn eval_binned_float_range(
    source: &dyn SegmentFilterSource,
    seg_col: usize,
    min: f64,
    max: f64,
    bucket_mins: &[f64],
    bucket_maxs: &[f64],
    offsets: &[u32],
    blobs: &[u8],
    nulls: &RoaringBitmap,
    lo: f64,
    lo_inc: bool,
    hi: f64,
    hi_inc: bool,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    if lo.is_nan()
        || hi.is_nan()
        || lo > hi
        || (lo == hi && (!lo_inc || !hi_inc))
        || hi < min
        || (hi == min && !hi_inc)
        || lo > max
        || (lo == max && !lo_inc)
    {
        return Ok(Some(RoaringBitmap::new()));
    }
    let lo_covers_all = lo < min || (lo == min && lo_inc);
    let hi_covers_all = hi > max || (hi == max && hi_inc);
    if lo_covers_all && hi_covers_all {
        let mut out = match restrict {
            Some(r) => r.clone(),
            None => all_docs(source.row_count()),
        };
        if !nulls.is_empty() {
            out -= nulls;
        }
        return Ok(Some(out));
    }

    let mut interior_parts: Vec<RoaringBitmap> = Vec::new();
    let mut boundary_parts: Vec<RoaringBitmap> = Vec::new();
    for b in 0..bucket_mins.len() {
        let bmin = bucket_mins[b];
        let bmax = bucket_maxs[b];
        if bmax < lo || (bmax == lo && !lo_inc) || bmin > hi || (bmin == hi && !hi_inc) {
            continue;
        }
        let ok_lo = bmin > lo || (bmin == lo && lo_inc);
        let ok_hi = bmax < hi || (bmax == hi && hi_inc);
        if ok_lo && ok_hi {
            interior_parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, b));
        } else {
            boundary_parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, b));
        }
    }

    let mut out = union_bitmaps(interior_parts);
    if let Some(r) = restrict {
        out &= r;
    }
    if !boundary_parts.is_empty() {
        let mut boundary = union_bitmaps(boundary_parts);
        if let Some(r) = restrict {
            boundary &= r;
        }
        if !boundary.is_empty() {
            let open = source.open_column(seg_col)?;
            let Some((file, width, _)) = open.fixed_file() else {
                return Ok(None);
            };
            let verified =
                filter_restricted_float_range(file, width, &boundary, lo, lo_inc, hi, hi_inc)?;
            out |= verified;
        }
    }
    if !nulls.is_empty() {
        out -= nulls;
    }
    Ok(Some(out))
}

pub(super) fn eval_col_arith_compare(
    source: &dyn SegmentFilterSource,
    col: usize,
    arith_op: ArithmeticOp,
    rhs_arith: i128,
    cmp_op: ComparisonOp,
    target: i128,
) -> Result<Option<RoaringBitmap>> {
    if arith_op == ArithmeticOp::Modulo && rhs_arith == 0 {
        return Ok(None);
    }
    let Some((seg_col, meta)) = source.column_meta(col) else {
        return Ok(None);
    };
    if !is_plain_integer_type(&meta.data_type) {
        return Ok(None);
    }
    let Some(pidx) = source.payload_index(seg_col)? else {
        return Ok(None);
    };
    match pidx {
        ColumnPayloadIndex::InvertedInt {
            keys,
            offsets,
            blobs,
            ..
        } => {
            let mut parts = Vec::new();
            for (i, &v) in keys.iter().enumerate() {
                let computed = match arith_op {
                    ArithmeticOp::Modulo => v % rhs_arith,
                    ArithmeticOp::BitAnd => v & rhs_arith,
                    _ => return Ok(None),
                };
                if cmp_i128(computed, cmp_op, target) {
                    parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, i));
                }
            }
            Ok(Some(union_bitmaps(parts)))
        }
        ColumnPayloadIndex::NumericMeta { signed, nulls, .. }
        | ColumnPayloadIndex::SortedInt { signed, nulls, .. } => {
            if !nulls.is_empty() {
                return Ok(None);
            }
            let open = source.open_column(seg_col)?;
            let Some((file, width, _)) = open.fixed_file() else {
                return Ok(None);
            };
            let rows = source.row_count();
            let bm = scan_fixed_int_arith_compare(
                file, width, *signed, rows, arith_op, rhs_arith, cmp_op, target,
            )?;
            Ok(Some(bm))
        }
        ColumnPayloadIndex::InvertedBytes { .. }
        | ColumnPayloadIndex::NumericMetaFloat { .. }
        | ColumnPayloadIndex::BinnedFloat { .. }
        | ColumnPayloadIndex::SortedHashBytes { .. }
        | ColumnPayloadIndex::InvertedArray { .. } => Ok(None),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn lookup_sorted_hash_bytes<'a>(
    source: &'a dyn SegmentFilterSource,
    seg_col: usize,
    hashes: &[u64],
    docs: &[u32],
    target: &[u8],
    open_col: &mut Option<&'a OpenColumnFile>,
    scratch: &mut Vec<u8>,
    out: &mut RoaringBitmap,
) -> Result<()> {
    let h = hash_bytes64(target);
    let lo = hashes.partition_point(|&x| x < h);
    if lo >= hashes.len() || hashes[lo] != h {
        return Ok(());
    }
    let col = match *open_col {
        Some(c) => c,
        None => {
            let opened = source.open_column(seg_col)?;
            *open_col = Some(opened);
            opened
        }
    };
    let mut i = lo;
    while i < hashes.len() && hashes[i] == h {
        let doc = docs[i];
        if col.string_equals_at(doc, target, scratch)? {
            out.insert(doc);
        }
        i += 1;
    }
    Ok(())
}
