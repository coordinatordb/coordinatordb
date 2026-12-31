/*!
 * Top-level `EvalExpr -> Option<RoaringBitmap>` filter compiler with cost-ordered `AND`
 * execution, boolean logic, `IN` / `LIKE` / prefix-suffix dispatch, and `min_should`
 * boolean-sum threshold evaluation.
 */

use coordinator_expr::{EvalExpr, LikeKind, like_prefix};
use coordinator_types::{ArithmeticOp, ComparisonOp, DataType, LogicalOp, Result, Value};
use roaring::RoaringBitmap;

use super::array::{
    eval_array_len_compare, eval_array_len_in_list, eval_array_len_range, eval_array_membership,
    extract_array_length_call,
};
use super::fixed_scan::{binary_search_sorted_int_multi, scan_fixed_int_in_set};
use super::geo::{
    eval_geo_radius_compare, eval_point_in_polygon, extract_geo_distance_call,
    extract_point_in_polygon_call,
};
use super::helpers::{
    all_docs, contains_bytes, eq_ascii_folded, extract_case_folded_column,
    extract_col_modulo_or_bitand, extract_column, extract_literal, extract_position_call, flip_op,
    is_binary_compare, is_integer_like, is_plain_float_or_int, is_plain_integer_type,
    is_plain_string, position_cmp_is_presence, starts_with_ascii_folded, types_share_raw_order,
    union_bitmaps, union_index_range_smart, value_to_bytes, value_to_f64, value_to_i128,
};
use super::json_map::{
    JsonLeafKind, encode_map_presence_key, eval_json_path_present, eval_json_subcolumn_compare,
    eval_json_subcolumn_in_list, eval_json_subcolumn_range, extract_json_subcolumn_for_source,
    extract_map_subscript, is_indexable_string_map, json_rhs_type_ok, lookup_map_kv_bitmap,
};
use super::scalar::{
    eval_col_arith_compare, eval_col_compare, eval_range, lookup_sorted_hash_bytes,
};
use super::{ColumnPayloadIndex, SegmentFilterSource, pidx_nulls};

/**
 * Compile and evaluate `expr` over one segment into an exact [`RoaringBitmap`] of matching
 * local `doc_id`s (still including any tombstones — caller subtracts tombstones once).
 *
 * Returns `Ok(None)` when `expr` uses an operator or column that cannot be verified inline,
 * signalling the caller to fall back cleanly to executor-side filtering.
 */
pub fn eval_filter_bitmap(
    source: &dyn SegmentFilterSource,
    expr: &EvalExpr,
) -> Result<Option<RoaringBitmap>> {
    eval_filter_with_restrict(source, expr, None)
}

fn flatten_and<'a>(expr: &'a EvalExpr, out: &mut Vec<&'a EvalExpr>) {
    match expr {
        EvalExpr::And(a, b) => {
            flatten_and(a, out);
            flatten_and(b, out);
        }
        other => out.push(other),
    }
}

/** Lower cost = evaluate earlier in an `AND` conjunction. */
fn conjunct_cost(expr: &EvalExpr) -> u8 {
    match expr {
        EvalExpr::Literal(_) => 0,
        EvalExpr::Column(_) => 2,
        EvalExpr::Compare {
            op: ComparisonOp::Equals,
            left,
            right,
            ..
        } if ((extract_column(left).is_some()
            || extract_map_subscript(left).is_some()
            || matches!(left.as_ref(), EvalExpr::Subcolumn { .. }))
            && extract_literal(right).is_some())
            || ((extract_column(right).is_some()
                || extract_map_subscript(right).is_some()
                || matches!(right.as_ref(), EvalExpr::Subcolumn { .. }))
                && extract_literal(left).is_some()) =>
        {
            1
        }
        EvalExpr::InList {
            negated: false,
            items,
            ..
        } if items.is_empty() => 2,
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel.signature().is_some_and(|(name, _, _)| {
                    matches!(name, "array_contains" | "map_contains_key")
                }) =>
        {
            1
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel.signature().is_some_and(|(name, _, _)| {
                    matches!(name, "array_contains_any" | "array_contains_all")
                }) =>
        {
            2
        }
        EvalExpr::IsNull(_) | EvalExpr::NotNull(_) => 3,
        EvalExpr::Between { negated: false, .. } => 4,
        EvalExpr::Compare {
            op:
                ComparisonOp::Less
                | ComparisonOp::LessOrEquals
                | ComparisonOp::Greater
                | ComparisonOp::GreaterOrEquals,
            ..
        } => 4,
        EvalExpr::Compare {
            op: ComparisonOp::NotEquals,
            ..
        }
        | EvalExpr::InList { negated: true, .. }
        | EvalExpr::Between { negated: true, .. } => 5,
        _ => 6,
    }
}

fn eval_filter_with_restrict(
    source: &dyn SegmentFilterSource,
    expr: &EvalExpr,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    match expr {
        EvalExpr::Literal(v) => match coordinator_types::truth(v) {
            Some(true) => Ok(Some(match restrict {
                Some(r) => r.clone(),
                None => all_docs(source.row_count()),
            })),
            Some(false) | None => Ok(Some(RoaringBitmap::new())),
        },
        EvalExpr::Column(c) => {
            let Some((_, meta)) = source.column_meta(*c) else {
                return Ok(None);
            };
            if !is_integer_like(meta.data_type.remove_nullable().remove_low_cardinality()) {
                return Ok(None);
            }
            eval_col_compare(
                source,
                *c,
                ComparisonOp::NotEquals,
                &Value::UInt64(0),
                restrict,
            )
        }
        EvalExpr::And(_, _) => {
            let mut terms = Vec::new();
            flatten_and(expr, &mut terms);
            terms.sort_by_key(|t| conjunct_cost(t));
            let mut acc: Option<RoaringBitmap> = restrict.cloned();
            for term in terms {
                if let Some(ref cur) = acc
                    && cur.is_empty()
                {
                    return Ok(Some(RoaringBitmap::new()));
                }
                let Some(bm) = eval_filter_with_restrict(source, term, acc.as_ref())? else {
                    return Ok(None);
                };
                acc = Some(match acc {
                    Some(prev) => prev & bm,
                    None => bm,
                });
            }
            Ok(Some(acc.unwrap_or_else(|| all_docs(source.row_count()))))
        }
        EvalExpr::Or(a, b) => {
            let Some(left) = eval_filter_with_restrict(source, a, restrict)? else {
                return Ok(None);
            };
            let Some(right) = eval_filter_with_restrict(source, b, restrict)? else {
                return Ok(None);
            };
            Ok(Some(left | right))
        }
        EvalExpr::Logic {
            op: LogicalOp::Not,
            args,
            ..
        } if args.len() == 1 => {
            if expr_may_be_nullable(source, &args[0]) {
                return Ok(None);
            }
            let Some(inner) = eval_filter_with_restrict(source, &args[0], restrict)? else {
                return Ok(None);
            };
            let mut base = match restrict {
                Some(r) => r.clone(),
                None => all_docs(source.row_count()),
            };
            base -= inner;
            Ok(Some(base))
        }
        EvalExpr::IsNull(inner) => {
            if let Some((col, path, kind)) = extract_json_subcolumn_for_source(source, inner) {
                let Some((seg_col, _)) = source.column_meta(col) else {
                    return Ok(None);
                };
                let Some(ColumnPayloadIndex::InvertedBytes {
                    keys,
                    offsets,
                    blobs,
                    ..
                }) = source.payload_index(seg_col)?
                else {
                    return Ok(None);
                };
                let present = eval_json_path_present(keys, offsets, blobs, path.as_bytes(), kind);
                let mut out = match restrict {
                    Some(r) => r.clone(),
                    None => all_docs(source.row_count()),
                };
                out -= present;
                return Ok(Some(out));
            }
            let Some(col) = extract_column(inner) else {
                return Ok(None);
            };
            let Some((seg_col, meta)) = source.column_meta(col) else {
                return Ok(None);
            };
            if !meta.data_type.is_nullable() {
                return Ok(Some(RoaringBitmap::new()));
            }
            if let Some(pidx) = source.payload_index(seg_col)? {
                let nulls = pidx_nulls(pidx);
                return Ok(Some(match restrict {
                    Some(r) => r & nulls,
                    None => nulls.clone(),
                }));
            }
            Ok(None)
        }
        EvalExpr::NotNull(inner) => {
            if let Some((col, path, kind)) = extract_json_subcolumn_for_source(source, inner) {
                let Some((seg_col, _)) = source.column_meta(col) else {
                    return Ok(None);
                };
                let Some(ColumnPayloadIndex::InvertedBytes {
                    keys,
                    offsets,
                    blobs,
                    ..
                }) = source.payload_index(seg_col)?
                else {
                    return Ok(None);
                };
                let present = eval_json_path_present(keys, offsets, blobs, path.as_bytes(), kind);
                return Ok(Some(match restrict {
                    Some(r) => r & present,
                    None => present,
                }));
            }
            let Some(col) = extract_column(inner) else {
                return Ok(None);
            };
            let Some((seg_col, meta)) = source.column_meta(col) else {
                return Ok(None);
            };
            if !meta.data_type.is_nullable() {
                return Ok(Some(match restrict {
                    Some(r) => r.clone(),
                    None => all_docs(source.row_count()),
                }));
            }
            if let Some(pidx) = source.payload_index(seg_col)? {
                let mut base = match restrict {
                    Some(r) => r.clone(),
                    None => all_docs(source.row_count()),
                };
                base -= pidx_nulls(pidx);
                return Ok(Some(base));
            }
            Ok(None)
        }
        EvalExpr::Subcolumn { .. } => {
            let Some((col, path, JsonLeafKind::Bool)) =
                extract_json_subcolumn_for_source(source, expr)
            else {
                return Ok(None);
            };
            eval_json_subcolumn_compare(
                source,
                col,
                path,
                JsonLeafKind::Bool,
                ComparisonOp::Equals,
                &Value::UInt64(1),
            )
        }
        EvalExpr::Compare {
            op,
            null_safe,
            call,
            left,
            right,
        } => {
            if *null_safe || !is_binary_compare(call) {
                return Ok(None);
            }
            let arg_types = call.arg_types();
            if arg_types.len() != 2 {
                return Ok(None);
            }
            if let Some(bm) = eval_compare(source, *op, left, right, &arg_types[1], restrict)? {
                return Ok(Some(bm));
            }
            if let Some(bm) =
                eval_compare(source, flip_op(*op), right, left, &arg_types[0], restrict)?
            {
                return Ok(Some(bm));
            }
            Ok(None)
        }
        EvalExpr::Between {
            negated,
            subject,
            low,
            high,
            ge,
            le,
        } => {
            if !is_binary_compare(ge) || !is_binary_compare(le) {
                return Ok(None);
            }
            let (Some(low_ty), Some(high_ty)) = (ge.arg_types().get(1), le.arg_types().get(1))
            else {
                return Ok(None);
            };
            let (Some(lo_val), Some(hi_val)) = (extract_literal(low), extract_literal(high)) else {
                return Ok(None);
            };
            if matches!(lo_val, Value::Null) || matches!(hi_val, Value::Null) {
                // Under 3-valued SQL logic, `x NOT BETWEEN NULL AND hi` is TRUE when `x > hi`
                // and `x NOT BETWEEN lo AND NULL` is TRUE when `x < lo`; fall back for negated NULL bounds.
                return Ok(if *negated {
                    None
                } else {
                    Some(RoaringBitmap::new())
                });
            }
            if !*negated
                && let Some((col, path, kind)) = extract_json_subcolumn_for_source(source, subject)
            {
                if !json_rhs_type_ok(kind, low_ty) || !json_rhs_type_ok(kind, high_ty) {
                    return Ok(None);
                }
                return eval_json_subcolumn_range(
                    source, col, path, kind, lo_val, true, hi_val, true,
                );
            }
            if let Some(col) = extract_array_length_call(subject) {
                if !is_plain_integer_type(low_ty) || !is_plain_integer_type(high_ty) {
                    return Ok(None);
                }
                return eval_array_len_range(
                    source, col, lo_val, true, hi_val, true, *negated, restrict,
                );
            }
            let Some(col) = extract_column(subject) else {
                return Ok(None);
            };
            let Some((_, meta)) = source.column_meta(col) else {
                return Ok(None);
            };
            if !types_share_raw_order(&meta.data_type, low_ty)
                || !types_share_raw_order(&meta.data_type, high_ty)
            {
                return Ok(None);
            }
            let Some(mut bm) = eval_range(source, col, lo_val, true, hi_val, true, restrict)?
            else {
                return Ok(None);
            };
            if *negated {
                if expr_may_be_nullable(source, subject) {
                    return Ok(None);
                }
                let mut base = match restrict {
                    Some(r) => r.clone(),
                    None => all_docs(source.row_count()),
                };
                base -= bm;
                bm = base;
            }
            Ok(Some(bm))
        }
        EvalExpr::InList {
            negated,
            subject,
            set,
            items,
            ..
        } => {
            if !items.is_empty() || !set.collation.is_binary() {
                return Ok(None);
            }
            if let Some((col, is_upper)) = extract_case_folded_column(subject) {
                if !is_plain_string(&set.ty) {
                    return Ok(None);
                }
                let Some((seg_col, meta)) = source.column_meta(col) else {
                    return Ok(None);
                };
                if !matches!(
                    meta.data_type.remove_nullable().remove_low_cardinality(),
                    DataType::String
                ) {
                    return Ok(None);
                }
                let Some(ColumnPayloadIndex::InvertedBytes {
                    keys,
                    offsets,
                    blobs,
                    nulls,
                }) = source.payload_index(seg_col)?
                else {
                    return Ok(None);
                };
                let targets: Vec<&[u8]> = set
                    .values
                    .iter()
                    .filter_map(|v| match v {
                        Value::String(b) => Some(b.as_ref()),
                        _ => None,
                    })
                    .collect();
                let mut parts = Vec::new();
                for (i, k) in keys.iter().enumerate() {
                    if targets.iter().any(|t| eq_ascii_folded(k, t, is_upper)) {
                        parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, i));
                    }
                }
                let mut matched = union_bitmaps(parts);
                if *negated {
                    if meta.data_type.is_nullable() {
                        return Ok(None);
                    }
                    let mut base = match restrict {
                        Some(r) => r.clone(),
                        None => all_docs(source.row_count()),
                    };
                    base -= nulls;
                    base -= matched;
                    matched = base;
                }
                return Ok(Some(matched));
            }
            if let Some((col, map_key)) = extract_map_subscript(subject) {
                if !is_plain_string(&set.ty) {
                    return Ok(None);
                }
                let Some((seg_col, meta)) = source.column_meta(col) else {
                    return Ok(None);
                };
                if !is_indexable_string_map(&meta.data_type) {
                    return Ok(None);
                }
                let Some(ColumnPayloadIndex::InvertedBytes {
                    keys,
                    offsets,
                    blobs,
                    ..
                }) = source.payload_index(seg_col)?
                else {
                    return Ok(None);
                };
                let mut parts: Vec<RoaringBitmap> = Vec::with_capacity(set.values.len());
                for v in set.values.iter() {
                    if let Value::String(vb) = v {
                        let bm = lookup_map_kv_bitmap(
                            source.row_count(),
                            keys,
                            offsets,
                            blobs,
                            map_key,
                            vb.as_ref(),
                        );
                        if !bm.is_empty() {
                            parts.push(bm);
                        }
                    }
                }
                let mut matched = union_bitmaps(parts);
                if *negated {
                    let mut base = match restrict {
                        Some(r) => r.clone(),
                        None => all_docs(source.row_count()),
                    };
                    base -= matched;
                    matched = base;
                }
                return Ok(Some(matched));
            }
            if let Some((col, path, kind)) = extract_json_subcolumn_for_source(source, subject) {
                if !json_rhs_type_ok(kind, &set.ty) {
                    return Ok(None);
                }
                return eval_json_subcolumn_in_list(source, col, path, kind, &set.values, *negated);
            }
            if let Some(col) = extract_array_length_call(subject) {
                if !is_plain_integer_type(&set.ty) {
                    return Ok(None);
                }
                return eval_array_len_in_list(source, col, &set.values, *negated, restrict);
            }
            let Some(col) = extract_column(subject) else {
                return Ok(None);
            };
            let Some((seg_col, meta)) = source.column_meta(col) else {
                return Ok(None);
            };
            if matches!(
                meta.data_type.remove_nullable().remove_low_cardinality(),
                DataType::Array(_) | DataType::Map(_) | DataType::Json(_)
            ) || !types_share_raw_order(&meta.data_type, &set.ty)
            {
                return Ok(None);
            }
            let Some(pidx) = source.payload_index(seg_col)? else {
                return Ok(None);
            };
            let mut parts: Vec<RoaringBitmap> = Vec::with_capacity(set.values.len());
            match pidx {
                ColumnPayloadIndex::InvertedInt {
                    keys,
                    offsets,
                    blobs,
                    ..
                } => {
                    for v in set.values.iter() {
                        if let Some(k) = value_to_i128(v)
                            && let Ok(idx) = keys.binary_search(&k)
                        {
                            parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, idx));
                        }
                    }
                }
                ColumnPayloadIndex::InvertedBytes {
                    keys,
                    offsets,
                    blobs,
                    ..
                } => {
                    let mut uuid_buf = [0u8; 16];
                    for v in set.values.iter() {
                        if let Some(b) = value_to_bytes(v, &meta.data_type, &mut uuid_buf)
                            && let Ok(idx) = keys.binary_search_by(|k| k.as_slice().cmp(b))
                        {
                            parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, idx));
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
                    let mut targets: Vec<i128> = Vec::with_capacity(set.values.len());
                    for v in set.values.iter() {
                        if let Some(t) = value_to_i128(v)
                            && t >= *min
                            && t <= *max
                        {
                            targets.push(t);
                        }
                    }
                    if !targets.is_empty() {
                        let open = source.open_column(seg_col)?;
                        let Some((file, width, _)) = open.fixed_file() else {
                            return Ok(None);
                        };
                        let rows = source.row_count();
                        let mut bm = if *sorted_asc {
                            targets.sort_unstable();
                            targets.dedup();
                            binary_search_sorted_int_multi(file, width, *signed, rows, &targets)?
                        } else {
                            let target_set: std::collections::HashSet<i128> =
                                targets.into_iter().collect();
                            scan_fixed_int_in_set(
                                file,
                                width,
                                *signed,
                                rows,
                                &target_set,
                                restrict,
                            )?
                        };
                        if !nulls.is_empty() {
                            bm -= nulls;
                        }
                        if !bm.is_empty() {
                            parts.push(bm);
                        }
                    }
                }
                ColumnPayloadIndex::NumericMetaFloat { .. }
                | ColumnPayloadIndex::BinnedFloat { .. } => {
                    for v in set.values.iter() {
                        if let Some(bm) =
                            eval_col_compare(source, col, ComparisonOp::Equals, v, restrict)?
                        {
                            parts.push(bm);
                        } else {
                            return Ok(None);
                        }
                    }
                }
                ColumnPayloadIndex::SortedInt {
                    min,
                    max,
                    keys,
                    docs,
                    ..
                } => {
                    let mut bm = RoaringBitmap::new();
                    for v in set.values.iter() {
                        if let Some(t) = value_to_i128(v)
                            && t >= *min
                            && t <= *max
                        {
                            let t64 = t as i64;
                            let lo = keys.partition_point(|&k| k < t64);
                            let mut i = lo;
                            while i < keys.len() && keys[i] == t64 {
                                bm.insert(docs[i]);
                                i += 1;
                            }
                        }
                    }
                    if !bm.is_empty() {
                        parts.push(bm);
                    }
                }
                ColumnPayloadIndex::SortedHashBytes { hashes, docs, .. } => {
                    let mut bm = RoaringBitmap::new();
                    let mut scratch = Vec::new();
                    let mut open_col = None;
                    let mut uuid_buf = [0u8; 16];
                    for v in set.values.iter() {
                        if let Some(target) = value_to_bytes(v, &meta.data_type, &mut uuid_buf) {
                            lookup_sorted_hash_bytes(
                                source,
                                seg_col,
                                hashes,
                                docs,
                                target,
                                &mut open_col,
                                &mut scratch,
                                &mut bm,
                            )?;
                        }
                    }
                    if !bm.is_empty() {
                        parts.push(bm);
                    }
                }
                ColumnPayloadIndex::InvertedArray { .. } => return Ok(None),
            }
            let mut matched = union_bitmaps(parts);
            if *negated {
                if meta.data_type.is_nullable() {
                    return Ok(None);
                }
                let mut base = match restrict {
                    Some(r) => r.clone(),
                    None => all_docs(source.row_count()),
                };
                base -= matched;
                matched = base;
            }
            Ok(Some(matched))
        }
        EvalExpr::Like {
            prepared: Some(pat),
            call,
            kind: LikeKind::Like,
            subject,
            pattern,
            escape: None,
        } => {
            let Some(Value::String(pat_bytes)) = extract_literal(pattern) else {
                return Ok(None);
            };
            let (col, fold) = if let Some(c) = extract_column(subject) {
                (c, None)
            } else if let Some((c, is_upper)) = extract_case_folded_column(subject) {
                (c, Some(is_upper))
            } else {
                return Ok(None);
            };
            let Some((seg_col, _)) = source.column_meta(col) else {
                return Ok(None);
            };
            let Some(ColumnPayloadIndex::InvertedBytes {
                keys,
                offsets,
                blobs,
                nulls,
            }) = source.payload_index(seg_col)?
            else {
                return Ok(None);
            };
            let pat_str = String::from_utf8_lossy(pat_bytes);
            let prefix = like_prefix(&pat_str, '\\').unwrap_or_default();
            let prefix_bytes = prefix.as_bytes();
            let is_pure_prefix = !prefix_bytes.is_empty()
                && pat_str
                    .strip_prefix(&prefix)
                    .is_some_and(|rest| !rest.is_empty() && rest.bytes().all(|b| b == b'%'));
            let matched = if let Some(is_upper) = fold {
                let mut parts = Vec::new();
                if is_pure_prefix {
                    for (i, k) in keys.iter().enumerate() {
                        if starts_with_ascii_folded(k, prefix_bytes, is_upper) {
                            parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, i));
                        }
                    }
                } else {
                    let mut folded = Vec::new();
                    for (i, k) in keys.iter().enumerate() {
                        folded.clear();
                        folded.extend_from_slice(k);
                        if is_upper {
                            folded.make_ascii_uppercase();
                        } else {
                            folded.make_ascii_lowercase();
                        }
                        if pat.matches(&folded) {
                            parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, i));
                        }
                    }
                }
                union_bitmaps(parts)
            } else {
                let (lo, hi) = if !prefix_bytes.is_empty() {
                    let start = keys.partition_point(|k| k.as_slice() < prefix_bytes);
                    let end =
                        start + keys[start..].partition_point(|k| k.starts_with(prefix_bytes));
                    (start, end)
                } else {
                    (0, keys.len())
                };
                if is_pure_prefix {
                    union_index_range_smart(
                        source.row_count(),
                        nulls,
                        offsets,
                        blobs,
                        keys.len(),
                        lo,
                        hi,
                    )
                } else {
                    let mut parts = Vec::new();
                    for (i, k) in keys[lo..hi].iter().enumerate() {
                        if pat.matches(k) {
                            parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, lo + i));
                        }
                    }
                    union_bitmaps(parts)
                }
            };
            if call.source().negated {
                let mut out = match restrict {
                    Some(r) => r.clone(),
                    None => all_docs(source.row_count()),
                };
                out -= nulls;
                out -= matched;
                Ok(Some(out))
            } else {
                Ok(Some(matched))
            }
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel
                    .signature()
                    .is_some_and(|(name, _, _)| matches!(name, "starts_with" | "ends_with")) =>
        {
            let Some((fn_name, _, _)) = kernel.signature() else {
                return Ok(None);
            };
            let is_ends_with = fn_name == "ends_with";
            let Some(col) = extract_column(&args[0]) else {
                return Ok(None);
            };
            let Some(Value::String(affix)) = extract_literal(&args[1]) else {
                return Ok(None);
            };
            let Some((seg_col, _)) = source.column_meta(col) else {
                return Ok(None);
            };
            let Some(ColumnPayloadIndex::InvertedBytes {
                keys,
                offsets,
                blobs,
                nulls,
            }) = source.payload_index(seg_col)?
            else {
                return Ok(None);
            };
            let p = affix.as_ref();
            if is_ends_with {
                if p.is_empty() {
                    let mut out = all_docs(source.row_count());
                    out -= nulls;
                    return Ok(Some(out));
                }
                let mut parts = Vec::new();
                for (i, k) in keys.iter().enumerate() {
                    if k.ends_with(p) {
                        parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, i));
                    }
                }
                Ok(Some(union_bitmaps(parts)))
            } else {
                let (lo, hi) = if p.is_empty() {
                    (0, keys.len())
                } else {
                    let start = keys.partition_point(|k| k.as_slice() < p);
                    let end = start + keys[start..].partition_point(|k| k.starts_with(p));
                    (start, end)
                };
                Ok(Some(union_index_range_smart(
                    source.row_count(),
                    nulls,
                    offsets,
                    blobs,
                    keys.len(),
                    lo,
                    hi,
                )))
            }
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel.signature().is_some_and(|(name, _, _)| {
                    matches!(
                        name,
                        "array_contains" | "array_contains_any" | "array_contains_all"
                    )
                }) =>
        {
            let Some((name, _, _)) = kernel.signature() else {
                return Ok(None);
            };
            let Some(col) = extract_column(&args[0]) else {
                return Ok(None);
            };
            let Some((seg_col, meta)) = source.column_meta(col) else {
                return Ok(None);
            };
            if meta.data_type.is_nullable() {
                return Ok(None);
            }
            let DataType::Array(elem_ty) = meta.data_type.remove_low_cardinality() else {
                return Ok(None);
            };
            if elem_ty.is_nullable() {
                return Ok(None);
            }
            let Some(pidx) = source.payload_index(seg_col)? else {
                return Ok(None);
            };
            eval_array_membership(source.row_count(), pidx, name, &args[1], restrict)
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel
                    .signature()
                    .is_some_and(|(name, _, _)| name == "map_contains_key") =>
        {
            let Some(col) = extract_column(&args[0]) else {
                return Ok(None);
            };
            let Some(Value::String(k)) = extract_literal(&args[1]) else {
                return Ok(None);
            };
            let Some((seg_col, meta)) = source.column_meta(col) else {
                return Ok(None);
            };
            if !is_indexable_string_map(&meta.data_type) {
                return Ok(None);
            }
            let Some(ColumnPayloadIndex::InvertedBytes {
                keys,
                offsets,
                blobs,
                ..
            }) = source.payload_index(seg_col)?
            else {
                return Ok(None);
            };
            let pkey = encode_map_presence_key(k.as_ref());
            let bm = match keys.binary_search_by(|item| item.as_slice().cmp(pkey.as_slice())) {
                Ok(idx) => ColumnPayloadIndex::decode_blob(offsets, blobs, idx),
                Err(_) => RoaringBitmap::new(),
            };
            Ok(Some(bm))
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 1
                && kernel
                    .signature()
                    .is_some_and(|(name, _, _)| matches!(name, "is_empty" | "is_not_empty")) =>
        {
            let Some((fn_name, _, _)) = kernel.signature() else {
                return Ok(None);
            };
            let want_empty = fn_name == "is_empty";
            let Some(col) = extract_column(&args[0]) else {
                return Ok(None);
            };
            let op = if want_empty {
                ComparisonOp::Equals
            } else {
                ComparisonOp::NotEquals
            };
            eval_array_len_compare(source, col, op, &Value::UInt64(0), restrict)
        }
        EvalExpr::Func { .. } => {
            if let Some((kernel, lon_col, lat_col, bbox, poly_args)) =
                extract_point_in_polygon_call(expr)
            {
                eval_point_in_polygon(source, kernel, lon_col, lat_col, bbox, &poly_args, restrict)
            } else {
                Ok(None)
            }
        }
        _ => Ok(None),
    }
}

fn eval_compare(
    source: &dyn SegmentFilterSource,
    op: ComparisonOp,
    left: &EvalExpr,
    right: &EvalExpr,
    rhs_ty: &DataType,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    let Some(rhs) = extract_literal(right) else {
        return Ok(None);
    };
    if matches!(rhs, Value::Null) {
        return Ok(Some(RoaringBitmap::new()));
    }
    if let Some(col) = extract_column(left) {
        let Some((_, meta)) = source.column_meta(col) else {
            return Ok(None);
        };
        if !types_share_raw_order(&meta.data_type, rhs_ty) {
            return Ok(None);
        }
        return eval_col_compare(source, col, op, rhs, restrict);
    }
    if let Some((col, is_upper)) = extract_case_folded_column(left)
        && matches!(op, ComparisonOp::Equals | ComparisonOp::NotEquals)
        && is_plain_string(rhs_ty)
        && let Value::String(target) = rhs
    {
        let Some((seg_col, meta)) = source.column_meta(col) else {
            return Ok(None);
        };
        if !matches!(
            meta.data_type.remove_nullable().remove_low_cardinality(),
            DataType::String
        ) {
            return Ok(None);
        }
        let Some(ColumnPayloadIndex::InvertedBytes {
            keys,
            offsets,
            blobs,
            nulls,
        }) = source.payload_index(seg_col)?
        else {
            return Ok(None);
        };
        let mut parts = Vec::new();
        for (i, k) in keys.iter().enumerate() {
            if eq_ascii_folded(k, target.as_ref(), is_upper) {
                parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, i));
            }
        }
        let eq_bm = union_bitmaps(parts);
        if op == ComparisonOp::Equals {
            return Ok(Some(eq_bm));
        }
        let mut out = match restrict {
            Some(r) => r.clone(),
            None => all_docs(source.row_count()),
        };
        out -= nulls;
        out -= eq_bm;
        return Ok(Some(out));
    }
    if let Some((col, needle, ci)) = extract_position_call(left)
        && is_plain_integer_type(rhs_ty)
        && let Some(want_present) = position_cmp_is_presence(op, rhs)
    {
        let Some((seg_col, meta)) = source.column_meta(col) else {
            return Ok(None);
        };
        if !matches!(
            meta.data_type.remove_nullable().remove_low_cardinality(),
            DataType::String
        ) {
            return Ok(None);
        }
        let Some(ColumnPayloadIndex::InvertedBytes {
            keys,
            offsets,
            blobs,
            nulls,
        }) = source.payload_index(seg_col)?
        else {
            return Ok(None);
        };
        let matched = if needle.is_empty() {
            let mut all = all_docs(source.row_count());
            all -= nulls;
            all
        } else {
            let mut parts = Vec::new();
            for (i, k) in keys.iter().enumerate() {
                if contains_bytes(k, needle, ci) {
                    parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, i));
                }
            }
            union_bitmaps(parts)
        };
        if want_present {
            return Ok(Some(matched));
        }
        let mut out = match restrict {
            Some(r) => r.clone(),
            None => all_docs(source.row_count()),
        };
        out -= nulls;
        out -= matched;
        return Ok(Some(out));
    }
    if let Some((col, map_key)) = extract_map_subscript(left)
        && matches!(op, ComparisonOp::Equals | ComparisonOp::NotEquals)
        && is_plain_string(rhs_ty)
        && let Value::String(target) = rhs
    {
        let Some((seg_col, meta)) = source.column_meta(col) else {
            return Ok(None);
        };
        if !is_indexable_string_map(&meta.data_type) {
            return Ok(None);
        }
        let Some(ColumnPayloadIndex::InvertedBytes {
            keys,
            offsets,
            blobs,
            ..
        }) = source.payload_index(seg_col)?
        else {
            return Ok(None);
        };
        let eq_bm = lookup_map_kv_bitmap(
            source.row_count(),
            keys,
            offsets,
            blobs,
            map_key,
            target.as_ref(),
        );
        if op == ComparisonOp::Equals {
            return Ok(Some(eq_bm));
        }
        let mut out = match restrict {
            Some(r) => r.clone(),
            None => all_docs(source.row_count()),
        };
        out -= eq_bm;
        return Ok(Some(out));
    }
    if let Some((col, path, kind)) = extract_json_subcolumn_for_source(source, left) {
        if !json_rhs_type_ok(kind, rhs_ty) {
            return Ok(None);
        }
        return eval_json_subcolumn_compare(source, col, path, kind, op, rhs);
    }
    if let Some((kernel, lon_col, lat_col, q_lon, q_lat, q_lon_val, q_lat_val, swapped)) =
        extract_geo_distance_call(left)
        && matches!(op, ComparisonOp::Less | ComparisonOp::LessOrEquals)
        && is_plain_float_or_int(rhs_ty)
        && let Some(radius) = value_to_f64(rhs)
        && radius.is_finite()
    {
        return eval_geo_radius_compare(
            source, kernel, lon_col, lat_col, q_lon, q_lat, q_lon_val, q_lat_val, swapped, op,
            radius, restrict,
        );
    }
    if let Some((col, arith_op, divisor)) = extract_col_modulo_or_bitand(left)
        && is_plain_integer_type(rhs_ty)
        && let Some(target) = value_to_i128(rhs)
    {
        return eval_col_arith_compare(source, col, arith_op, divisor, op, target);
    }
    if let Some(col) = extract_array_length_call(left) {
        if !is_plain_integer_type(rhs_ty) {
            return Ok(None);
        }
        return eval_array_len_compare(source, col, op, rhs, restrict);
    }
    if is_plain_integer_type(rhs_ty)
        && let Some(target) = value_to_i128(rhs)
        && let Some(terms) = extract_bool_sum_terms(left)
    {
        return eval_bool_sum_compare(source, &terms, op, target, restrict);
    }
    Ok(None)
}

fn expr_may_be_nullable(source: &dyn SegmentFilterSource, expr: &EvalExpr) -> bool {
    match expr {
        EvalExpr::Column(c) => source
            .column_meta(*c)
            .is_none_or(|(_, m)| m.data_type.is_nullable()),
        EvalExpr::Literal(Value::Null) => true,
        EvalExpr::Literal(_) | EvalExpr::IsNull(_) | EvalExpr::NotNull(_) => false,
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel.signature().is_some_and(|(name, _, _)| {
                    matches!(
                        name,
                        "array_contains"
                            | "array_contains_any"
                            | "array_contains_all"
                            | "map_contains_key"
                    )
                }) =>
        {
            false
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 1
                && kernel.signature().is_some_and(|(name, _, _)| {
                    matches!(name, "is_empty" | "is_not_empty" | "length")
                }) =>
        {
            extract_column(&args[0]).is_none_or(|c| {
                source
                    .column_meta(c)
                    .is_none_or(|(_, m)| m.data_type.is_nullable())
            })
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel
                    .signature()
                    .is_some_and(|(name, _, _)| matches!(name, "starts_with" | "ends_with")) =>
        {
            expr_may_be_nullable(source, &args[0]) || expr_may_be_nullable(source, &args[1])
        }
        EvalExpr::Func { .. } => {
            if let Some((_, lon_col, lat_col, _, _)) = extract_point_in_polygon_call(expr) {
                source
                    .column_meta(lon_col)
                    .is_none_or(|(_, m)| m.data_type.is_nullable())
                    || source
                        .column_meta(lat_col)
                        .is_none_or(|(_, m)| m.data_type.is_nullable())
            } else if let Some((c, _)) = extract_case_folded_column(expr) {
                source
                    .column_meta(c)
                    .is_none_or(|(_, m)| m.data_type.is_nullable())
            } else if let Some((c, _, _)) = extract_position_call(expr) {
                source
                    .column_meta(c)
                    .is_none_or(|(_, m)| m.data_type.is_nullable())
            } else if let Some((_, lon_col, lat_col, _, _, _, _, _)) =
                extract_geo_distance_call(expr)
            {
                source
                    .column_meta(lon_col)
                    .is_none_or(|(_, m)| m.data_type.is_nullable())
                    || source
                        .column_meta(lat_col)
                        .is_none_or(|(_, m)| m.data_type.is_nullable())
            } else if let Some((c, _)) = extract_map_subscript(expr) {
                !source
                    .column_meta(c)
                    .is_some_and(|(_, m)| is_indexable_string_map(&m.data_type))
            } else {
                true
            }
        }
        EvalExpr::And(a, b) | EvalExpr::Or(a, b) => {
            expr_may_be_nullable(source, a) || expr_may_be_nullable(source, b)
        }
        EvalExpr::Compare { left, right, .. } | EvalExpr::Arith { left, right, .. } => {
            expr_may_be_nullable(source, left) || expr_may_be_nullable(source, right)
        }
        EvalExpr::Between {
            subject, low, high, ..
        } => {
            expr_may_be_nullable(source, subject)
                || expr_may_be_nullable(source, low)
                || expr_may_be_nullable(source, high)
        }
        EvalExpr::InList { subject, .. } => expr_may_be_nullable(source, subject),
        _ => true,
    }
}

fn is_boolean_predicate_expr(expr: &EvalExpr) -> bool {
    match expr {
        EvalExpr::Compare { .. }
        | EvalExpr::Between { .. }
        | EvalExpr::InList { .. }
        | EvalExpr::Like { .. }
        | EvalExpr::And(_, _)
        | EvalExpr::Or(_, _)
        | EvalExpr::Logic { .. }
        | EvalExpr::IsNull(_)
        | EvalExpr::NotNull(_) => true,
        EvalExpr::Func { kernel, .. } => kernel.signature().is_some_and(|(name, _, _)| {
            matches!(
                name,
                "array_contains"
                    | "array_contains_any"
                    | "array_contains_all"
                    | "map_contains_key"
                    | "starts_with"
                    | "ends_with"
                    | "is_empty"
                    | "is_not_empty"
                    | "point_in_polygon"
            )
        }),
        _ => false,
    }
}

fn unwrap_int_cast(mut expr: &EvalExpr) -> &EvalExpr {
    loop {
        match expr {
            EvalExpr::Cast {
                caster, operand, ..
            } if is_integer_like(caster.result_type().remove_nullable()) => {
                expr = operand;
            }
            EvalExpr::Func { kernel, args, .. }
                if args.len() == 1
                    && kernel.signature().is_some_and(|(name, _, _)| {
                        matches!(
                            name,
                            "to_uint8" | "to_uint16" | "to_uint32" | "to_uint64" | "to_int64"
                        )
                    }) =>
            {
                expr = &args[0];
            }
            _ => return expr,
        }
    }
}

fn collect_bool_sum_terms<'a>(expr: &'a EvalExpr, out: &mut Vec<&'a EvalExpr>) -> bool {
    let inner = unwrap_int_cast(expr);
    if let EvalExpr::Arith {
        op: ArithmeticOp::Plus,
        left,
        right,
        ..
    } = inner
    {
        return collect_bool_sum_terms(left, out) && collect_bool_sum_terms(right, out);
    }
    if is_boolean_predicate_expr(inner) {
        out.push(inner);
        return true;
    }
    false
}

/**
 * Match a Qdrant `min_should`-style sum of 2..=32 boolean predicates:
 * `(CAST(c1 AS UInt8) + CAST(c2 AS UInt8) + ... + CAST(cN AS UInt8))`.
 */
pub(super) fn extract_bool_sum_terms(expr: &EvalExpr) -> Option<Vec<&EvalExpr>> {
    let inner = unwrap_int_cast(expr);
    if !matches!(
        inner,
        EvalExpr::Arith {
            op: ArithmeticOp::Plus,
            ..
        }
    ) {
        return None;
    }
    let mut terms = Vec::new();
    if collect_bool_sum_terms(inner, &mut terms) && terms.len() >= 2 && terms.len() <= 32 {
        Some(terms)
    } else {
        None
    }
}

/** Exact `O(n * k)` threshold bitmap: docs matching at least `k` of `bitmaps`. */
pub(super) fn at_least_k_bitmaps(bitmaps: &[RoaringBitmap], k: usize) -> RoaringBitmap {
    if k == 0 || k > bitmaps.len() {
        return RoaringBitmap::new();
    }
    let mut at_least: Vec<RoaringBitmap> = (0..k).map(|_| RoaringBitmap::new()).collect();
    for bm in bitmaps {
        for j in (1..k).rev() {
            let promoted = &at_least[j - 1] & bm;
            at_least[j] |= promoted;
        }
        at_least[0] |= bm;
    }
    at_least.pop().unwrap_or_default()
}

fn eval_bool_sum_compare(
    source: &dyn SegmentFilterSource,
    terms: &[&EvalExpr],
    op: ComparisonOp,
    target: i128,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    for &t in terms {
        if expr_may_be_nullable(source, t) {
            return Ok(None);
        }
    }
    let mut bms = Vec::with_capacity(terms.len());
    for &t in terms {
        let Some(mut bm) = eval_filter_with_restrict(source, t, restrict)? else {
            return Ok(None);
        };
        if let Some(r) = restrict {
            bm &= r;
        }
        bms.push(bm);
    }
    let base = || match restrict {
        Some(r) => r.clone(),
        None => all_docs(source.row_count()),
    };
    let n = bms.len() as i128;
    let at_least = |k: i128| -> RoaringBitmap {
        if k <= 0 {
            base()
        } else if k > n {
            RoaringBitmap::new()
        } else {
            at_least_k_bitmaps(&bms, k as usize)
        }
    };
    let out = match op {
        ComparisonOp::GreaterOrEquals => at_least(target),
        ComparisonOp::Greater => at_least(target + 1),
        ComparisonOp::Less => {
            let mut b = base();
            b -= at_least(target);
            b
        }
        ComparisonOp::LessOrEquals => {
            let mut b = base();
            b -= at_least(target + 1);
            b
        }
        ComparisonOp::Equals => {
            if target < 0 || target > n {
                RoaringBitmap::new()
            } else {
                let mut hi = at_least(target);
                hi -= at_least(target + 1);
                hi
            }
        }
        ComparisonOp::NotEquals => {
            if target < 0 || target > n {
                base()
            } else {
                let mut eq = at_least(target);
                eq -= at_least(target + 1);
                let mut b = base();
                b -= eq;
                b
            }
        }
    };
    Ok(Some(out))
}
