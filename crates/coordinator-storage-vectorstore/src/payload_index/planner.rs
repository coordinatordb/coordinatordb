/*!
 * Zero-I/O query-planning checks determining whether a filter [`EvalExpr`] can be evaluated
 * inline against segment payload indexes on worker threads.
 */

use coordinator_expr::{EvalExpr, LikeKind};
use coordinator_types::{ArithmeticOp, ComparisonOp, DataType, LogicalOp, Value};

use super::ColumnPayloadIndex;
use super::array::{extract_array_length_call, extract_literal_array, is_indexable_array};
use super::eval::extract_bool_sum_terms;
use super::geo::{extract_geo_distance_call, extract_point_in_polygon_call, pidx_float_bounds};
use super::helpers::{
    extract_case_folded_column, extract_col_modulo_or_bitand, extract_column, extract_literal,
    extract_position_call, flip_op, is_binary_compare, is_float_like, is_integer_like,
    is_plain_float_or_int, is_plain_integer_type, is_plain_string, position_cmp_is_presence,
    types_share_raw_order, value_to_f64, value_to_i128, value_to_index_key,
};
use super::json_map::{
    JsonLeafKind, extract_json_subcolumn_for_table, extract_map_subscript, is_indexable_string_map,
    json_rhs_type_ok,
};

/**
 * Zero-I/O check whether `expr` can be evaluated inline against `segments` (using only
 * already-loaded `SegmentMeta`), allowing `SearchMorsels` to run per-segment bitmap
 * evaluation in parallel on worker threads instead of sequentially on the coordinator.
 */
pub fn can_evaluate_filter_inline(
    table: &coordinator_catalog::TableDef,
    segments: &[std::sync::Arc<crate::segment::Segment>],
    expr: &EvalExpr,
) -> bool {
    if segments.is_empty() {
        return true;
    }
    let col_indexed_in_all = |table_col: usize, need_non_null: bool| -> bool {
        let Some(col_def) = table.columns.get(table_col) else {
            return false;
        };
        if need_non_null && col_def.data_type.is_nullable() {
            return false;
        }
        segments.iter().all(|seg| {
            seg.meta
                .columns
                .iter()
                .position(|c| c.name == col_def.name && c.data_type == col_def.data_type)
                .is_some_and(|seg_col| seg.meta.payload_index_cols.contains(&seg_col))
        })
    };
    let col_supports_ordered_str = |table_col: usize| -> bool {
        let Some(col_def) = table.columns.get(table_col) else {
            return false;
        };
        if !matches!(
            col_def.data_type.remove_nullable().remove_low_cardinality(),
            DataType::String | DataType::Uuid
        ) {
            return true;
        }
        segments.iter().all(|seg| {
            seg.meta
                .columns
                .iter()
                .position(|c| c.name == col_def.name && c.data_type == col_def.data_type)
                .is_some_and(|seg_col| {
                    matches!(
                        seg.load_payload_index(seg_col),
                        Ok(Some(ColumnPayloadIndex::InvertedBytes { .. }))
                    )
                })
        })
    };
    let col_supports_numeric_scan = |table_col: usize| -> bool {
        let Some(col_def) = table.columns.get(table_col) else {
            return false;
        };
        let inner = col_def.data_type.remove_nullable().remove_low_cardinality();
        if !col_def.data_type.is_nullable() || (!is_integer_like(inner) && !is_float_like(inner)) {
            return true;
        }
        segments.iter().all(|seg| {
            seg.meta
                .columns
                .iter()
                .position(|c| c.name == col_def.name && c.data_type == col_def.data_type)
                .is_some_and(|seg_col| {
                    matches!(
                        seg.meta.columns[seg_col].kind,
                        crate::codec::ColumnStorageKind::Fixed { .. }
                    ) || matches!(
                        seg.load_payload_index(seg_col),
                        Ok(Some(ColumnPayloadIndex::InvertedInt { .. }))
                    )
                })
        })
    };
    let can_compare =
        |op: ComparisonOp, left: &EvalExpr, right: &EvalExpr, rhs_ty: &DataType| -> bool {
            let Some(rhs) = extract_literal(right) else {
                return false;
            };
            if matches!(rhs, Value::Null) {
                return true;
            }
            if let Some(col) = extract_column(left) {
                let ordered_ok = matches!(op, ComparisonOp::Equals | ComparisonOp::NotEquals)
                    || col_supports_ordered_str(col);
                return col_indexed_in_all(col, false)
                    && col_supports_numeric_scan(col)
                    && ordered_ok
                    && table.columns.get(col).is_some_and(|c| {
                        if !types_share_raw_order(&c.data_type, rhs_ty) {
                            return false;
                        }
                        let inner = c.data_type.remove_nullable().remove_low_cardinality();
                        if is_float_like(inner) {
                            value_to_f64(rhs).is_some()
                        } else {
                            value_to_index_key(rhs, &c.data_type).is_some()
                        }
                    });
            }
            if let Some((col, _)) = extract_case_folded_column(left) {
                return matches!(op, ComparisonOp::Equals | ComparisonOp::NotEquals)
                    && is_plain_string(rhs_ty)
                    && col_indexed_in_all(col, false)
                    && col_supports_ordered_str(col)
                    && matches!(rhs, Value::String(_))
                    && table.columns.get(col).is_some_and(|c| {
                        matches!(
                            c.data_type.remove_nullable().remove_low_cardinality(),
                            DataType::String
                        )
                    });
            }
            if let Some((col, _, _)) = extract_position_call(left) {
                return matches!(
                    op,
                    ComparisonOp::Equals
                        | ComparisonOp::NotEquals
                        | ComparisonOp::Greater
                        | ComparisonOp::GreaterOrEquals
                        | ComparisonOp::Less
                        | ComparisonOp::LessOrEquals
                ) && is_plain_integer_type(rhs_ty)
                    && position_cmp_is_presence(op, rhs).is_some()
                    && col_indexed_in_all(col, false)
                    && col_supports_ordered_str(col)
                    && table.columns.get(col).is_some_and(|c| {
                        matches!(
                            c.data_type.remove_nullable().remove_low_cardinality(),
                            DataType::String
                        )
                    });
            }
            if let Some((col, _)) = extract_map_subscript(left) {
                return matches!(op, ComparisonOp::Equals | ComparisonOp::NotEquals)
                    && is_plain_string(rhs_ty)
                    && col_indexed_in_all(col, false)
                    && matches!(rhs, Value::String(_))
                    && table
                        .columns
                        .get(col)
                        .is_some_and(|c| is_indexable_string_map(&c.data_type));
            }
            if let Some((col, _, kind)) = extract_json_subcolumn_for_table(table, left) {
                let rhs_ok = json_rhs_type_ok(kind, rhs_ty)
                    && match kind {
                        JsonLeafKind::String => matches!(rhs, Value::String(_)),
                        JsonLeafKind::Int64 => value_to_i128(rhs)
                            .and_then(|n| i64::try_from(n).ok())
                            .is_some(),
                        JsonLeafKind::Bool => {
                            matches!(op, ComparisonOp::Equals | ComparisonOp::NotEquals)
                                && value_to_i128(rhs).is_some()
                        }
                    };
                return col_indexed_in_all(col, false) && rhs_ok;
            }
            if let Some((_, lon_col, lat_col, _, _, _, _, _)) = extract_geo_distance_call(left) {
                let bounds_valid = |col: usize, lo: f64, hi: f64| -> bool {
                    let Some(col_def) = table.columns.get(col) else {
                        return false;
                    };
                    segments.iter().all(|seg| {
                        seg.meta
                            .columns
                            .iter()
                            .position(|c| {
                                c.name == col_def.name && c.data_type == col_def.data_type
                            })
                            .and_then(|seg_col| seg.load_payload_index(seg_col).ok().flatten())
                            .and_then(pidx_float_bounds)
                            .is_some_and(|(min_v, max_v)| min_v >= lo && max_v <= hi)
                    })
                };
                return matches!(op, ComparisonOp::Less | ComparisonOp::LessOrEquals)
                    && is_plain_float_or_int(rhs_ty)
                    && value_to_f64(rhs).is_some_and(f64::is_finite)
                    && col_indexed_in_all(lon_col, true)
                    && col_indexed_in_all(lat_col, true)
                    && table.columns.get(lon_col).is_some_and(|c| {
                        is_float_like(c.data_type.remove_nullable().remove_low_cardinality())
                    })
                    && table.columns.get(lat_col).is_some_and(|c| {
                        is_float_like(c.data_type.remove_nullable().remove_low_cardinality())
                    })
                    && bounds_valid(lon_col, -180.0, 180.0)
                    && bounds_valid(lat_col, -90.0, 90.0);
            }
            if let Some(col) = extract_array_length_call(left) {
                return col_indexed_in_all(col, true)
                    && is_plain_integer_type(rhs_ty)
                    && value_to_i128(rhs).is_some()
                    && table
                        .columns
                        .get(col)
                        .is_some_and(|c| is_indexable_array(&c.data_type));
            }
            if is_plain_integer_type(rhs_ty)
                && value_to_i128(rhs).is_some()
                && let Some(terms) = extract_bool_sum_terms(left)
                && terms.iter().all(|t| {
                    !table_expr_nullable(table, t) && can_evaluate_filter_inline(table, segments, t)
                })
            {
                return true;
            }
            if let Some((col, op, rhs_arith)) = extract_col_modulo_or_bitand(left) {
                if op == ArithmeticOp::Modulo && rhs_arith == 0 {
                    return false;
                }
                return col_indexed_in_all(col, true)
                    && is_plain_integer_type(rhs_ty)
                    && value_to_i128(rhs).is_some()
                    && table
                        .columns
                        .get(col)
                        .is_some_and(|c| is_plain_integer_type(&c.data_type));
            }
            false
        };
    match expr {
        EvalExpr::Literal(_) => true,
        EvalExpr::Column(c) => {
            col_indexed_in_all(*c, false)
                && col_supports_numeric_scan(*c)
                && table.columns.get(*c).is_some_and(|cd| {
                    is_integer_like(cd.data_type.remove_nullable().remove_low_cardinality())
                })
        }
        EvalExpr::And(a, b) | EvalExpr::Or(a, b) => {
            can_evaluate_filter_inline(table, segments, a)
                && can_evaluate_filter_inline(table, segments, b)
        }
        EvalExpr::Logic {
            op: LogicalOp::Not,
            args,
            ..
        } if args.len() == 1 => {
            !table_expr_nullable(table, &args[0])
                && can_evaluate_filter_inline(table, segments, &args[0])
        }
        EvalExpr::IsNull(inner) | EvalExpr::NotNull(inner) => {
            extract_column(inner).is_some_and(|c| {
                table
                    .columns
                    .get(c)
                    .is_some_and(|cd| !cd.data_type.is_nullable())
                    || col_indexed_in_all(c, false)
            }) || extract_json_subcolumn_for_table(table, inner)
                .is_some_and(|(c, _, _)| col_indexed_in_all(c, false))
        }
        EvalExpr::Subcolumn { .. } => extract_json_subcolumn_for_table(table, expr)
            .is_some_and(|(c, _, kind)| kind == JsonLeafKind::Bool && col_indexed_in_all(c, false)),
        EvalExpr::Compare {
            op,
            null_safe,
            call,
            left,
            right,
        } => {
            if *null_safe || !is_binary_compare(call) {
                return false;
            }
            let arg_types = call.arg_types();
            if arg_types.len() != 2 {
                return false;
            }
            can_compare(*op, left, right, &arg_types[1])
                || can_compare(flip_op(*op), right, left, &arg_types[0])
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
                return false;
            }
            let (Some(low_ty), Some(high_ty)) = (ge.arg_types().get(1), le.arg_types().get(1))
            else {
                return false;
            };
            let (Some(lo_val), Some(hi_val)) = (extract_literal(low), extract_literal(high)) else {
                return false;
            };
            if *negated && (matches!(lo_val, Value::Null) || matches!(hi_val, Value::Null)) {
                return false;
            }
            if matches!(lo_val, Value::Null) || matches!(hi_val, Value::Null) {
                return true;
            }
            extract_column(subject).is_some_and(|c| {
                col_indexed_in_all(c, *negated)
                    && col_supports_numeric_scan(c)
                    && col_supports_ordered_str(c)
                    && table.columns.get(c).is_some_and(|cd| {
                        let inner = cd.data_type.remove_nullable().remove_low_cardinality();
                        if matches!(
                            inner,
                            DataType::Array(_) | DataType::Map(_) | DataType::Json(_)
                        ) {
                            return false;
                        }
                        if !types_share_raw_order(&cd.data_type, low_ty)
                            || !types_share_raw_order(&cd.data_type, high_ty)
                        {
                            return false;
                        }
                        if is_float_like(inner) {
                            value_to_f64(lo_val).is_some() && value_to_f64(hi_val).is_some()
                        } else {
                            value_to_index_key(lo_val, &cd.data_type).is_some()
                                && value_to_index_key(hi_val, &cd.data_type).is_some()
                        }
                    })
            }) || extract_array_length_call(subject).is_some_and(|c| {
                col_indexed_in_all(c, true)
                    && is_plain_integer_type(low_ty)
                    && is_plain_integer_type(high_ty)
                    && table
                        .columns
                        .get(c)
                        .is_some_and(|cd| is_indexable_array(&cd.data_type))
                    && value_to_i128(lo_val).is_some()
                    && value_to_i128(hi_val).is_some()
            }) || (!*negated
                && extract_json_subcolumn_for_table(table, subject).is_some_and(|(c, _, kind)| {
                    col_indexed_in_all(c, false)
                        && json_rhs_type_ok(kind, low_ty)
                        && json_rhs_type_ok(kind, high_ty)
                        && match kind {
                            JsonLeafKind::String => {
                                matches!(lo_val, Value::String(_))
                                    && matches!(hi_val, Value::String(_))
                            }
                            JsonLeafKind::Int64 => {
                                value_to_i128(lo_val)
                                    .and_then(|n| i64::try_from(n).ok())
                                    .is_some()
                                    && value_to_i128(hi_val)
                                        .and_then(|n| i64::try_from(n).ok())
                                        .is_some()
                            }
                            JsonLeafKind::Bool => false,
                        }
                }))
        }
        EvalExpr::InList {
            negated,
            subject,
            set,
            items,
            ..
        } => {
            items.is_empty()
                && set.collation.is_binary()
                && (extract_column(subject).is_some_and(|c| {
                    col_indexed_in_all(c, *negated)
                        && table.columns.get(c).is_some_and(|cd| {
                            let inner = cd.data_type.remove_nullable().remove_low_cardinality();
                            !matches!(
                                inner,
                                DataType::Array(_) | DataType::Map(_) | DataType::Json(_)
                            ) && types_share_raw_order(&cd.data_type, &set.ty)
                                && (!is_float_like(inner)
                                    || set.values.iter().all(|v| value_to_f64(v).is_some()))
                        })
                }) || extract_map_subscript(subject).is_some_and(|(c, _)| {
                    col_indexed_in_all(c, false)
                        && is_plain_string(&set.ty)
                        && table
                            .columns
                            .get(c)
                            .is_some_and(|cd| is_indexable_string_map(&cd.data_type))
                }) || extract_array_length_call(subject).is_some_and(|c| {
                    col_indexed_in_all(c, true)
                        && is_plain_integer_type(&set.ty)
                        && table
                            .columns
                            .get(c)
                            .is_some_and(|cd| is_indexable_array(&cd.data_type))
                }) || extract_json_subcolumn_for_table(table, subject).is_some_and(
                    |(c, _, kind)| col_indexed_in_all(c, false) && json_rhs_type_ok(kind, &set.ty),
                ) || extract_case_folded_column(subject).is_some_and(|(c, _)| {
                    col_indexed_in_all(c, *negated)
                        && col_supports_ordered_str(c)
                        && is_plain_string(&set.ty)
                        && table.columns.get(c).is_some_and(|cd| {
                            matches!(
                                cd.data_type.remove_nullable().remove_low_cardinality(),
                                DataType::String
                            )
                        })
                }))
        }
        EvalExpr::Like {
            prepared: Some(_),
            kind: LikeKind::Like,
            subject,
            pattern,
            escape: None,
            ..
        } => {
            extract_column(subject)
                .or_else(|| extract_case_folded_column(subject).map(|(c, _)| c))
                .is_some_and(|c| {
                    col_indexed_in_all(c, false)
                        && table.columns.get(c).is_some_and(|cd| {
                            matches!(
                                cd.data_type.remove_nullable().remove_low_cardinality(),
                                DataType::String
                            )
                        })
                        && col_supports_ordered_str(c)
                })
                && matches!(extract_literal(pattern), Some(Value::String(_)))
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel
                    .signature()
                    .is_some_and(|(name, _, _)| matches!(name, "starts_with" | "ends_with")) =>
        {
            extract_column(&args[0]).is_some_and(|c| {
                col_indexed_in_all(c, false)
                    && table.columns.get(c).is_some_and(|cd| {
                        matches!(
                            cd.data_type.remove_nullable().remove_low_cardinality(),
                            DataType::String
                        )
                    })
                    && col_supports_ordered_str(c)
            }) && matches!(extract_literal(&args[1]), Some(Value::String(_)))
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
            let name = kernel.signature().unwrap().0;
            let Some(c) = extract_column(&args[0]) else {
                return false;
            };
            if !col_indexed_in_all(c, false) {
                return false;
            }
            let Some(cd) = table.columns.get(c) else {
                return false;
            };
            if cd.data_type.is_nullable() {
                return false;
            }
            let DataType::Array(elem_ty) = cd.data_type.remove_low_cardinality() else {
                return false;
            };
            if elem_ty.is_nullable() {
                return false;
            }
            let elem_inner = elem_ty.remove_low_cardinality();
            let elem_is_int = is_integer_like(elem_inner);
            let elem_is_str = matches!(elem_inner, DataType::String);
            if !elem_is_int && !elem_is_str {
                return false;
            }
            let val_ok = |v: &Value| -> bool {
                if elem_is_str {
                    matches!(v, Value::String(_))
                } else {
                    value_to_i128(v).is_some()
                }
            };
            if name == "array_contains" {
                extract_literal(&args[1]).is_some_and(|v| matches!(v, Value::Null) || val_ok(v))
            } else {
                extract_literal_array(&args[1]).is_some_and(|vals| vals.iter().all(|v| val_ok(v)))
            }
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel
                    .signature()
                    .is_some_and(|(name, _, _)| name == "map_contains_key") =>
        {
            extract_column(&args[0]).is_some_and(|c| {
                col_indexed_in_all(c, false)
                    && table
                        .columns
                        .get(c)
                        .is_some_and(|cd| is_indexable_string_map(&cd.data_type))
            }) && matches!(extract_literal(&args[1]), Some(Value::String(_)))
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 1
                && kernel
                    .signature()
                    .is_some_and(|(name, _, _)| matches!(name, "is_empty" | "is_not_empty")) =>
        {
            extract_column(&args[0]).is_some_and(|c| {
                col_indexed_in_all(c, true)
                    && table
                        .columns
                        .get(c)
                        .is_some_and(|cd| is_indexable_array(&cd.data_type))
            })
        }
        EvalExpr::Func { .. } if extract_point_in_polygon_call(expr).is_some() => {
            let (_, lon_col, lat_col, _, _) = extract_point_in_polygon_call(expr).unwrap();
            col_indexed_in_all(lon_col, true)
                && col_indexed_in_all(lat_col, true)
                && table.columns.get(lon_col).is_some_and(|c| {
                    is_float_like(c.data_type.remove_nullable().remove_low_cardinality())
                })
                && table.columns.get(lat_col).is_some_and(|c| {
                    is_float_like(c.data_type.remove_nullable().remove_low_cardinality())
                })
        }
        _ => false,
    }
}

fn table_expr_nullable(table: &coordinator_catalog::TableDef, expr: &EvalExpr) -> bool {
    match expr {
        EvalExpr::Column(c) => table
            .columns
            .get(*c)
            .is_none_or(|cd| cd.data_type.is_nullable()),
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
                table
                    .columns
                    .get(c)
                    .is_none_or(|cd| cd.data_type.is_nullable())
            })
        }
        EvalExpr::Func { .. } if extract_point_in_polygon_call(expr).is_some() => {
            let (_, lon_col, lat_col, _, _) = extract_point_in_polygon_call(expr).unwrap();
            table
                .columns
                .get(lon_col)
                .is_none_or(|cd| cd.data_type.is_nullable())
                || table
                    .columns
                    .get(lat_col)
                    .is_none_or(|cd| cd.data_type.is_nullable())
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel
                    .signature()
                    .is_some_and(|(name, _, _)| matches!(name, "starts_with" | "ends_with")) =>
        {
            table_expr_nullable(table, &args[0]) || table_expr_nullable(table, &args[1])
        }
        EvalExpr::Func { .. } if extract_case_folded_column(expr).is_some() => {
            let (c, _) = extract_case_folded_column(expr).unwrap();
            table
                .columns
                .get(c)
                .is_none_or(|cd| cd.data_type.is_nullable())
        }
        EvalExpr::Func { .. } if extract_position_call(expr).is_some() => {
            let (c, _, _) = extract_position_call(expr).unwrap();
            table
                .columns
                .get(c)
                .is_none_or(|cd| cd.data_type.is_nullable())
        }
        EvalExpr::Func { .. } if extract_geo_distance_call(expr).is_some() => {
            let (_, lon_col, lat_col, _, _, _, _, _) = extract_geo_distance_call(expr).unwrap();
            table
                .columns
                .get(lon_col)
                .is_none_or(|cd| cd.data_type.is_nullable())
                || table
                    .columns
                    .get(lat_col)
                    .is_none_or(|cd| cd.data_type.is_nullable())
        }
        EvalExpr::Func { .. } if extract_map_subscript(expr).is_some() => {
            let (c, _) = extract_map_subscript(expr).unwrap();
            !table
                .columns
                .get(c)
                .is_some_and(|cd| is_indexable_string_map(&cd.data_type))
        }
        EvalExpr::And(a, b) | EvalExpr::Or(a, b) => {
            table_expr_nullable(table, a) || table_expr_nullable(table, b)
        }
        EvalExpr::Compare { left, right, .. } | EvalExpr::Arith { left, right, .. } => {
            table_expr_nullable(table, left) || table_expr_nullable(table, right)
        }
        EvalExpr::Between {
            subject, low, high, ..
        } => {
            table_expr_nullable(table, subject)
                || table_expr_nullable(table, low)
                || table_expr_nullable(table, high)
        }
        EvalExpr::InList { subject, .. } => table_expr_nullable(table, subject),
        _ => true,
    }
}
