/*!
 * Pushdown SQL compiler for distributed base-table scans.
 *
 * Translates a planner [`ScanRequest`] (`columns`, `key_ranges`, and `prewhere`) into a
 * minimal, type-safe SQL `SELECT` dispatched to remote shards:
 * - Only physical columns actually needed by the query (plus any columns required to
 *   evaluate residual `prewhere` locally) are requested over the wire.
 * - Primary-key [`KeyRange`] bounds (including dynamic semi-join key probes from
 *   `BlockHashJoin`) are compiled into `WHERE` predicates so remote shards prune granules
 *   through their own sparse primary key and skipping indexes.
 * - Safe [`EvalExpr`] `prewhere` conjuncts are pushed into the remote `WHERE` clause; any
 *   conjunct that cannot be safely formatted to SQL is returned in `residual_prewhere` so
 *   the coordinator still enforces exact `prewhere` semantics locally.
 */

use std::sync::Arc;

use coordinator_catalog::TableDef;
use coordinator_expr::{EvalExpr, column_refs};
use coordinator_sql::quote_identifier;
use coordinator_storage::{KeyPrefix, KeyRange, RuntimeFilterBinding, ScanRequest};
use coordinator_types::{
    ArithmeticOp, ComparisonOp, DataType, LogicalOp, TextStyle, UnaryOp, Value, write_text,
};

/** Maximum number of key ranges compiled into a remote `WHERE` clause before falling back. */
const MAX_PUSHED_KEY_RANGES: usize = 2048;

/** Maximum number of literals in one pushed `IN (...)` predicate. */
const MAX_PUSHED_IN_LITERALS: usize = 2048;

/** Compiled remote shard scan plan derived from a [`ScanRequest`]. */
#[derive(Debug, Clone)]
pub(crate) struct RemoteScanPlan {
    /** Pushed-down SQL query executed on every remote shard (`HELLO_FLAG_LOCAL_ONLY`). */
    pub sql: String,
    /**
     * Table column indices corresponding 1-to-1 with the columns returned by `sql`.
     * Empty when `select_dummy_one` is `true` (e.g. `SELECT count()` with no needed columns).
     */
    pub projected_columns: Vec<usize>,
    /** `true` when `sql` selects a constant `1` solely to stream matching row counts. */
    pub select_dummy_one: bool,
    /**
     * Any `prewhere` conjuncts that were not pushed to SQL and MUST be evaluated locally on
     * incoming remote blocks via `coordinator_expr::eval_block_prewhere`.
     */
    pub residual_prewhere: Option<EvalExpr>,
    /**
     * Active compatible runtime filters applied locally on incoming remote blocks (in addition
     * to any `IN` / `MinMax` predicates pushed down into `sql`).
     */
    pub runtime_filters: Arc<[RuntimeFilterBinding]>,
    /** `true` when an already-ready runtime filter proves zero remote rows can match. */
    pub short_circuit_empty: bool,
}

/**
 * Compile a [`ScanRequest`] on `db_name.def` into a [`RemoteScanPlan`].
 *
 * Guarantees soundness: every row matching `request.key_ranges`, `request.prewhere`, and
 * `request.runtime_filters` is returned by the remote query (never false-negative pruned),
 * and any unpushed `prewhere` or Bloom/late runtime filter logic is enforced locally.
 */
pub(crate) fn compile_remote_scan(
    db_name: &str,
    def: &TableDef,
    request: &ScanRequest<'_>,
) -> RemoteScanPlan {
    let mut pushed_where: Vec<String> = Vec::new();
    let mut residual_conjuncts: Vec<EvalExpr> = Vec::new();
    let mut short_circuit_empty = false;

    // 1. Push down primary-key ranges (including dynamic join probe points/ranges).
    if !request.key_ranges.is_empty()
        && let Some(sorting) = def.storage.sorting_key.as_ref()
    {
        let pk_cols = &sorting.columns[..sorting.primary_len.min(sorting.columns.len())];
        if let Some(range_sql) = format_key_ranges_sql(def, pk_cols, request.key_ranges) {
            pushed_where.push(range_sql);
        }
    }

    // 2. Push down Ready runtime filter small sets (`IN`) or min/max envelopes (`>= AND <=`)
    //    and preserve compatible filters for local Bloom/late-ready enforcement.
    let mut runtime_filters = Vec::new();
    for rf in request.runtime_filters {
        if rf.filter.is_bypassed()
            || rf.column >= def.columns.len()
            || !def.stores_column(rf.column)
        {
            continue;
        }
        let col_ty = &def.columns[rf.column].data_type;
        if !rf.filter.is_compatible_with(col_ty) {
            continue;
        }
        if let Some(data) = rf.filter.data() {
            if data.is_empty() {
                short_circuit_empty = true;
            } else {
                let col_sql = quote_identifier(&def.columns[rf.column].name);
                let mut pushed_small = false;
                if let Some(small) = data.small_set()
                    && let Some(vals) = small.to_column_values(data.key_type(), col_ty)
                {
                    if vals.is_empty() {
                        short_circuit_empty = true;
                        pushed_small = true;
                    } else if vals.len() <= MAX_PUSHED_IN_LITERALS
                        && !vals.iter().any(value_is_nan)
                        && let Some(lits) = vals
                            .iter()
                            .map(|v| format_value_sql(v, col_ty))
                            .collect::<Option<Vec<_>>>()
                    {
                        if lits.len() == 1 {
                            pushed_where.push(format!("({col_sql} = {})", lits[0]));
                        } else {
                            pushed_where.push(format!("({col_sql} IN ({}))", lits.join(", ")));
                        }
                        pushed_small = true;
                    }
                }
                if !pushed_small && let Some(env) = data.min_max() {
                    match env.to_column_bounds(data.key_type(), col_ty) {
                        Some(None) => short_circuit_empty = true,
                        Some(Some((lo, hi))) => {
                            if !value_is_nan(&lo)
                                && !value_is_nan(&hi)
                                && let (Some(lo_sql), Some(hi_sql)) =
                                    (format_value_sql(&lo, col_ty), format_value_sql(&hi, col_ty))
                            {
                                pushed_where.push(format!(
                                    "({col_sql} >= {lo_sql} AND {col_sql} <= {hi_sql})"
                                ));
                            }
                        }
                        None => {}
                    }
                }
            }
        }
        runtime_filters.push(rf.clone());
    }

    // 3. Split `prewhere` by top-level AND and push every SQL-translatable conjunct.
    if let Some(prewhere) = request.prewhere {
        let mut conjuncts = Vec::new();
        flatten_and_eval(prewhere, &mut conjuncts);
        for conjunct in conjuncts {
            if let Some(sql) = format_eval_expr_sql(def, &conjunct) {
                pushed_where.push(sql);
            } else {
                residual_conjuncts.push(conjunct);
            }
        }
    }

    let residual_prewhere = rebuild_and_eval(residual_conjuncts);

    // 4. Determine minimal set of physical table columns to project from remote shards.
    let mut cols: Vec<usize> = match request.columns {
        Some(req_cols) => req_cols
            .iter()
            .copied()
            .filter(|&c| c < def.columns.len() && def.stores_column(c))
            .collect(),
        None => (0..def.columns.len())
            .filter(|&c| def.stores_column(c))
            .collect(),
    };
    if let Some(ref residual) = residual_prewhere {
        for col in column_refs(residual) {
            if col < def.columns.len() && def.stores_column(col) {
                cols.push(col);
            }
        }
    }
    for rf in &runtime_filters {
        cols.push(rf.column);
    }
    cols.sort_unstable();
    cols.dedup();

    let (select_list, select_dummy_one) = if cols.is_empty() {
        ("1".to_owned(), true)
    } else {
        let list = cols
            .iter()
            .map(|&idx| quote_identifier(&def.columns[idx].name))
            .collect::<Vec<_>>()
            .join(", ");
        (list, false)
    };

    let mut sql = format!(
        "SELECT {select_list} FROM {}.{}{}",
        quote_identifier(db_name),
        quote_identifier(&def.name),
        if request.final_merge { " FINAL" } else { "" }
    );
    if !pushed_where.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&pushed_where.join(" AND "));
    }

    RemoteScanPlan {
        sql,
        projected_columns: cols,
        select_dummy_one,
        residual_prewhere,
        runtime_filters: Arc::from(runtime_filters),
        short_circuit_empty,
    }
}

fn flatten_and_eval(expr: &EvalExpr, out: &mut Vec<EvalExpr>) {
    match expr {
        EvalExpr::And(left, right) => {
            flatten_and_eval(left, out);
            flatten_and_eval(right, out);
        }
        other => out.push(other.clone()),
    }
}

fn rebuild_and_eval(mut conjuncts: Vec<EvalExpr>) -> Option<EvalExpr> {
    if conjuncts.is_empty() {
        return None;
    }
    let mut iter = conjuncts.drain(..);
    let mut acc = iter.next()?;
    for next in iter {
        acc = EvalExpr::And(Box::new(acc), Box::new(next));
    }
    Some(acc)
}

/**
 * Compile primary-key [`KeyRange`] bounds into a sound SQL `WHERE` disjunction.
 *
 * Returns `None` if `ranges` is empty, exceeds [`MAX_PUSHED_KEY_RANGES`], or contains any
 * value that cannot be formatted into a lossless SQL literal (skipping pushdown is always
 * sound because upstream operators still apply the exact predicate).
 */
fn format_key_ranges_sql(
    def: &TableDef,
    pk_cols: &[usize],
    ranges: &[KeyRange<'_>],
) -> Option<String> {
    if pk_cols.is_empty() || ranges.is_empty() || ranges.len() > MAX_PUSHED_KEY_RANGES {
        return None;
    }

    // Fast path: all ranges are single-column equality points on pk_cols[0] -> `col IN (...)`.
    let first_col = pk_cols[0];
    if first_col < def.columns.len() {
        let first_ty = &def.columns[first_col].data_type;
        let all_single_eq = !first_ty.holds_null()
            && ranges.iter().all(|r| {
                matches!(
                    (r.low, r.high),
                    (
                        Some(KeyPrefix {
                            values: [lo],
                            inclusive: true,
                        }),
                        Some(KeyPrefix {
                            values: [hi],
                            inclusive: true,
                        })
                    ) if !lo.is_null() && !value_is_nan(lo) && lo == hi
                )
            });
        if all_single_eq && ranges.len() <= MAX_PUSHED_IN_LITERALS {
            let col_sql = quote_identifier(&def.columns[first_col].name);
            if ranges.len() == 1 {
                let val = &ranges[0].low?.values[0];
                let lit = format_value_sql(val, first_ty)?;
                return Some(format!("({col_sql} = {lit})"));
            }
            let mut lits = Vec::with_capacity(ranges.len());
            for r in ranges {
                let val = &r.low?.values[0];
                lits.push(format_value_sql(val, first_ty)?);
            }
            return Some(format!("({col_sql} IN ({}))", lits.join(", ")));
        }
    }

    let mut branches = Vec::with_capacity(ranges.len());
    for range in ranges {
        let mut parts = Vec::new();
        if let Some(low) = range.low {
            parts.push(format_key_prefix_bound(def, pk_cols, low, true)?);
        }
        if let Some(high) = range.high {
            parts.push(format_key_prefix_bound(def, pk_cols, high, false)?);
        }
        if parts.is_empty() {
            // Unbounded range covers the entire table; no WHERE pushdown needed.
            return None;
        }
        branches.push(format!("({})", parts.join(" AND ")));
    }
    if branches.len() == 1 {
        Some(branches.pop().unwrap())
    } else {
        Some(format!("({})", branches.join(" OR ")))
    }
}

/**
 * Format a primary-key prefix bound as a lexicographical SQL predicate.
 *
 * For a single-column prefix `[v]`, emits `col >= v` (or `>` / `<=` / `<`).
 * For a multi-column prefix `[v0, v1, ...]`, expands lexicographical order explicitly
 * (e.g. `(c0 > v0 OR (c0 = v0 AND c1 >= v1))`) so no NULL or tuple-order ambiguity arises.
 */
fn format_key_prefix_bound(
    def: &TableDef,
    pk_cols: &[usize],
    prefix: KeyPrefix<'_>,
    is_lower: bool,
) -> Option<String> {
    if prefix.values.is_empty() || prefix.values.len() > pk_cols.len() {
        return None;
    }
    let strict_op = if is_lower { ">" } else { "<" };
    let final_op = match (is_lower, prefix.inclusive) {
        (true, true) => ">=",
        (true, false) => ">",
        (false, true) => "<=",
        (false, false) => "<",
    };

    // Format every (col_sql, lit_sql) pair; abort if any value is NULL, nullable (including
    // `LowCardinality(Nullable(_))`), or floating-point (ColumnStore sorting-key order places
    // `NaN > +inf`, whereas SQL IEEE-754 comparisons evaluate `NaN` inequalities to false).
    let mut terms = Vec::with_capacity(prefix.values.len());
    for (i, val) in prefix.values.iter().enumerate() {
        let col_idx = pk_cols[i];
        let col_def = def.columns.get(col_idx)?;
        if val.is_null()
            || value_is_nan(val)
            || col_def.data_type.holds_null()
            || is_float_type(&col_def.data_type)
        {
            return None;
        }
        let col_sql = quote_identifier(&col_def.name);
        let lit_sql = format_value_sql(val, &col_def.data_type)?;
        terms.push((col_sql, lit_sql));
    }

    if terms.len() == 1 {
        let (col, lit) = &terms[0];
        return Some(format!("{col} {final_op} {lit}"));
    }

    // Build lexicographical disjunction from right to left:
    // For [a, b] with >= : (a > va) OR (a = va AND b >= vb)
    let mut acc = {
        let (col, lit) = terms.last()?;
        format!("{col} {final_op} {lit}")
    };
    for (col, lit) in terms[..terms.len() - 1].iter().rev() {
        acc = format!("({col} {strict_op} {lit} OR ({col} = {lit} AND {acc}))");
    }
    Some(acc)
}

/**
 * Translate a planner `prewhere` [`EvalExpr`] into an equivalent SQL expression.
 *
 * Returns `None` for any node whose exact semantics cannot be guaranteed purely via SQL
 * syntax (the caller preserves such conjuncts in `residual_prewhere` for local filtering).
 */
fn format_eval_expr_sql(def: &TableDef, expr: &EvalExpr) -> Option<String> {
    match expr {
        EvalExpr::Column(idx) => {
            let col = def.columns.get(*idx)?;
            Some(quote_identifier(&col.name))
        }
        EvalExpr::Literal(val) => format_untyped_literal_sql(val),
        EvalExpr::IsNull(inner) => {
            let inner_sql = format_eval_expr_sql(def, inner)?;
            Some(format!("({inner_sql} IS NULL)"))
        }
        EvalExpr::NotNull(inner) => {
            let inner_sql = format_eval_expr_sql(def, inner)?;
            Some(format!("({inner_sql} IS NOT NULL)"))
        }
        EvalExpr::And(l, r) => {
            let ls = format_eval_expr_sql(def, l)?;
            let rs = format_eval_expr_sql(def, r)?;
            Some(format!("({ls} AND {rs})"))
        }
        EvalExpr::Or(l, r) => {
            let ls = format_eval_expr_sql(def, l)?;
            let rs = format_eval_expr_sql(def, r)?;
            Some(format!("({ls} OR {rs})"))
        }
        EvalExpr::Logic { op, args, .. } => match op {
            LogicalOp::Not if args.len() == 1 => {
                let inner = format_eval_expr_sql(def, &args[0])?;
                Some(format!("(NOT {inner})"))
            }
            LogicalOp::And if !args.is_empty() => {
                let parts: Option<Vec<_>> =
                    args.iter().map(|a| format_eval_expr_sql(def, a)).collect();
                Some(format!("({})", parts?.join(" AND ")))
            }
            LogicalOp::Or if !args.is_empty() => {
                let parts: Option<Vec<_>> =
                    args.iter().map(|a| format_eval_expr_sql(def, a)).collect();
                Some(format!("({})", parts?.join(" OR ")))
            }
            _ => None,
        },
        EvalExpr::Compare {
            op,
            null_safe,
            call,
            left,
            right,
        } => {
            // Skip locale collations so the local engine enforces exact collation rules.
            let col = &call.source().collation;
            if col.whole != coordinator_types::Collation::Binary || col.elements.is_some() {
                return None;
            }
            let arg_types = call.arg_types();
            let ls = format_typed_operand_sql(def, left, arg_types.first())?;
            let rs = format_typed_operand_sql(def, right, arg_types.get(1))?;
            let op_sql = if *null_safe {
                match op {
                    ComparisonOp::Equals => "IS NOT DISTINCT FROM",
                    ComparisonOp::NotEquals => "IS DISTINCT FROM",
                    _ => return None,
                }
            } else {
                match op {
                    ComparisonOp::Equals => "=",
                    ComparisonOp::NotEquals => "!=",
                    ComparisonOp::Less => "<",
                    ComparisonOp::Greater => ">",
                    ComparisonOp::LessOrEquals => "<=",
                    ComparisonOp::GreaterOrEquals => ">=",
                }
            };
            Some(format!("({ls} {op_sql} {rs})"))
        }
        EvalExpr::Between {
            negated,
            subject,
            low,
            high,
            ge,
            le,
        } => {
            let ge_col = &ge.source().collation;
            let le_col = &le.source().collation;
            if ge_col.whole != coordinator_types::Collation::Binary
                || ge_col.elements.is_some()
                || le_col.whole != coordinator_types::Collation::Binary
                || le_col.elements.is_some()
            {
                return None;
            }
            let subj = format_typed_operand_sql(def, subject, ge.arg_types().first())?;
            let lo = format_typed_operand_sql(def, low, ge.arg_types().get(1))?;
            let hi = format_typed_operand_sql(def, high, le.arg_types().get(1))?;
            let kw = if *negated { "NOT BETWEEN" } else { "BETWEEN" };
            Some(format!("({subj} {kw} {lo} AND {hi})"))
        }
        EvalExpr::InList {
            negated,
            subject,
            set,
            items,
            ..
        } => {
            if set.collation != coordinator_types::Collation::Binary {
                return None;
            }
            let total = set.values.len() + items.len();
            if total == 0 || total > MAX_PUSHED_IN_LITERALS {
                return None;
            }
            let subj = format_typed_operand_sql(def, subject, Some(&set.ty))?;
            let mut list = Vec::with_capacity(total);
            for v in set.values.iter() {
                list.push(format_value_sql(v, &set.ty)?);
            }
            for item in items {
                list.push(format_typed_operand_sql(def, item, Some(&set.ty))?);
            }
            let kw = if *negated { "NOT IN" } else { "IN" };
            Some(format!("({subj} {kw} ({}))", list.join(", ")))
        }
        EvalExpr::Unary {
            op, call, operand, ..
        } => {
            let inner = format_typed_operand_sql(def, operand, call.arg_types().first())?;
            match op {
                UnaryOp::Negate => Some(format!("(-({inner}))")),
                UnaryOp::Abs => Some(format!("abs({inner})")),
                UnaryOp::BitNot => Some(format!("bit_not({inner})")),
            }
        }
        EvalExpr::Arith {
            op,
            call,
            left,
            right,
        } => {
            let arg_types = call.arg_types();
            let ls = format_typed_operand_sql(def, left, arg_types.first())?;
            let rs = format_typed_operand_sql(def, right, arg_types.get(1))?;
            match op {
                ArithmeticOp::Plus => Some(format!("({ls} + {rs})")),
                ArithmeticOp::Minus => Some(format!("({ls} - {rs})")),
                ArithmeticOp::Multiply => Some(format!("({ls} * {rs})")),
                ArithmeticOp::Divide => Some(format!("({ls} / {rs})")),
                ArithmeticOp::IntDiv => Some(format!("({ls} // {rs})")),
                ArithmeticOp::Modulo => Some(format!("({ls} % {rs})")),
                ArithmeticOp::BitAnd => Some(format!("({ls} & {rs})")),
                ArithmeticOp::BitOr => Some(format!("({ls} | {rs})")),
                ArithmeticOp::BitXor => Some(format!("bit_xor({ls}, {rs})")),
                ArithmeticOp::BitShiftLeft => Some(format!("({ls} << {rs})")),
                ArithmeticOp::BitShiftRight => Some(format!("({ls} >> {rs})")),
            }
        }
        EvalExpr::Like {
            call,
            subject,
            pattern,
            escape,
            ..
        } => {
            let ls = format_typed_operand_sql(def, subject, call.arg_types().first())?;
            let ps = format_typed_operand_sql(def, pattern, Some(&DataType::String))?;
            let kw = if call.source().negated {
                "NOT LIKE"
            } else {
                "LIKE"
            };
            if let Some(esc) = escape {
                let es = format_typed_operand_sql(def, esc, Some(&DataType::String))?;
                Some(format!("({ls} {kw} {ps} ESCAPE {es})"))
            } else {
                Some(format!("({ls} {kw} {ps})"))
            }
        }
        EvalExpr::Cast { caster, operand } => {
            if caster.mode() != coordinator_types::CastMode::Cast {
                return None;
            }
            // Preserve casts only for types whose SQL spelling round-trips unambiguously.
            let target = caster.result_type();
            if !is_pushable_cast_target(target) {
                return None;
            }
            let inner = format_typed_operand_sql(def, operand, Some(caster.from_type()))?;
            Some(format!("CAST({inner} AS {target})"))
        }
        _ => None,
    }
}

/**
 * Returns `true` when `ty` (including any nested wrapper/element types) has an unambiguous
 * SQL `CAST(... AS <ty>)` representation safe for remote pushdown.
 */
fn is_pushable_cast_target(ty: &DataType) -> bool {
    match ty {
        DataType::Nullable(inner) | DataType::LowCardinality(inner) | DataType::Array(inner) => {
            is_pushable_cast_target(inner)
        }
        DataType::Tuple(def) | DataType::Nested(def) => {
            def.elements.iter().all(is_pushable_cast_target)
        }
        DataType::Map(def) => {
            is_pushable_cast_target(&def.key) && is_pushable_cast_target(&def.value)
        }
        DataType::QBit(def) => is_pushable_cast_target(&def.element),
        DataType::Variant(_)
        | DataType::Dynamic { .. }
        | DataType::Json(_)
        | DataType::AggregateFunction(_)
        | DataType::SimpleAggregateFunction(_)
        | DataType::Bitmap => false,
        _ => true,
    }
}

fn format_typed_operand_sql(
    def: &TableDef,
    expr: &EvalExpr,
    expected_ty: Option<&DataType>,
) -> Option<String> {
    if let EvalExpr::Literal(val) = expr
        && let Some(ty) = expected_ty
    {
        return format_value_sql(val, ty);
    }
    format_eval_expr_sql(def, expr)
}

fn format_untyped_literal_sql(val: &Value) -> Option<String> {
    match val {
        Value::Null => Some("NULL".to_owned()),
        Value::UInt64(n) => Some(n.to_string()),
        Value::Int64(n) => Some(n.to_string()),
        Value::Float64(f) if f.is_finite() => {
            let s = f.to_string();
            if s.contains('.') || s.contains('e') || s.contains('E') {
                Some(s)
            } else {
                Some(format!("{s}.0"))
            }
        }
        Value::String(bytes) => format_bytes_sql(bytes),
        _ => None,
    }
}

/**
 * Format a typed [`Value`] into a lossless SQL literal expression for remote `WHERE`
 * pushdown. Returns `None` for types without a simple lossless SQL literal.
 */
pub(crate) fn format_value_sql(val: &Value, ty: &DataType) -> Option<String> {
    if val.is_null() {
        return Some("NULL".to_owned());
    }
    let base = ty.base();
    match base {
        DataType::Bool => Some(if val.as_u64().unwrap_or(0) != 0 {
            "true".to_owned()
        } else {
            "false".to_owned()
        }),
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
            Some(val.as_u64()?.to_string())
        }
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            Some(val.as_i64()?.to_string())
        }
        DataType::UInt128 | DataType::Int128 | DataType::UInt256 | DataType::Int256 => {
            let mut buf = Vec::new();
            write_text(base, val, TextStyle::Plain, &mut buf);
            let text = std::str::from_utf8(&buf).ok()?;
            Some(format!("CAST('{}' AS {base})", escape_sql_string(text)))
        }
        DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
            let f = match val {
                Value::Float64(x) => *x,
                _ => return None,
            };
            if f.is_nan() {
                return Some(format!("CAST('nan' AS {base})"));
            }
            if f.is_infinite() {
                let s = if f.is_sign_negative() { "-inf" } else { "inf" };
                return Some(format!("CAST('{s}' AS {base})"));
            }
            let mut buf = Vec::new();
            write_text(base, val, TextStyle::Plain, &mut buf);
            let text = std::str::from_utf8(&buf).ok()?;
            Some(format!("CAST('{}' AS {base})", escape_sql_string(text)))
        }
        DataType::String => format_bytes_sql(val.as_bytes()?),
        DataType::FixedString(_) => {
            let s = format_bytes_sql(val.as_bytes()?)?;
            Some(format!("CAST({s} AS {base})"))
        }
        DataType::Date
        | DataType::Date32
        | DataType::DateTime(_)
        | DataType::DateTime64 { .. }
        | DataType::Time
        | DataType::Time64(_)
        | DataType::Decimal { .. }
        | DataType::Uuid
        | DataType::IPv4
        | DataType::IPv6
        | DataType::Enum8(_)
        | DataType::Enum16(_) => {
            let mut buf = Vec::new();
            write_text(base, val, TextStyle::Plain, &mut buf);
            let text = std::str::from_utf8(&buf).ok()?;
            Some(format!("CAST('{}' AS {base})", escape_sql_string(text)))
        }
        _ => None,
    }
}

fn format_bytes_sql(bytes: &[u8]) -> Option<String> {
    if let Ok(s) = std::str::from_utf8(bytes)
        && !bytes.contains(&0)
    {
        return Some(format!("'{}'", escape_sql_string(s)));
    }
    let mut hex = String::with_capacity(bytes.len() * 2 + 14);
    hex.push_str("hex_decode('");
    for &b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex.push_str("')");
    Some(hex)
}

fn value_is_nan(val: &Value) -> bool {
    matches!(val, Value::Float64(f) if f.is_nan())
}

fn is_float_type(ty: &DataType) -> bool {
    matches!(
        ty.base(),
        DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64
    )
}

fn escape_sql_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\'' => out.push_str("''"),
            '\\' => out.push_str("\\\\"),
            '\0' => out.push_str("\\0"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_catalog::{ColumnDef, ConstraintDefs, SortingKey, StorageBinding, TableDef};
    use coordinator_storage::{KeyPrefix, KeyRange};
    use coordinator_types::DataType;

    fn sample_table() -> TableDef {
        let storage = StorageBinding {
            sorting_key: Some(SortingKey {
                columns: vec![0, 1],
                primary_len: 2,
            }),
            ..StorageBinding::default()
        };
        TableDef {
            name: "orders".to_owned(),
            columns: vec![
                ColumnDef::new("user_id", DataType::UInt64),
                ColumnDef::new("order_id", DataType::UInt64),
                ColumnDef::new("country", DataType::String),
                ColumnDef::new("amount", DataType::Float64),
            ],
            checks: Vec::new(),
            constraints: ConstraintDefs::default(),
            storage,
        }
    }

    #[test]
    fn projects_minimal_columns_and_pushes_single_pk_in_list() {
        let def = sample_table();
        let p1 = [Value::UInt64(10)];
        let p2 = [Value::UInt64(42)];
        let ranges = [
            KeyRange {
                low: Some(KeyPrefix {
                    values: &p1,
                    inclusive: true,
                }),
                high: Some(KeyPrefix {
                    values: &p1,
                    inclusive: true,
                }),
            },
            KeyRange {
                low: Some(KeyPrefix {
                    values: &p2,
                    inclusive: true,
                }),
                high: Some(KeyPrefix {
                    values: &p2,
                    inclusive: true,
                }),
            },
        ];
        let cols = [0usize, 3usize];
        let req = ScanRequest {
            columns: Some(&cols),
            key_ranges: &ranges,
            ..ScanRequest::default()
        };
        let plan = compile_remote_scan("analytics", &def, &req);
        assert_eq!(plan.projected_columns, vec![0, 3]);
        assert!(!plan.select_dummy_one);
        assert!(plan.residual_prewhere.is_none());
        assert_eq!(
            plan.sql,
            "SELECT user_id, amount FROM analytics.orders WHERE (user_id IN (10, 42))"
        );
    }

    #[test]
    fn empty_column_projection_uses_dummy_one() {
        let def = sample_table();
        let empty: [usize; 0] = [];
        let req = ScanRequest {
            columns: Some(&empty),
            ..ScanRequest::default()
        };
        let plan = compile_remote_scan("default", &def, &req);
        assert!(plan.projected_columns.is_empty());
        assert!(plan.select_dummy_one);
        assert_eq!(plan.sql, "SELECT 1 FROM default.orders");
    }

    #[test]
    fn composite_pk_range_formats_lexicographically() {
        let def = sample_table();
        let lo = [Value::UInt64(5), Value::UInt64(100)];
        let hi = [Value::UInt64(5), Value::UInt64(200)];
        let ranges = [KeyRange {
            low: Some(KeyPrefix {
                values: &lo,
                inclusive: true,
            }),
            high: Some(KeyPrefix {
                values: &hi,
                inclusive: false,
            }),
        }];
        let cols = [0usize];
        let req = ScanRequest {
            columns: Some(&cols),
            key_ranges: &ranges,
            ..ScanRequest::default()
        };
        let plan = compile_remote_scan("default", &def, &req);
        assert!(
            plan.sql
                .contains("(user_id > 5 OR (user_id = 5 AND order_id >= 100))"),
            "sql={}",
            plan.sql
        );
        assert!(
            plan.sql
                .contains("(user_id < 5 OR (user_id = 5 AND order_id < 200))"),
            "sql={}",
            plan.sql
        );
    }

    #[test]
    fn emits_final_clause_iff_final_merge_is_set() {
        let def = sample_table();
        let cols = [0usize, 3usize];

        let plain_req = ScanRequest {
            columns: Some(&cols),
            final_merge: false,
            ..ScanRequest::default()
        };
        let plain = compile_remote_scan("default", &def, &plain_req);
        assert_eq!(plain.sql, "SELECT user_id, amount FROM default.orders");

        let p1 = [Value::UInt64(7)];
        let ranges = [KeyRange {
            low: Some(KeyPrefix {
                values: &p1,
                inclusive: true,
            }),
            high: Some(KeyPrefix {
                values: &p1,
                inclusive: true,
            }),
        }];
        let final_req = ScanRequest {
            columns: Some(&cols),
            key_ranges: &ranges,
            final_merge: true,
            ..ScanRequest::default()
        };
        let with_final = compile_remote_scan("default", &def, &final_req);
        assert_eq!(
            with_final.sql,
            "SELECT user_id, amount FROM default.orders FINAL WHERE (user_id = 7)"
        );
    }

    #[test]
    fn key_range_pushdown_skips_nan_float_and_low_cardinality_nullable_bounds() {
        let float_def = TableDef {
            name: "metrics".to_owned(),
            columns: vec![ColumnDef::new("score", DataType::Float64)],
            checks: Vec::new(),
            constraints: ConstraintDefs::default(),
            storage: StorageBinding {
                sorting_key: Some(SortingKey {
                    columns: vec![0],
                    primary_len: 1,
                }),
                ..StorageBinding::default()
            },
        };
        let nan_val = [Value::Float64(f64::NAN)];
        let nan_eq = [KeyRange {
            low: Some(KeyPrefix {
                values: &nan_val,
                inclusive: true,
            }),
            high: Some(KeyPrefix {
                values: &nan_val,
                inclusive: true,
            }),
        }];
        let plan_nan = compile_remote_scan(
            "default",
            &float_def,
            &ScanRequest {
                key_ranges: &nan_eq,
                ..ScanRequest::default()
            },
        );
        assert_eq!(
            plan_nan.sql, "SELECT score FROM default.metrics",
            "NaN key equality must not push `= CAST('nan' AS Float64)`"
        );

        let one = [Value::Float64(1.0)];
        let float_ge = [KeyRange {
            low: Some(KeyPrefix {
                values: &one,
                inclusive: true,
            }),
            high: None,
        }];
        let plan_ge = compile_remote_scan(
            "default",
            &float_def,
            &ScanRequest {
                key_ranges: &float_ge,
                ..ScanRequest::default()
            },
        );
        assert_eq!(
            plan_ge.sql, "SELECT score FROM default.metrics",
            "float range bound must not drop NaN rows ordered above +inf"
        );

        let lc_null_def = TableDef {
            name: "tags".to_owned(),
            columns: vec![ColumnDef::new(
                "tag",
                DataType::from_name("LowCardinality(Nullable(String))").unwrap(),
            )],
            checks: Vec::new(),
            constraints: ConstraintDefs::default(),
            storage: StorageBinding {
                sorting_key: Some(SortingKey {
                    columns: vec![0],
                    primary_len: 1,
                }),
                ..StorageBinding::default()
            },
        };
        let a = [Value::string("a")];
        let lc_range = [KeyRange {
            low: Some(KeyPrefix {
                values: &a,
                inclusive: true,
            }),
            high: None,
        }];
        let plan_lc = compile_remote_scan(
            "default",
            &lc_null_def,
            &ScanRequest {
                key_ranges: &lc_range,
                ..ScanRequest::default()
            },
        );
        assert_eq!(
            plan_lc.sql, "SELECT tag FROM default.tags",
            "LowCardinality(Nullable(String)) sorting-key bound must not push SQL inequality"
        );
    }

    #[test]
    fn binary_and_fixed_string_literals_use_hex_decode() {
        let fixed = format_value_sql(
            &Value::String(b"abc\0\0".as_slice().into()),
            &DataType::FixedString(5),
        )
        .expect("FixedString literal must format");
        assert_eq!(fixed, "CAST(hex_decode('6162630000') AS FixedString(5))");

        let raw = format_value_sql(
            &Value::String(b"\xff\x00ab".as_slice().into()),
            &DataType::String,
        )
        .expect("binary String literal must format");
        assert_eq!(raw, "hex_decode('ff006162')");

        let parsed = coordinator_sql::parse(&format!("SELECT {fixed}, {raw}"));
        assert!(parsed.is_ok(), "generated SQL must parse: {parsed:?}");
    }

    #[test]
    fn nan_key_range_bound_skips_where_pushdown() {
        let storage = StorageBinding {
            sorting_key: Some(SortingKey {
                columns: vec![0],
                primary_len: 1,
            }),
            ..StorageBinding::default()
        };
        let def = TableDef {
            name: "metrics".to_owned(),
            columns: vec![ColumnDef::new("score", DataType::Float64)],
            checks: Vec::new(),
            constraints: ConstraintDefs::default(),
            storage,
        };
        let lo = [Value::Float64(0.0)];
        let hi = [Value::Float64(f64::NAN)];
        let ranges = [KeyRange {
            low: Some(KeyPrefix {
                values: &lo,
                inclusive: true,
            }),
            high: Some(KeyPrefix {
                values: &hi,
                inclusive: true,
            }),
        }];
        let cols = [0usize];
        let req = ScanRequest {
            columns: Some(&cols),
            key_ranges: &ranges,
            ..ScanRequest::default()
        };
        let plan = compile_remote_scan("default", &def, &req);
        assert_eq!(plan.sql, "SELECT score FROM default.metrics");
    }

    #[test]
    fn cast_and_like_preserve_literal_operand_types_and_reject_nested_dynamic_cast() {
        let def = sample_table();

        let date_to_str = coordinator_types::Caster::new(
            &DataType::Date,
            &DataType::String,
            coordinator_types::CastMode::Cast,
        )
        .unwrap();
        let cast_expr = EvalExpr::Cast {
            caster: Arc::new(date_to_str),
            operand: Box::new(EvalExpr::Literal(Value::UInt64(19_723))),
        };
        assert_eq!(
            format_eval_expr_sql(&def, &cast_expr).as_deref(),
            Some("CAST(CAST('2024-01-01' AS Date) AS String)")
        );

        let array_dynamic = DataType::Array(Arc::new(DataType::Dynamic { max_types: 32 }));
        let dyn_cast = coordinator_types::Caster::new(
            &DataType::Array(Arc::new(DataType::String)),
            &array_dynamic,
            coordinator_types::CastMode::Cast,
        )
        .unwrap();
        let dyn_expr = EvalExpr::Cast {
            caster: Arc::new(dyn_cast),
            operand: Box::new(EvalExpr::Column(2)),
        };
        assert!(format_eval_expr_sql(&def, &dyn_expr).is_none());

        let enum_ty = DataType::from_name("Enum8('active' = 1, 'paused' = 2)").unwrap();
        let like_call = coordinator_types::LikeSource::dispatch(
            false,
            coordinator_types::ArgType::constant(&enum_ty),
            coordinator_types::ArgType::constant(&DataType::String),
        )
        .unwrap();
        let like_expr = EvalExpr::Like {
            kind: coordinator_expr::LikeKind::Like,
            call: Arc::new(like_call),
            subject: Box::new(EvalExpr::Literal(Value::Int64(1))),
            pattern: Box::new(EvalExpr::Literal(Value::string("act%"))),
            escape: None,
            prepared: None,
        };
        assert_eq!(
            format_eval_expr_sql(&def, &like_expr).as_deref(),
            Some("(CAST('active' AS Enum8('active' = 1, 'paused' = 2)) LIKE 'act%')")
        );
    }
}
