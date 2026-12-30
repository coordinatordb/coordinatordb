/*! Key-range extraction and storage scan selection. */

use std::cmp::Ordering;
use std::sync::Arc;

use coordinator_catalog::{Catalog, TableDef};
use coordinator_expr::EvalExpr;
use coordinator_types::{
    CastMode, Caster, Collation, CompareCollation, ComparisonOp, DataType, DatabaseId, Error,
    NullOrder, Result, Value, compare_values,
};

use crate::access::{KeyTerm, RangeBound, SeqScan, SortingKeyScan, SystemKey, SystemTableScan};
use crate::plan::PlanNode;

/**
 * The chosen access path for one table: the leaf operator plus the predicate
 * that the leaf did NOT satisfy and so must still be filtered.
 */
pub struct TableAccess {
    pub node: PlanNode,
    /** The predicate the leaf could not consume (`None` = fully consumed / no WHERE). */
    pub residual: Option<EvalExpr>,
}

/**
 * Choose a sorting-key scan when the table declares one, otherwise a full scan.
 * Key terms prune ranges. ColumnStore also consumes safe, exact row filters.
 *
 * # Returns
 *
 * The storage scan and the filter that its caller must evaluate.
 */
pub fn plan_table_access(
    _catalog: &dyn Catalog,
    td: &TableDef,
    db: DatabaseId,
    bound_where: Option<EvalExpr>,
) -> Result<TableAccess> {
    if takes_sorting_key_scan(td) {
        return Ok(sorting_key_access(td, db, bound_where, 0, None, false));
    }
    Ok(TableAccess {
        node: PlanNode::SeqScan(SeqScan {
            columns: None,
            source: None,
            table: td.name.clone(),
            db,
            column_count: td.columns.len(),
            include_row_locator: false,
            runtime_filters: Vec::new(),
        }),
        residual: bound_where,
    })
}

/** Tables supporting indexed access or exact columnar storage row filtering. */
pub(crate) fn takes_sorting_key_scan(td: &TableDef) -> bool {
    td.storage.sorting_key.is_some()
        || td.storage.partition_key.is_some()
        || !td.skipping_indexes().is_empty()
        || (td
            .storage
            .capabilities
            .contains(coordinator_catalog::Capability::SortingKey)
            && td
                .storage
                .capabilities
                .contains(coordinator_catalog::Capability::DataSkippingIndex))
}

/**
 * The most key ranges a [`SortingKeyScan`] asks for: the product of the value counts of
 * its [`KeyTerm::Values`] terms. A key column whose values would pass it ends the terms
 * (the scan then reads a superset the residual narrows), so `a IN (…1000…) AND
 * b IN (…1000…)` asks for 1000 ranges, not a million.
 */
pub(crate) const MAX_KEY_RANGES: usize = 1024;

/**
 * The [`SortingKeyScan`] of `td`, a table with a sorting key, whose columns start at
 * register `base`, with the key terms `bound_where` gives ([`sorting_key_terms`]).
 *
 * Key terms only prune candidate granules. An exact storage predicate consumes the
 * safe leading conjuncts; every other conjunct remains in the executor.
 *
 * # Returns
 *
 * The leaf and the residual: `bound_where`, its conjunctions flattened and each `BETWEEN`
 * of a bare column split into its two comparisons, which test the same rows.
 *
 * # Examples
 *
 * ```ignore
 * // t(a Int64, b String) ORDER BY a; WHERE a = 5 AND b != 'x'
 * let access = sorting_key_access(td, DatabaseId::DEFAULT, Some(pred), 0, None);
 * let PlanNode::SortingKeyScan(scan) = &access.node else { unreachable!() };
 * assert!(matches!(scan.key.as_slice(), [KeyTerm::Values(_)]));
 * assert!(access.residual.is_none());
 * ```
 */
pub(crate) fn sorting_key_access(
    td: &TableDef,
    db: DatabaseId,
    bound_where: Option<EvalExpr>,
    base: usize,
    source: Option<usize>,
    final_merge: bool,
) -> TableAccess {
    let (key, projection_keys, prewhere, residual) = match bound_where {
        Some(pred) => {
            let mut conjuncts = Vec::new();
            flatten_and(pred, &mut conjuncts);
            let mut conjuncts = expand_betweens(conjuncts);
            let key = td
                .storage
                .sorting_key
                .as_ref()
                .map_or_else(Vec::new, |key| {
                    let positions = &key.columns[..key.primary_len];
                    if source.is_some() {
                        scan_key_terms(td, positions, &conjuncts, base)
                    } else {
                        key_terms(td, positions, &conjuncts, base)
                    }
                });
            let two_valued = |e: &EvalExpr| {
                matches!(e, EvalExpr::IsNull(_) | EvalExpr::NotNull(_))
                    || matches!(e, EvalExpr::Compare { call, .. } if !call.result_type().holds_null())
                    || matches!(
                        e,
                        EvalExpr::Between { ge, le, .. }
                            if !ge.result_type().holds_null() && !le.result_type().holds_null()
                    )
            };
            // Under FINAL, only sorting-key and partition-key columns are invariant across
            // merge folding; predicates referencing any other column must stay in residual
            // Filter above the scan so they run after folding.
            let prewhere_eligible = |e: &EvalExpr| {
                prewhere_safe(e) && (!final_merge || final_pushable_inputs(td, e, base))
            };
            let mut prefix = 0;
            if base == 0
                && td
                    .storage
                    .capabilities
                    .contains(coordinator_catalog::Capability::SortingKey)
                && td
                    .storage
                    .capabilities
                    .contains(coordinator_catalog::Capability::DataSkippingIndex)
            {
                // A later false condition must never hide an earlier observable error.
                let movable = conjuncts
                    .iter()
                    .take_while(|e| safe_to_defer(e) && stored_inputs(td, e, base))
                    .count();
                let all_total = movable == conjuncts.len();
                conjuncts[..movable].sort_by_cached_key(|e| {
                    let priority = if !prewhere_eligible(e) {
                        2
                    } else if !all_total && !two_valued(e) {
                        1
                    } else {
                        0
                    };
                    // Prefer reading one predicate column before fetching several streams.
                    let mut columns = coordinator_expr::column_refs(e);
                    columns.sort_unstable();
                    columns.dedup();
                    (priority, columns.len())
                });
                prefix = conjuncts[..movable]
                    .iter()
                    .take_while(|e| prewhere_eligible(e))
                    .count();
                if !all_total {
                    // NULL AND an expression still evaluates its right operand.
                    prefix = conjuncts[..prefix]
                        .iter()
                        .take_while(|e| two_valued(e))
                        .count();
                }
            }
            let residual = conjuncts.split_off(prefix);
            let projection_keys = if final_merge || conjuncts.is_empty() {
                Vec::new()
            } else {
                td.projections()
                    .iter()
                    .filter(|projection| projection.aggregates.is_empty())
                    .filter_map(|projection| {
                        let terms = scan_key_terms(td, &projection.keys, &conjuncts, base);
                        let width = match terms.as_slice() {
                            [KeyTerm::Union(branches)] => {
                                branches.iter().map(Vec::len).max().unwrap_or(0)
                            }
                            _ => terms.len(),
                        };
                        let prefix = &projection.keys[..width];
                        let covered =
                            td.storage.sorting_key.as_ref().is_some_and(|key| {
                                key.columns[..key.primary_len].starts_with(prefix)
                            });
                        (!terms.is_empty() && !covered).then_some((projection.id, terms))
                    })
                    .collect()
            };
            (
                key,
                projection_keys,
                rebuild_and(conjuncts),
                rebuild_and(residual),
            )
        }
        None => (Vec::new(), Vec::new(), None, None),
    };
    let node = PlanNode::SortingKeyScan(SortingKeyScan {
        table: td.name.clone(),
        db,
        column_count: td.columns.len(),
        columns: None,
        null_maps: Vec::new(),
        lengths: Vec::new(),
        prewhere,
        key,
        projection_keys,
        aggregate_projection: None,
        indexes: Vec::new(),
        partition_filter: Vec::new(),
        text: None,
        vector: None,
        qbit: None,
        source,
        include_row_locator: false,
        runtime_filters: Vec::new(),
        final_merge,
    });
    TableAccess { node, residual }
}

/**
 * What the conjuncts of a `WHERE` say of the primary key of `td` (the leading columns of
 * its sorting key), whose columns start at register `base`: the terms of a
 * [`SortingKeyScan::key`]. Empty when `td` has no sorting key.
 *
 * For each primary-key column in order, a term comes from the conjuncts that compare the
 * bare column (`Column(base + position)`) with a value that reads no row, under the
 * `Binary` collation (the order of the keys):
 *
 * * `k = v` and `k IN (…)` give [`KeyTerm::Values`] (the shortest list when several
 *   apply), and the next key column is looked at. A literal must convert exactly to the
 *   key's type (`k = NULL` passes no row: no values); a runtime value is converted to it
 *   when the scan opens, NULL where no key equals it.
 * * Otherwise `<`, `<=`, `>`, `>=` (and a split `BETWEEN`) give the last term, a
 *   [`KeyTerm::Range`] of the first lower and the first upper bound (as
 *   [`match_index_range`] reads a bound).
 *
 * The terms stop at the first column with neither, and before a list of values that
 * would make more than [`MAX_KEY_RANGES`] ranges.
 *
 * Every form used passes no row where the column is NULL or the value is, so a term is
 * implied by its conjunct for any row of the table: dropping rows outside it never drops
 * a row the `WHERE` keeps, whatever else the `WHERE` holds.
 */
pub(crate) fn sorting_key_terms(
    td: &TableDef,
    conjuncts: &[EvalExpr],
    base: usize,
) -> Vec<KeyTerm> {
    let Some(key) = &td.storage.sorting_key else {
        return Vec::new();
    };
    key_terms(td, &key.columns[..key.primary_len], conjuncts, base)
}

/**
 * Extract sorting-key bounds from `pred` without pushing any of its conjuncts into
 * `PREWHERE`. Used when row-level security acts as a security barrier below user
 * predicates so constant key bounds can still prune granules safely.
 */
pub(crate) fn sorting_key_bounds(
    td: &TableDef,
    pred: &EvalExpr,
    base: usize,
    has_source: bool,
) -> Vec<KeyTerm> {
    let Some(key) = &td.storage.sorting_key else {
        return Vec::new();
    };
    let mut conjuncts = Vec::new();
    flatten_and(pred.clone(), &mut conjuncts);
    let conjuncts = expand_betweens(conjuncts);
    let positions = &key.columns[..key.primary_len];
    if has_source {
        scan_key_terms(td, positions, &conjuncts, base)
    } else {
        key_terms(td, positions, &conjuncts, base)
    }
}

/** Add a bounded range union when every arm independently restricts this layout. */
fn scan_key_terms(
    td: &TableDef,
    positions: &[usize],
    conjuncts: &[EvalExpr],
    base: usize,
) -> Vec<KeyTerm> {
    let simple = key_terms(td, positions, conjuncts, base);
    if positions.is_empty()
        || !conjuncts.iter().any(|e| matches!(e, EvalExpr::Or(..)))
        || !plain_scan_outputs(td)
        || !conjuncts
            .iter()
            .all(|e| safe_to_defer(e) && stored_inputs(td, e, base))
    {
        return simple;
    }
    for (index, term) in conjuncts.iter().enumerate() {
        if !matches!(term, EvalExpr::Or(..)) {
            continue;
        }
        let mut pending = vec![term];
        let mut branches = Vec::new();
        let mut total = 0usize;
        while let Some(term) = pending.pop() {
            if let EvalExpr::Or(left, right) = term {
                pending.extend([right.as_ref(), left.as_ref()]);
                if pending.len() + branches.len() > MAX_KEY_RANGES {
                    break;
                }
                continue;
            }
            let mut branch = Vec::new();
            flatten_and(term.clone(), &mut branch);
            let mut branch = expand_betweens(branch);
            if key_terms(td, positions, &branch, base).is_empty() {
                break;
            }
            branch.extend(
                conjuncts[..index]
                    .iter()
                    .chain(&conjuncts[index + 1..])
                    .cloned(),
            );
            let terms = key_terms(td, positions, &branch, base);
            let count = terms.iter().fold(1usize, |count, term| match term {
                KeyTerm::Values(values) => count.saturating_mul(values.len().max(1)),
                _ => count,
            });
            total += count;
            if total > MAX_KEY_RANGES {
                break;
            }
            branches.push(terms);
            if pending.is_empty() {
                return vec![KeyTerm::Union(branches)];
            }
        }
    }
    simple
}

pub(crate) fn key_terms(
    td: &TableDef,
    positions: &[usize],
    conjuncts: &[EvalExpr],
    base: usize,
) -> Vec<KeyTerm> {
    let mut terms = Vec::new();
    let mut ranges = 1usize;
    for &position in positions {
        let reg = base + position;
        let key_ty = td.columns[position].data_type.base();
        if let Some(values) = conjuncts
            .iter()
            .filter_map(|c| key_values(c, reg, key_ty))
            .min_by_key(Vec::len)
        {
            if values.is_empty() {
                terms.push(KeyTerm::Values(values));
                break;
            }
            ranges = ranges.saturating_mul(values.len());
            if ranges > MAX_KEY_RANGES {
                break;
            }
            terms.push(KeyTerm::Values(values));
            continue;
        }
        let (mut low, mut high) = (None, None);
        for c in conjuncts {
            match match_index_range(c, reg, key_ty) {
                Some((Side::Lo, bound, _)) if low.is_none() => low = Some(bound),
                Some((Side::Hi, bound, _)) if high.is_none() => high = Some(bound),
                _ => {}
            }
        }
        if (low.is_none() || high.is_none())
            && matches!(key_ty, DataType::DateTime(_) | DataType::DateTime64(..))
            && !td.columns[position].data_type.holds_null()
        {
            // Keep explicit bounds. Deriving a new bound after a fallible conjunct could
            // remove a row on which the original WHERE would have raised an error.
            for c in conjuncts {
                if let Some((start, end)) = calendar_bounds(c, reg, key_ty) {
                    low = low.or(start);
                    high = high.or(end);
                    if low.is_some() && high.is_some() {
                        break;
                    }
                } else if !safe_to_defer(c) || !stored_inputs(td, c, base) {
                    break;
                }
            }
        }
        if low.is_some() || high.is_some() {
            terms.push(KeyTerm::Range { low, high });
        }
        break;
    }
    terms
}

/**
 * Whether column `position` appears as a bare identity item (`Expr::Column`) in the table's
 * `PARTITION BY` clause, meaning all rows inside a partition share the exact same value for
 * this column.
 */
pub(crate) fn is_identity_partition_column(td: &TableDef, position: usize) -> bool {
    let Some(col) = td.columns.get(position) else {
        return false;
    };
    td.storage.partition_key.as_ref().is_some_and(|pk| {
        pk.exprs.iter().any(|expr| {
            matches!(
                expr,
                coordinator_sql::Expr::Column {
                    schema: None,
                    table: None,
                    name,
                } if name.eq_ignore_ascii_case(&col.name)
            )
        })
    })
}

/**
 * Whether column `position` belongs to the table's sorting key or is a bare identity
 * `PARTITION BY` column, and is therefore invariant across merge folding (`FINAL`).
 */
pub(crate) fn is_final_pushable_column(td: &TableDef, position: usize) -> bool {
    td.storage
        .sorting_key
        .as_ref()
        .is_some_and(|sk| sk.columns.contains(&position))
        || is_identity_partition_column(td, position)
}

/** Whether every column referenced by `expr` is invariant across merge folding (`FINAL`). */
fn final_pushable_inputs(td: &TableDef, expr: &EvalExpr, base: usize) -> bool {
    coordinator_expr::column_refs(expr).into_iter().all(|i| {
        i.checked_sub(base)
            .is_some_and(|p| is_final_pushable_column(td, p))
    })
}

/** A generated value or missing-column default can raise an error during evaluation. */
pub(crate) fn stored_inputs(td: &TableDef, expr: &EvalExpr, base: usize) -> bool {
    coordinator_expr::column_refs(expr)
        .into_iter()
        .all(|i| i.checked_sub(base).is_some_and(|p| plain_column(td, p)))
}

fn plain_column(td: &TableDef, position: usize) -> bool {
    td.columns.get(position).is_some_and(|column| {
        column.generated.is_none() && !column.has_computed_default() && !column.name.contains('.')
    })
}

/** Limit early pruning when producing scan columns could itself raise an error. */
pub(crate) fn plain_scan_outputs(td: &TableDef) -> bool {
    (0..td.columns.len()).all(|position| plain_column(td, position))
}

/** Estimate whether a safe residual filter can save enough payload reads to stage it. */
pub(crate) fn stage_filter(td: &TableDef, scan: &SortingKeyScan, residual: &EvalExpr) -> bool {
    if !td
        .storage
        .capabilities
        .contains(coordinator_catalog::Capability::SortingKey)
        || !td
            .storage
            .capabilities
            .contains(coordinator_catalog::Capability::DataSkippingIndex)
        || scan.vector.is_some()
        || scan.text.is_some()
        || scan.qbit.is_some()
        || scan.aggregate_projection.is_some()
        || !safe_to_defer(residual)
    {
        return false;
    }
    let Some(columns) = &scan.columns else {
        return false;
    };
    if !columns.iter().all(|&p| plain_column(td, p)) {
        return false;
    }
    let mut inputs = coordinator_expr::column_refs(residual);
    if let Some(prewhere) = &scan.prewhere {
        inputs.extend(coordinator_expr::column_refs(prewhere));
    }
    if !inputs.iter().all(|&p| plain_column(td, p)) {
        return false;
    }
    if scan.final_merge && !inputs.iter().all(|&p| is_final_pushable_column(td, p)) {
        return false;
    }
    inputs.sort_unstable();
    inputs.dedup();
    let width = |p: usize| {
        let ty = &td.columns[p].data_type;
        let bytes = match ty.base() {
            DataType::FixedString(width) => *width as usize,
            ty => ty.number_size().map_or(64, |width| width as usize),
        };
        bytes + usize::from(ty.holds_null())
    };
    let filter_bytes = inputs.iter().copied().map(width).sum::<usize>();
    let payload_bytes = columns
        .iter()
        .copied()
        .filter(|p| inputs.binary_search(p).is_err())
        .map(width)
        .sum::<usize>();

    // Require enough payload that skipping a quarter of it can repay the staged reads.
    payload_bytes >= filter_bytes.saturating_mul(4).max(1)
}

/** Infer necessary timestamp bounds while leaving the original comparison in the filter.
 * Offset extrema cover skipped or repeated local midnights. Only interior calendar
 * values are used because saturated endpoints can stand for many different dates.
 */
fn calendar_bounds(
    expr: &EvalExpr,
    register: usize,
    key: &DataType,
) -> Option<(Option<RangeBound>, Option<RangeBound>)> {
    match expr {
        EvalExpr::Compare {
            op,
            left,
            right,
            call,
            null_safe: false,
        } => {
            let (func, value, op) = match (left.as_ref(), right.as_ref()) {
                (f @ EvalExpr::Func { .. }, EvalExpr::Literal(Value::UInt64(v))) => (f, *v, *op),
                (EvalExpr::Literal(Value::UInt64(v)), f @ EvalExpr::Func { .. }) => {
                    (f, *v, flip(*op))
                }
                _ => return None,
            };
            calendar_comparison(func, value, op, call.arg_types(), register, key)
        }
        EvalExpr::Between {
            subject,
            low,
            high,
            ge,
            le,
            negated: false,
        } => {
            let (EvalExpr::Literal(Value::UInt64(low)), EvalExpr::Literal(Value::UInt64(high))) =
                (low.as_ref(), high.as_ref())
            else {
                return None;
            };
            let start = calendar_comparison(
                subject,
                *low,
                ComparisonOp::GreaterOrEquals,
                ge.arg_types(),
                register,
                key,
            )
            .and_then(|b| b.0);
            let end = calendar_comparison(
                subject,
                *high,
                ComparisonOp::LessOrEquals,
                le.arg_types(),
                register,
                key,
            )
            .and_then(|b| b.1);
            (start.is_some() || end.is_some()).then_some((start, end))
        }
        _ => None,
    }
}

fn calendar_comparison(
    func: &EvalExpr,
    value: u64,
    op: ComparisonOp,
    types: &[DataType],
    register: usize,
    key: &DataType,
) -> Option<(Option<RangeBound>, Option<RangeBound>)> {
    use ComparisonOp::*;
    use coordinator_types::time::{SECONDS_PER_DAY, TimeZone, ticks_per_second};
    let (precision, declared) = match key {
        DataType::DateTime(zone) => (None, zone),
        DataType::DateTime64(p, zone) => (Some(*p), zone),
        _ => return None,
    };
    let EvalExpr::Func { kernel, args, .. } = func else {
        return None;
    };
    let (name, _, _) = kernel.signature()?;
    let result = kernel.result_type()?.base();
    if !matches!(name, "to_date" | "start_of_day")
        || !types.iter().all(|ty| ty.base() == result)
        || !is_column(args.first()?, register)
    {
        return None;
    }
    let zone = match args.as_slice() {
        [_] => TimeZone::or_session(declared.as_ref()).clone(),
        [_, EvalExpr::Literal(Value::String(zone))] => {
            TimeZone::get(std::str::from_utf8(zone).ok()?).ok()?
        }
        _ => return None,
    };
    let (min_offset, max_offset) = zone.rules().offset_bounds();
    let value = i64::try_from(value).ok()?;
    // For each operator, convert the condition into inclusive bounds on the result.
    // The upper day below is exclusive, just like the timestamp range it produces.
    let min_result = match op {
        Equals | GreaterOrEquals => Some(value),
        Greater => value.checked_add(1),
        Less | LessOrEquals => None,
        _ => return None,
    };
    let max_result = match op {
        Equals | LessOrEquals => Some(value),
        Less => value.checked_sub(1),
        _ => None,
    };
    let (first, end) = match name {
        // DateTime64 to Date wraps signed day numbers to 16 bits. For DateTime in
        // zones west of UTC, scalar and block conversion differ on the pre-epoch day.
        "to_date"
            if precision.is_none()
                && (1..i64::from(u16::MAX)).contains(&value)
                && (min_offset >= 0 || matches!(op, Equals | Less | LessOrEquals)) =>
        {
            (min_result, max_result.map(|v| v + 1))
        }
        // If a local midnight maps to a UTC instant at or above the lower bound,
        // midnight in wall-clock seconds must be at least min_result + min_offset.
        // Binary inputs admit any i64 tick. At precision zero an extreme second
        // can overflow when converted to a local day or rounded down to midnight.
        "start_of_day" if precision != Some(0) && (1..i64::from(u32::MAX)).contains(&value) => (
            min_result.map(|v| (v + min_offset + SECONDS_PER_DAY - 1).div_euclid(SECONDS_PER_DAY)),
            max_result.map(|v| (v + max_offset).div_euclid(SECONDS_PER_DAY) + 1),
        ),
        _ => return None,
    };
    let bound = |day: i64, offset: i64, inclusive| {
        let seconds = day.checked_mul(SECONDS_PER_DAY)?.checked_sub(offset)?;
        let value = match precision {
            Some(p) => Value::Int64(seconds.checked_mul(ticks_per_second(p))?),
            None => Value::UInt64(u64::from(u32::try_from(seconds).ok()?)),
        };
        Some(RangeBound {
            value: EvalExpr::Literal(value),
            inclusive,
        })
    };
    let low = first.and_then(|day| bound(day, max_offset, true));
    let high = end.and_then(|day| bound(day, min_offset, false));
    Some((low, high))
}

/**
 * Add to `scan`, a scan of a system table whose columns start at register `base`, the
 * key terms `conjuncts` give: each conjunct that says a key column (or an `ALIAS` column
 * of one) equals one of some values that read no row (`database_name = 'main'`,
 * `object_name IN ('a', 'b')`, as [`key_values`] reads them) becomes a [`SystemKey`] of the
 * key column. A scan that already has terms keeps them (the leaf of a join's spine is
 * given its terms once).
 *
 * Every term is implied by its conjunct, so the scan's rows narrowed by the terms are a
 * superset of the rows the `WHERE` keeps, which stays the residual.
 *
 * # Examples
 *
 * ```ignore
 * // SELECT * FROM system.table_catalog WHERE database_name = 'main' AND table_name IN ('a', 'b')
 * add_system_keys(&mut scan, &conjuncts, 0);
 * // scan.keys: [SystemKey { column: 0 (database_name), .. }, SystemKey { column: 1 (object_name), .. }]
 * ```
 */
pub(crate) fn add_system_keys<'e>(
    scan: &mut SystemTableScan,
    conjuncts: impl IntoIterator<Item = &'e EvalExpr>,
    base: usize,
) {
    if !scan.keys.is_empty() {
        return;
    }
    let columns = scan.table.table().columns();
    let key_columns = scan.table.table().key_columns();
    let key_ty = DataType::String;
    for c in conjuncts {
        for (position, column) in columns.iter().enumerate() {
            let target = match column.alias_of {
                Some(target) => columns.iter().position(|c| c.name == target),
                None => Some(position),
            };
            let Some(key) = target.filter(|t| key_columns.contains(t)) else {
                continue;
            };
            if let Some(values) = key_values(c, base + position, &key_ty) {
                scan.keys.push(SystemKey {
                    column: key,
                    values,
                });
            }
        }
    }
}

/**
 * The conjuncts of `e` (`a AND b AND c` gives `a`, `b`, `c`), borrowed, with each
 * `BETWEEN` left whole: the key terms of a system table scan come from equalities only.
 */
pub(crate) fn conjuncts_of<'e>(e: &'e EvalExpr, out: &mut Vec<&'e EvalExpr>) {
    match e {
        EvalExpr::And(a, b) => {
            conjuncts_of(a, out);
            conjuncts_of(b, out);
        }
        other => out.push(other),
    }
}

/**
 * The values the key column at register `reg`, whose keys are of type `key_ty`, must
 * equal for `e` to pass, if `e` says so: `k = v` (either operand order) or `k IN (…)` not
 * negated, under the `Binary` collation, with values that read no row. A NULL literal
 * gives no values; a literal no key converts exactly from declines.
 */
fn key_values(e: &EvalExpr, reg: usize, key_ty: &DataType) -> Option<Vec<EvalExpr>> {
    if let EvalExpr::InList {
        negated,
        subject,
        set,
        items,
        ..
    } = e
    {
        // The binder converts the constant values to the subject's type (`set.values`) and
        // each item on the way (NULL where no value of the type equals it).
        let usable = !negated
            && is_column(subject, reg)
            && set.collation == Collation::Binary
            && &set.ty == key_ty
            && !items.iter().any(has_column_ref);
        return usable.then(|| {
            set.values
                .iter()
                .cloned()
                .map(EvalExpr::Literal)
                .chain(items.iter().cloned())
                .collect()
        });
    }
    let term = seek_term(e, reg)?;
    if term.op != ComparisonOp::Equals || term.null_safe {
        return None;
    }
    match term.value {
        EvalExpr::Literal(Value::Null) => Some(Vec::new()),
        EvalExpr::Literal(v) => {
            exact_key(v, term.value_ty, key_ty).map(|k| vec![EvalExpr::Literal(k)])
        }
        other if term.value_ty.base() == key_ty => Some(vec![other.clone()]),
        other => converted_key(other, term.value_ty, key_ty).map(|k| vec![k]),
    }
}

/** Resolve a declared column to its position in the logical row. */
pub fn col_reg(td: &TableDef, name: &str, _n: usize) -> Option<usize> {
    td.columns
        .iter()
        .position(|c| c.name.eq_ignore_ascii_case(name))
}

/**
 * A comparison `column op value` on the register `reg`, normalized so the column is on
 * the left (`5 < a` is `a > 5`), with the type of the value side. `None` for any other
 * term, for a value that reads the row, and for a comparison under a collation other
 * than `Binary` (the order of the keys).
 */
struct SeekTerm<'a> {
    /** The operator with the column on its left. */
    op: ComparisonOp,
    /** `IS` / `IS NOT`. */
    null_safe: bool,
    /** The value the column is compared with. */
    value: &'a EvalExpr,
    /** The value's static type. */
    value_ty: &'a DataType,
}

/** The [`SeekTerm`] `e` is on the register `reg`, if it is one (see the type). */
fn seek_term(e: &EvalExpr, reg: usize) -> Option<SeekTerm<'_>> {
    let EvalExpr::Compare {
        op,
        null_safe,
        call,
        left,
        right,
    } = e
    else {
        return None;
    };
    if call.source().collation != CompareCollation::from(Collation::Binary) {
        return None;
    }
    let types = call.arg_types();
    if is_column(left, reg) && !has_column_ref(right) {
        Some(SeekTerm {
            op: *op,
            null_safe: *null_safe,
            value: right,
            value_ty: &types[1],
        })
    } else if is_column(right, reg) && !has_column_ref(left) {
        Some(SeekTerm {
            op: flip(*op),
            null_safe: *null_safe,
            value: left,
            value_ty: &types[0],
        })
    } else {
        None
    }
}

/**
 * If `e` is a usable range comparison on the index column at register `col_reg`, whose
 * keys are of type `col_ty`, return `(side, bound, consume)`. A literal bound is the key
 * [`range_key`] gives (consumed); a runtime bound must be of `col_ty` already and is kept
 * in the residual (it may be NULL).
 */
fn match_index_range(
    e: &EvalExpr,
    col_reg: usize,
    col_ty: &DataType,
) -> Option<(Side, RangeBound, bool)> {
    let term = seek_term(e, col_reg)?;
    if term.null_safe {
        return None;
    }
    let (side, inclusive) = range_side(term.op)?;
    match term.value {
        // A NULL bound matches nothing (`col > NULL` is NULL) — leave it as a residual
        // filter rather than seeking with it.
        EvalExpr::Literal(Value::Null) => None,
        EvalExpr::Literal(v) => {
            let (key, inclusive) = range_key(v, term.value_ty, col_ty, &side, inclusive)?;
            Some((
                side,
                RangeBound {
                    value: EvalExpr::Literal(key),
                    inclusive,
                },
                true,
            ))
        }
        other if term.value_ty.base() == col_ty => Some((
            side,
            RangeBound {
                value: other.clone(),
                inclusive,
            },
            false,
        )),
        _ => None,
    }
}

/**
 * The side of a range the operator `op` (column on the left) bounds, and whether the
 * bound is inclusive; `None` for `=` and `!=`.
 */
fn range_side(op: ComparisonOp) -> Option<(Side, bool)> {
    Some(match op {
        ComparisonOp::Greater => (Side::Lo, false),
        ComparisonOp::GreaterOrEquals => (Side::Lo, true),
        ComparisonOp::Less => (Side::Hi, false),
        ComparisonOp::LessOrEquals => (Side::Hi, true),
        ComparisonOp::Equals | ComparisonOp::NotEquals => return None,
    })
}

/**
 * The value `v` of type `from` as a key of type `to`, when it converts exactly: the
 * conversion succeeds and converting back gives `v` again, so a key equals the
 * converted value exactly when it equals `v` in their common type. `None` otherwise
 * (`1.5` or `300` for an `Int8` key, `-1` for a `UInt64` one).
 */
pub(crate) fn exact_key(v: &Value, from: &DataType, to: &DataType) -> Option<Value> {
    let from = from.base();
    if from == to {
        return Some(v.clone());
    }
    // Comparing against a `FixedString` pads the shorter operand with zero bytes, while
    // `String` (and different-width `FixedString`) keys compare raw unpadded bytes.
    if matches!(from, DataType::FixedString(_)) || matches!(to, DataType::FixedString(_)) {
        return None;
    }
    // Comparing Decimal, DateTime64, or Time64 with a float casts both sides to Float64,
    // which is many-to-one beyond 53 bits of significand; narrowing a float literal back
    // to a single key value drops adjacent keys that round to the same Float64.
    if from.is_float()
        && (to.is_decimal() || matches!(to, DataType::DateTime64(..) | DataType::Time64(_)))
    {
        return None;
    }
    // Widening Date/Date32 keys to DateTime/DateTime64 is not injective (pre-epoch days
    // clamp in UTC+ zones, Date32 -> DateTime wraps u32, and Date32 -> DateTime64 saturates
    // at high precision), so narrowing a timestamp literal back to one date drops colliding
    // date keys.
    if matches!(to, DataType::Date | DataType::Date32)
        && matches!(from, DataType::DateTime(_) | DataType::DateTime64(..))
    {
        return None;
    }
    let key = Caster::new(from, to, CastMode::AccurateOrNull)
        .ok()?
        .cast(v.clone())
        .ok()?;
    if key.is_null() {
        return None;
    }
    let back = Caster::new(to, from, CastMode::Cast)
        .ok()?
        .cast(key.clone())
        .ok()?;
    (compare_values(from, &back, v, NullOrder::Greatest, Collation::Binary) == Ordering::Equal)
        .then_some(key)
}

/**
 * The key and inclusiveness of a range bound `col op v` (`side`, `inclusive`) on keys of
 * type `to`: the value itself when it converts exactly ([`exact_key`]); for an integer
 * key and a float bound, the bound rounded into the integers, inclusive (`>= 1.5` and
 * `> 1.5` are `>= 2`, `<= 1.5` and `< 1.5` are `<= 1`). `None` for any other bound, and
 * for a rounded bound outside the key type's range (`u8 < 300`), which leaves the term
 * to the residual.
 */
fn range_key(
    v: &Value,
    from: &DataType,
    to: &DataType,
    side: &Side,
    inclusive: bool,
) -> Option<(Value, bool)> {
    // Enum sorting keys are ordered by their numeric codes, whereas comparing an Enum
    // against a string orders lexicographically by member name.
    if to.is_enum() && from.base().is_string_or_fixed_string() {
        return None;
    }
    if let Some(key) = exact_key(v, from, to) {
        return Some((key, inclusive));
    }
    let (Value::Float64(f), true) = (v, to.is_integer()) else {
        return None;
    };
    if f.is_nan() {
        return None;
    }
    let rounded = match side {
        Side::Lo => f.ceil(),
        Side::Hi => f.floor(),
    };
    let key = exact_key(&Value::Float64(rounded), &DataType::Float64, to)?;
    Some((key, true))
}

/**
 * The runtime value `value` of type `from` converted to a key of type `to`, NULL where no
 * key equals it (an equality seek of NULL reaches no row it keeps).
 *
 * Only type pairs where SQL comparison is total and `AccurateOrNull` is exact and
 * infallible (never throws and never falls back to unconditional `Kernel::fail()`) are
 * converted; all other pairs decline so the scan falls back to the residual comparison.
 */
fn converted_key(value: &EvalExpr, from: &DataType, to: &DataType) -> Option<EvalExpr> {
    let from_base = from.base();
    let safe_pair = (from_base.is_number() && to.is_number())
        || matches!(
            (from_base, to),
            (DataType::IPv4, DataType::IPv6)
                | (DataType::IPv6, DataType::IPv4)
                | (DataType::Date, DataType::Date32)
        );
    if !safe_pair {
        return None;
    }
    let caster = Caster::new(from, to, CastMode::AccurateOrNull).ok()?;
    if caster.is_identity() {
        return Some(value.clone());
    }
    Some(EvalExpr::Cast {
        caster: Arc::new(caster),
        operand: Box::new(value.clone()),
    })
}

// ---------------------------------------------------------------------------
// Shared conjunct helpers.
// ---------------------------------------------------------------------------

/** Which end of a range a bound constrains. */
enum Side {
    /** A lower bound (`>` / `>=`). */
    Lo,
    /** An upper bound (`<` / `<=`). */
    Hi,
}

/** Whether moving a bound expression across a row selection preserves its errors and values. */
pub fn safe_to_defer(e: &EvalExpr) -> bool {
    use coordinator_types::ArithmeticOp;
    let comparison = |args: &[DataType]| {
        args[0].remove_nullable() == args[1].remove_nullable()
            || args
                .iter()
                .all(|t| t.remove_nullable().number_size().is_some())
    };
    match e {
        EvalExpr::Literal(_) => true,
        EvalExpr::And(left, right) | EvalExpr::Or(left, right) => {
            safe_to_defer(left) && safe_to_defer(right)
        }
        EvalExpr::Concat { left, right } => safe_to_defer(left) && safe_to_defer(right),
        EvalExpr::Arith {
            op: ArithmeticOp::Plus | ArithmeticOp::Minus | ArithmeticOp::Multiply,
            call,
            left,
            right,
        } => {
            call.arg_types()
                .iter()
                .chain(std::iter::once(call.result_type()))
                .all(|t| {
                    matches!(
                        t.remove_nullable(),
                        DataType::UInt8
                            | DataType::UInt16
                            | DataType::UInt32
                            | DataType::UInt64
                            | DataType::Int8
                            | DataType::Int16
                            | DataType::Int32
                            | DataType::Int64
                            | DataType::Float16
                            | DataType::Float32
                            | DataType::Float64
                    )
                })
                && safe_to_defer(left)
                && safe_to_defer(right)
        }
        EvalExpr::Cast { caster, operand } if caster.is_identity() => safe_to_defer(operand),
        EvalExpr::Case {
            operand: None,
            whens,
            else_expr,
            ..
        } => {
            whens.iter().all(|arm| {
                arm.cmp.is_none() && safe_to_defer(&arm.when) && safe_to_defer(&arm.then)
            }) && else_expr.as_deref().is_none_or(safe_to_defer)
        }
        EvalExpr::IsNull(arg) | EvalExpr::NotNull(arg) => safe_to_defer(arg),
        EvalExpr::Func { kernel, args, .. }
            if matches!(kernel.signature(), Some(("l2_distance", [DataType::Array(a), DataType::Array(b)], _))
                if **a == DataType::Float64 && **b == DataType::Float64) =>
        {
            // A fixed, equal dimension rules out the distance kernel's length error.
            // Only direct numeric vector elements can pass through the row selection.
            let dimension = |expr: &EvalExpr| match expr {
                EvalExpr::Array(items)
                    if items.iter().all(|item| {
                        matches!(
                            item,
                            EvalExpr::Column(_) | EvalExpr::Literal(Value::Float64(_))
                        )
                    }) =>
                {
                    Some(items.len())
                }
                EvalExpr::Literal(Value::Array(items))
                    if items.iter().all(|v| matches!(v, Value::Float64(_))) =>
                {
                    Some(items.len())
                }
                _ => None,
            };
            matches!(args.as_slice(), [left, right]
                if dimension(left).zip(dimension(right)).is_some_and(|(a, b)| a == b))
        }
        EvalExpr::Func { .. } if prewhere_safe(e) => true,
        EvalExpr::Func { func, kernel, args } => {
            // ASCII case conversion and string concatenation are total on statically typed string inputs.
            func.deterministic()
                && kernel.signature().is_some_and(|(name, types, _)| {
                    ((name.eq_ignore_ascii_case("lower") || name.eq_ignore_ascii_case("upper"))
                        && types.len() == 1
                        && types[0].base().is_string_or_fixed_string())
                        || (name.eq_ignore_ascii_case("concat")
                            && !types.is_empty()
                            && types.iter().all(|t| t.base().is_string_or_fixed_string()))
                })
                && args.iter().all(safe_to_defer)
        }
        EvalExpr::Compare {
            call, left, right, ..
        } => comparison(call.arg_types()) && safe_to_defer(left) && safe_to_defer(right),
        EvalExpr::Between {
            subject,
            low,
            high,
            ge,
            le,
            ..
        } => {
            comparison(ge.arg_types())
                && comparison(le.arg_types())
                && safe_to_defer(subject)
                && safe_to_defer(low)
                && safe_to_defer(high)
        }
        _ => prewhere_safe(e),
    }
}

/** A native unsigned remainder with a nonzero literal has no error path. */
fn safe_unsigned_remainder(e: &EvalExpr) -> bool {
    let EvalExpr::Arith {
        op: coordinator_types::ArithmeticOp::Modulo,
        call,
        left,
        right,
    } = e
    else {
        return false;
    };
    matches!(left.as_ref(), EvalExpr::Column(_))
        && matches!(right.as_ref(), EvalExpr::Literal(Value::UInt64(value)) if *value != 0)
        && call
            .arg_types()
            .iter()
            .chain(std::iter::once(call.result_type()))
            .all(|ty| {
                matches!(
                    ty.remove_nullable(),
                    DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
                )
            })
}

/**
 * Return `true` when `e` is a deterministic, infallible string expression over columns and
 * literal arguments, safe to evaluate inside storage `PREWHERE` and part-level string bounds.
 */
fn prewhere_safe_string_expr(e: &EvalExpr) -> bool {
    match e {
        EvalExpr::Column(_) | EvalExpr::Literal(_) => true,
        EvalExpr::Func { func, kernel, args } => {
            if !func.deterministic() {
                return false;
            }
            let Some((name, types, _)) = kernel.signature() else {
                return false;
            };
            let Some((first, rest)) = args.split_first() else {
                return false;
            };
            if !types
                .first()
                .is_some_and(|ty| ty.base().is_string_or_fixed_string())
            {
                return false;
            }
            matches!(
                name,
                "lower"
                    | "upper"
                    | "left"
                    | "right"
                    | "length"
                    | "length_utf8"
                    | "octet_length"
                    | "byte_size"
                    | "starts_with"
                    | "ends_with"
                    | "position"
                    | "position_case_insensitive"
            ) && prewhere_safe_string_expr(first)
                && rest.iter().all(|arg| matches!(arg, EvalExpr::Literal(_)))
        }
        _ => false,
    }
}

/** Expressions safe to evaluate in storage, without a session or observable conversion errors. */
pub fn prewhere_safe(e: &EvalExpr) -> bool {
    match e {
        EvalExpr::Literal(
            Value::Null | Value::UInt64(_) | Value::Int64(_) | Value::Float64(_) | Value::String(_),
        )
        | EvalExpr::Column(_) => true,
        EvalExpr::Arith {
            op:
                coordinator_types::ArithmeticOp::Plus
                | coordinator_types::ArithmeticOp::Minus
                | coordinator_types::ArithmeticOp::Multiply,
            left,
            right,
            ..
        } => safe_to_defer(e) && prewhere_safe(left) && prewhere_safe(right),
        EvalExpr::Arith { .. } => safe_unsigned_remainder(e),
        EvalExpr::IsNull(operand) | EvalExpr::NotNull(operand) => prewhere_safe(operand),
        EvalExpr::Compare {
            left, right, call, ..
        } => {
            let args = call.arg_types();
            let simple = |e: &EvalExpr| {
                matches!(e, EvalExpr::Literal(_) | EvalExpr::Column(_))
                    || (matches!(e, EvalExpr::Arith { .. }) && prewhere_safe(e))
                    || (matches!(e, EvalExpr::Func { .. }) && prewhere_safe_string_expr(e))
            };
            simple(left)
                && simple(right)
                && args.len() == 2
                && (args[0].remove_nullable() == args[1].remove_nullable()
                    || args
                        .iter()
                        .all(|t| t.remove_nullable().number_size().is_some()))
        }
        EvalExpr::Between {
            subject,
            low,
            high,
            ge,
            le,
            ..
        } => {
            let simple = |e: &EvalExpr| {
                matches!(e, EvalExpr::Literal(_) | EvalExpr::Column(_))
                    || (matches!(e, EvalExpr::Arith { .. }) && prewhere_safe(e))
            };
            let compat = |args: &[DataType]| {
                args.len() == 2
                    && (args[0].remove_nullable() == args[1].remove_nullable()
                        || args
                            .iter()
                            .all(|t| t.remove_nullable().number_size().is_some()))
            };
            simple(subject)
                && simple(low)
                && simple(high)
                && compat(ge.arg_types())
                && compat(le.arg_types())
        }
        EvalExpr::And(left, right) | EvalExpr::Or(left, right) => {
            prewhere_safe(left) && prewhere_safe(right)
        }
        EvalExpr::InList { subject, items, .. } => {
            (matches!(subject.as_ref(), EvalExpr::Column(_))
                || matches!(
                    subject.as_ref(),
                    EvalExpr::Tuple(elements)
                        if !elements.is_empty()
                            && elements.iter().all(|e| matches!(e, EvalExpr::Column(_)))
                ))
                && items.is_empty()
        }
        EvalExpr::Like {
            subject,
            prepared: Some(_),
            ..
        } => prewhere_safe_string_expr(subject),
        EvalExpr::Func { .. } => {
            coordinator_expr::constant_string_prefix(e)
                .is_some_and(|(subject, _)| matches!(subject, EvalExpr::Column(_)))
                || prewhere_safe_string_expr(e)
        }
        _ => false,
    }
}

fn flatten_and(e: EvalExpr, out: &mut Vec<EvalExpr>) {
    match e {
        EvalExpr::And(a, b) => {
            flatten_and(*a, out);
            flatten_and(*b, out);
        }
        other => out.push(other),
    }
}

pub(crate) fn expand_betweens(conjuncts: Vec<EvalExpr>) -> Vec<EvalExpr> {
    let mut out = Vec::with_capacity(conjuncts.len());
    for c in conjuncts {
        match c {
            EvalExpr::Between {
                negated: false,
                subject,
                low,
                high,
                ge,
                le,
            } if matches!(subject.as_ref(), EvalExpr::Column(_)) => {
                out.push(EvalExpr::Compare {
                    op: ComparisonOp::GreaterOrEquals,
                    null_safe: false,
                    call: ge,
                    left: subject.clone(),
                    right: low,
                });
                out.push(EvalExpr::Compare {
                    op: ComparisonOp::LessOrEquals,
                    null_safe: false,
                    call: le,
                    left: subject,
                    right: high,
                });
            }
            other => out.push(other),
        }
    }
    out
}

/** Re-combine conjuncts into a single `AND` chain (`None` when empty). */
fn rebuild_and(conjuncts: Vec<EvalExpr>) -> Option<EvalExpr> {
    let mut it = conjuncts.into_iter();
    let mut acc = it.next()?;
    for c in it {
        acc = EvalExpr::And(Box::new(acc), Box::new(c));
    }
    Some(acc)
}

/** True if `e` is exactly `Column(reg)`. */
fn is_column(e: &EvalExpr, reg: usize) -> bool {
    matches!(e, EvalExpr::Column(r) if *r == reg)
}

/** Flip a comparison so `c OP col` becomes `col OP' c`. */
pub(crate) fn flip(op: ComparisonOp) -> ComparisonOp {
    match op {
        ComparisonOp::Less => ComparisonOp::Greater,
        ComparisonOp::LessOrEquals => ComparisonOp::GreaterOrEquals,
        ComparisonOp::Greater => ComparisonOp::Less,
        ComparisonOp::GreaterOrEquals => ComparisonOp::LessOrEquals,
        ComparisonOp::Equals => ComparisonOp::Equals,
        ComparisonOp::NotEquals => ComparisonOp::NotEquals,
    }
}

fn has_column_ref(e: &EvalExpr) -> bool {
    match e {
        EvalExpr::Column(_) => true,
        EvalExpr::Literal(_) | EvalExpr::Now(_) => false,
        EvalExpr::ScalarSubquery(_)
        | EvalExpr::Exists { .. }
        | EvalExpr::InSubquery { .. }
        | EvalExpr::InSubqueryRow { .. } => true,
        EvalExpr::Unary { operand, .. }
        | EvalExpr::Cast { operand, .. }
        | EvalExpr::Subcolumn { operand, .. } => has_column_ref(operand),
        EvalExpr::Arith { left, right, .. }
        | EvalExpr::Concat { left, right }
        | EvalExpr::Compare { left, right, .. }
        | EvalExpr::NullIf { left, right, .. } => has_column_ref(left) || has_column_ref(right),
        EvalExpr::And(a, b) | EvalExpr::Or(a, b) => has_column_ref(a) || has_column_ref(b),
        EvalExpr::IsNull(x) | EvalExpr::NotNull(x) => has_column_ref(x),
        EvalExpr::Between {
            subject, low, high, ..
        } => has_column_ref(subject) || has_column_ref(low) || has_column_ref(high),
        EvalExpr::InList { subject, items, .. } => {
            has_column_ref(subject) || items.iter().any(has_column_ref)
        }
        EvalExpr::Logic { args: items, .. }
        | EvalExpr::Coalesce(items)
        | EvalExpr::Array(items)
        | EvalExpr::Tuple(items)
        | EvalExpr::Func { args: items, .. } => items.iter().any(has_column_ref),
        EvalExpr::HigherOrderFunc { args, lambdas, .. } => {
            args.iter().any(has_column_ref)
                || lambdas.iter().any(|lambda| has_column_ref(&lambda.body))
        }
        EvalExpr::Map(pairs) => pairs
            .iter()
            .any(|(k, v)| has_column_ref(k) || has_column_ref(v)),
        EvalExpr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            operand.as_deref().is_some_and(has_column_ref)
                || whens
                    .iter()
                    .any(|w| has_column_ref(&w.when) || has_column_ref(&w.then))
                || else_expr.as_deref().is_some_and(has_column_ref)
        }
        EvalExpr::Like {
            subject,
            pattern,
            escape,
            ..
        } => {
            has_column_ref(subject)
                || has_column_ref(pattern)
                || escape.as_deref().is_some_and(has_column_ref)
        }
    }
}

/** Resolve primary bounds for an aggregate projection before the query starts. */
pub fn literal_key_ranges(terms: &[KeyTerm]) -> Option<Vec<(PrefixEnd, PrefixEnd)>> {
    key_ranges_with(terms, |expr| match expr {
        EvalExpr::Literal(value) => Ok(value.clone()),
        _ => Err(Error::internal(
            "projection comparison needs a literal key bound",
        )),
    })
    .ok()
    .flatten()
}

pub fn key_ranges_with(
    terms: &[KeyTerm],
    mut value_of: impl FnMut(&EvalExpr) -> Result<Value>,
) -> Result<Option<Vec<(PrefixEnd, PrefixEnd)>>> {
    if let [KeyTerm::Union(branches)] = terms {
        let mut ranges = Vec::new();
        for branch in branches {
            if let Some(ends) = range_branch(branch, &mut value_of)? {
                ranges.extend(ends);
            }
        }
        return Ok((!ranges.is_empty()).then_some(ranges));
    }
    range_branch(terms, &mut value_of)
}

fn range_branch(
    terms: &[KeyTerm],
    value_of: &mut impl FnMut(&EvalExpr) -> Result<Value>,
) -> Result<Option<Vec<(PrefixEnd, PrefixEnd)>>> {
    let mut prefixes: Vec<Vec<Value>> = vec![Vec::new()];
    let mut range: Option<(RangeEnd, RangeEnd)> = None;
    for term in terms {
        match term {
            KeyTerm::Union(_) => unreachable!("unions contain only ordinary key terms"),
            KeyTerm::Values(exprs) => {
                let mut values = Vec::with_capacity(exprs.len());
                for expr in exprs {
                    let v = value_of(expr)?;
                    if !v.is_null() {
                        values.push(v);
                    }
                }
                if values.is_empty() {
                    return Ok(None);
                }
                prefixes = prefixes
                    .iter()
                    .flat_map(|p| {
                        values.iter().map(move |v| {
                            let mut q = Vec::with_capacity(p.len() + 1);
                            q.extend_from_slice(p);
                            q.push(v.clone());
                            q
                        })
                    })
                    .collect();
            }
            KeyTerm::Range { low, high } => {
                let mut bound = |b: &Option<RangeBound>| -> Result<Option<RangeEnd>> {
                    let Some(b) = b else { return Ok(Some(None)) };
                    let v = value_of(&b.value)?;
                    Ok((!v.is_null()).then_some(Some((v, b.inclusive))))
                };
                let (Some(low), Some(high)) = (bound(low)?, bound(high)?) else {
                    return Ok(None);
                };
                range = Some((low, high));
            }
        }
    }
    // The ends of each range, owned here and borrowed by the request.
    let mut ends: Vec<(PrefixEnd, PrefixEnd)> = Vec::new();
    if !terms.is_empty() {
        for prefix in prefixes {
            let end = |b: &RangeEnd| match b {
                Some((v, inclusive)) => {
                    let mut values = prefix.clone();
                    values.push(v.clone());
                    Some((values, *inclusive))
                }
                None => (!prefix.is_empty()).then(|| (prefix.clone(), true)),
            };
            ends.push(match &range {
                Some((low, high)) => (end(low), end(high)),
                None => (end(&None), end(&None)),
            });
        }
    }
    Ok(Some(ends))
}

/** One end of a key term's range: the bound's value and whether it is inclusive; `None` for no bound. */
type RangeEnd = Option<(Value, bool)>;

/** One end of a key range as the scan owns it: the key prefix's values and whether it is inclusive. */
pub type PrefixEnd = Option<(Vec<Value>, bool)>;

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_types::time::TimeZone;

    #[test]
    fn exact_key_declines_lossy_float_and_non_injective_date_narrowings() {
        let dec = DataType::decimal(20, 0).unwrap();
        let f = Value::Float64(9_007_199_254_740_992.0);
        assert!(exact_key(&f, &DataType::Float64, &dec).is_none());
        assert!(range_key(&f, &DataType::Float64, &dec, &Side::Hi, true).is_none());

        let dt64 = DataType::DateTime64(9, None);
        assert!(exact_key(&f, &DataType::Float64, &dt64).is_none());
        let t64 = DataType::Time64(9);
        assert!(exact_key(&Value::Float64(1.0), &DataType::Float64, &t64).is_none());

        // Date -> DateTime in UTC+ zones collapses pre-epoch days (1970-01-01 == 1970-01-02).
        let tokyo = TimeZone::get("Asia/Tokyo").unwrap();
        let dt_tokyo = DataType::DateTime(Some(tokyo));
        assert!(exact_key(&Value::UInt64(54_000), &dt_tokyo, &DataType::Date).is_none());
        assert!(exact_key(&Value::UInt64(54_000), &dt_tokyo, &DataType::Date32).is_none());

        // Exact integer/float comparisons remain usable.
        assert_eq!(
            exact_key(&Value::Float64(42.0), &DataType::Float64, &DataType::Int64),
            Some(Value::Int64(42))
        );
    }

    #[test]
    fn converted_key_declines_throwing_failing_or_lossy_runtime_casts() {
        let expr = EvalExpr::Literal(Value::Int64(1));
        let dec = DataType::decimal(38, 0).unwrap();
        let enum8 = DataType::from_name("Enum8('a' = 1)").unwrap();

        // Int128 -> Decimal produces Kernel::fail() in AccurateOrNull and would drop all rows.
        assert!(converted_key(&expr, &DataType::Int128, &dec).is_none());
        // Float -> Decimal loses precision beyond 53 bits.
        assert!(converted_key(&expr, &DataType::Float64, &dec).is_none());
        // Casting into Enum throws UNKNOWN_ELEMENT_OF_ENUM even in AccurateOrNull.
        assert!(converted_key(&expr, &DataType::String, &enum8).is_none());
        assert!(converted_key(&expr, &DataType::Int64, &enum8).is_none());
        // Decimal -> Int throws DECIMAL_OVERFLOW on out-of-range runtime values.
        assert!(converted_key(&expr, &dec, &DataType::Int64).is_none());
        // DateTime -> Date is non-injective in UTC+ zones.
        assert!(converted_key(&expr, &DataType::DateTime(None), &DataType::Date).is_none());

        // Safe exact/infallible pairs continue to produce a converted key seek.
        assert!(converted_key(&expr, &DataType::Int64, &DataType::Int32).is_some());
        assert!(converted_key(&expr, &DataType::Float64, &DataType::Int64).is_some());
        assert!(converted_key(&expr, &DataType::IPv6, &DataType::IPv4).is_some());
        assert!(converted_key(&expr, &DataType::Date, &DataType::Date32).is_some());
    }
}
