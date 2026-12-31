/*!
 * PREWHERE and runtime-filter stage scheduling, part-level predicate bounds analysis,
 * and adaptive multi-stage predicate cost sampling ([`ReadStage`], [`StageSample`]).
 */

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering as AtomicOrder};

use coordinator_columns::{
    Block as ColumnBlock, BlockSchema as ColumnBlockSchema, Column, ColumnBuffer,
};
use coordinator_storage::RuntimeFilterBinding;
use coordinator_types::{DataType, Value};

use super::ReadSchema;

const SAMPLE_GRANULES: u32 = 16;

pub(super) struct ReadStage {
    pub(super) sample_index: usize,
    pub(super) positions: Vec<usize>,
    pub(super) predicate: Option<coordinator_expr::EvalExpr>,
    pub(super) runtime_filters: Vec<RuntimeFilterBinding>,
    pub(super) opened: Option<Range<usize>>,
    pub(super) bytes_per_row: f64,
    pub(super) benefit: f64,
    /** Whether this single-column filter stage may defer column materialization via encoded PREWHERE pushdown. */
    pub(super) can_defer: bool,
}

impl ReadStage {
    pub(super) fn payload(positions: Vec<usize>, sample_index: usize) -> Self {
        Self {
            sample_index,
            positions,
            predicate: None,
            runtime_filters: Vec::new(),
            opened: None,
            bytes_per_row: 0.0,
            benefit: 0.0,
            can_defer: false,
        }
    }

    #[inline]
    pub(super) fn has_filter(&self) -> bool {
        self.predicate.is_some() || !self.runtime_filters.is_empty()
    }
}

/** Sample the same predicate order across short parallel morsels before ranking by cost. */
pub(crate) struct StageSample {
    started: AtomicU32,
    pub(super) completed: AtomicU32,
    // Upper bits count evaluated granules. Lower bits count avoided reads of whole granules.
    pub(super) counts: Box<[AtomicU64]>,
}

impl StageSample {
    pub(super) fn new(stages: usize) -> Self {
        Self {
            started: AtomicU32::new(0),
            completed: AtomicU32::new(0),
            counts: (0..stages).map(|_| AtomicU64::new(0)).collect(),
        }
    }

    pub(super) fn start(&self) -> bool {
        self.started
            .try_update(AtomicOrder::Relaxed, AtomicOrder::Relaxed, |n| {
                (n < SAMPLE_GRANULES).then_some(n + 1)
            })
            .is_ok()
    }

    pub(super) fn apply(&self, stages: &mut [ReadStage]) -> bool {
        if self.completed.load(AtomicOrder::Acquire) < SAMPLE_GRANULES {
            return false;
        }
        let predicates = stages.len() - 1;
        for stage in &mut stages[..predicates] {
            let count = self.counts[stage.sample_index].load(AtomicOrder::Relaxed);
            let checked = count >> 32;
            if checked < 4 {
                return true;
            }
            let rejected = count as u32;
            stage.benefit = f64::from(rejected) / checked as f64 / stage.bytes_per_row.max(1e-6);
        }
        stages[..predicates].sort_by(|a, b| b.benefit.total_cmp(&a.benefit));
        true
    }
}

/** Resolve a predicate only when the stored values prove one answer for the entire part. */
pub(super) fn part_predicate(
    expr: &coordinator_expr::EvalExpr,
    schema: &ReadSchema,
    meta: &crate::part::meta::PartMeta,
) -> Option<bool> {
    if meta.patch_bytes != 0 || !schema.pending.is_empty() {
        return None;
    }
    let [necessary, possible] = predicate_bounds(expr, schema, meta)?;
    (necessary == possible).then_some(necessary)
}

/**
 * Evaluate a single-column `PREWHERE` predicate over a part's verified repeating
 * `string_cycle` values so constant-true and constant-false string filters (`=`, `!=`,
 * `LIKE`, `ILIKE`, `right()`, `left()`, `lower()`, `upper()`, `position()`,
 * `position_case_insensitive()`, `starts_with()`, `ends_with()`, `length()`, etc.) resolve
 * at part granularity without reading any granules.
 */
fn string_cycle_predicate_bounds(
    expr: &coordinator_expr::EvalExpr,
    schema: &ReadSchema,
    meta: &crate::part::meta::PartMeta,
) -> Option<[bool; 2]> {
    let refs = coordinator_expr::column_refs(expr);
    let &position = refs.first()?;
    if !refs[1..].iter().all(|&col| col == position) {
        return None;
    }
    let column = unchanged_column(position, schema, meta)?;
    if column.ty != DataType::String || column.string_cycle.is_empty() {
        return None;
    }
    let rows = column.string_cycle.len().min(meta.rows as usize);
    if rows == 0 {
        return None;
    }
    let mut buffer = ColumnBuffer::new(&DataType::String);
    buffer.reserve(rows);
    for value in &column.string_cycle[..rows] {
        buffer.push_bytes(value).ok()?;
    }
    let mut types = vec![DataType::UInt8; position + 1];
    types[position] = DataType::String;
    let mut columns = vec![None; position + 1];
    columns[position] = Some(Column::new(Arc::new(buffer)));
    let block = ColumnBlock::new(Arc::new(ColumnBlockSchema::new(types)), columns, rows).ok()?;
    let mask = coordinator_expr::eval_block_prewhere(expr, &block).ok()?;
    let mut all_true = true;
    let mut any_true = false;
    for row in 0..rows {
        let is_true = mask.truth(row) == Some(true);
        all_true &= is_true;
        any_true |= is_true;
        if !all_true && any_true {
            return Some([false, true]);
        }
    }
    Some([all_true, any_true])
}

/** Lower and upper boolean bounds for a total, non-nullable predicate. */
fn predicate_bounds(
    expr: &coordinator_expr::EvalExpr,
    schema: &ReadSchema,
    meta: &crate::part::meta::PartMeta,
) -> Option<[bool; 2]> {
    use coordinator_expr::EvalExpr;
    use coordinator_types::ComparisonOp;
    if let EvalExpr::And(left, right) = expr {
        let left_bounds = predicate_bounds(left, schema, meta);
        if matches!(left_bounds, Some([false, false])) {
            return Some([false, false]);
        }
        let right_bounds = predicate_bounds(right, schema, meta);
        if matches!(right_bounds, Some([false, false])) {
            return Some([false, false]);
        }
        let [always, maybe] = left_bounds?;
        let [rhs_always, rhs_maybe] = right_bounds?;
        return Some([always && rhs_always, maybe && rhs_maybe]);
    }
    if let EvalExpr::Or(left, right) = expr {
        let left_bounds = predicate_bounds(left, schema, meta);
        if matches!(left_bounds, Some([true, true])) {
            return Some([true, true]);
        }
        let right_bounds = predicate_bounds(right, schema, meta);
        if matches!(right_bounds, Some([true, true])) {
            return Some([true, true]);
        }
        if matches!(
            (left_bounds, right_bounds),
            (Some([false, false]), Some([false, false]))
        ) {
            return Some([false, false]);
        }
        return None;
    }
    if let Some(bounds) = string_cycle_predicate_bounds(expr, schema, meta) {
        return Some(bounds);
    }
    let EvalExpr::Compare {
        op,
        left,
        right,
        call,
        null_safe: false,
    } = expr
    else {
        return None;
    };
    let [left_min, left_max] = numeric_bounds(left, schema, meta)?;
    let [right_min, right_max] = numeric_bounds(right, schema, meta)?;
    if matches!(op, ComparisonOp::Equals | ComparisonOp::NotEquals)
        && (left_min != left_max || right_min != right_max)
    {
        return Some([false, true]);
    }
    let low = coordinator_types::truth(&call.apply(&[left_min, right_max]).ok()?)?;
    let high = coordinator_types::truth(&call.apply(&[left_max, right_min]).ok()?)?;
    Some([low && high, low || high])
}

pub(super) fn unchanged_column<'a>(
    position: usize,
    schema: &ReadSchema,
    meta: &'a crate::part::meta::PartMeta,
) -> Option<&'a crate::part::meta::ColumnMeta> {
    let def = schema.shape.def.columns.get(position)?;
    let stored = &meta.columns[meta.find_column(&def.name, position)?];
    (!stored.expired && stored.ty == def.data_type && def.generated.is_none()).then_some(stored)
}

/** Stored bounds for an unchanged numeric column of this table definition. */
pub(crate) fn column_bounds(
    position: usize,
    schema: &ReadSchema,
    meta: &crate::part::meta::PartMeta,
) -> Option<[Value; 2]> {
    let stored = unchanged_column(position, schema, meta)?;
    let words = stored.bounds?;
    match stored.ty {
        DataType::UInt64 => Some(words.map(Value::UInt64)),
        DataType::Int64 => Some(words.map(|v| Value::Int64(v as i64))),
        DataType::Float64 if words.iter().all(|&v| f64::from_bits(v).is_finite()) => {
            Some(words.map(|v| Value::Float64(f64::from_bits(v))))
        }
        _ => None,
    }
}

/** Include every result of a finite floating-point sum or difference, and of a
 * remainder by a positive unsigned constant. Unsupported operations retain their scan. */
fn numeric_bounds(
    expr: &coordinator_expr::EvalExpr,
    schema: &ReadSchema,
    meta: &crate::part::meta::PartMeta,
) -> Option<[Value; 2]> {
    use coordinator_expr::EvalExpr;
    use coordinator_types::ArithmeticOp;
    match expr {
        EvalExpr::Literal(value @ (Value::UInt64(_) | Value::Int64(_) | Value::Float64(_))) => {
            if matches!(value, Value::Float64(v) if !v.is_finite()) {
                return None;
            }
            Some([value.clone(), value.clone()])
        }
        EvalExpr::Column(position) => column_bounds(*position, schema, meta),
        EvalExpr::Arith {
            op: ArithmeticOp::Modulo,
            call,
            left,
            right,
        } if call.result_type().is_unsigned_integer()
            && call.arg_types().iter().all(DataType::is_unsigned_integer) =>
        {
            let EvalExpr::Literal(Value::UInt64(divisor)) = right.as_ref() else {
                return None;
            };
            // Only describe a dividend whose entire evaluation is known to be safe.
            let [Value::UInt64(_), Value::UInt64(hi)] = numeric_bounds(left, schema, meta)? else {
                return None;
            };
            Some([
                Value::UInt64(0),
                Value::UInt64(hi.min(divisor.checked_sub(1)?)),
            ])
        }
        EvalExpr::Arith {
            op: op @ (ArithmeticOp::Plus | ArithmeticOp::Minus),
            left,
            right,
            call,
        } if *call.result_type() == DataType::Float64 => {
            let [lo, hi] = numeric_bounds(left, schema, meta)?;
            let [mut a, mut b] = numeric_bounds(right, schema, meta)?;
            if *op == ArithmeticOp::Minus {
                std::mem::swap(&mut a, &mut b);
            }
            let bounds = [call.apply(&[lo, a]).ok()?, call.apply(&[hi, b]).ok()?];
            bounds
                .iter()
                .all(|v| matches!(v, Value::Float64(f) if f.is_finite()))
                .then_some(bounds)
        }
        _ => None,
    }
}

pub(super) fn read_stages(
    read: &[usize],
    predicate: Option<&coordinator_expr::EvalExpr>,
    runtime_filters: &[RuntimeFilterBinding],
    meta: Option<&crate::part::meta::PartMeta>,
    point_suffix: Option<usize>,
    schema: &ReadSchema,
) -> Vec<ReadStage> {
    fn flatten(
        expr: &coordinator_expr::EvalExpr,
        out: &mut Vec<(coordinator_expr::EvalExpr, Vec<usize>)>,
    ) {
        if let coordinator_expr::EvalExpr::And(left, right) = expr
            && coordinator_expr::float_range(expr).is_none()
        {
            flatten(left, out);
            flatten(right, out);
        } else {
            let mut refs = coordinator_expr::column_refs(expr);
            refs.sort_unstable();
            refs.dedup();
            out.push((expr.clone(), refs));
        }
    }
    let mut pending = Vec::new();
    if let Some(expr) = predicate {
        flatten(expr, &mut pending);
    }
    let mut remaining = read.to_vec();
    let mut rf_groups: Vec<(usize, Vec<RuntimeFilterBinding>)> = Vec::new();
    for rf in runtime_filters {
        if rf.filter.is_bypassed() || rf.column >= schema.shape.def.columns.len() {
            continue;
        }
        if !schema.shape.def.stores_column(rf.column) {
            continue;
        }
        let col_ty = &schema.shape.def.columns[rf.column].data_type;
        if !rf.filter.is_compatible_with(col_ty) {
            continue;
        }
        if let Some((_, list)) = rf_groups.iter_mut().find(|(c, _)| *c == rf.column) {
            list.push(rf.clone());
        } else {
            rf_groups.push((rf.column, vec![rf.clone()]));
        }
    }
    let mut stages: Vec<ReadStage> = Vec::with_capacity(rf_groups.len() + pending.len() + 1);
    for (col, filters) in &rf_groups {
        let sample_index = stages.len();
        let positions = remaining.extract_if(.., |p| *p == *col).collect();
        stages.push(ReadStage {
            sample_index,
            positions,
            predicate: None,
            runtime_filters: filters.clone(),
            opened: None,
            bytes_per_row: 0.0,
            benefit: 0.0,
            can_defer: false,
        });
    }
    for (expr, refs) in pending {
        // Combine multiple single-column conjuncts targeting the same column (such as
        // `v02 >= 400` and `v02 <= 800` expanded from a second `BETWEEN`, or a conjunct on
        // a runtime-filter key column) into one stage so the stage keeps its direct column
        // fast path and avoids reading non-filter columns prematurely.
        if let [col] = refs.as_slice()
            && let Some(existing) = stages
                .iter_mut()
                .find(|stage| stage.positions.as_slice() == [*col] && stage.has_filter())
        {
            existing.predicate = Some(match existing.predicate.take() {
                Some(prev) => coordinator_expr::EvalExpr::And(Box::new(prev), Box::new(expr)),
                None => expr,
            });
            continue;
        }
        let sample_index = stages.len();
        let positions = remaining.extract_if(.., |p| refs.contains(p)).collect();
        stages.push(ReadStage {
            sample_index,
            positions,
            predicate: Some(expr),
            runtime_filters: Vec::new(),
            opened: None,
            bytes_per_row: 0.0,
            benefit: 0.0,
            can_defer: false,
        });
    }
    // A single-column filter stage whose column is not referenced by any other filter stage
    // can safely evaluate encoded PREWHERE pushdowns and defer materialization until after
    // all filter stages complete.
    let filter_count = stages.len();
    for i in 0..filter_count {
        if stages[i].positions.len() != 1 || !stages[i].runtime_filters.is_empty() {
            continue;
        }
        let Some(predicate) = stages[i].predicate.as_ref() else {
            continue;
        };
        let col = stages[i].positions[0];
        let pred_refs = coordinator_expr::column_refs(predicate);
        if pred_refs.is_empty() || pred_refs.iter().any(|&r| r != col) {
            continue;
        }
        let used_elsewhere = (0..filter_count).any(|j| {
            j != i
                && (stages[j].runtime_filters.iter().any(|rf| rf.column == col)
                    || stages[j]
                        .predicate
                        .as_ref()
                        .is_some_and(|p| coordinator_expr::column_refs(p).contains(&col)))
        });
        stages[i].can_defer = !used_elsewhere;
    }
    // Shared inputs and schema changes can tie later stages to earlier reads.
    // Keep their expression order and only rank independent, unchanged streams.
    if rf_groups.is_empty()
        && stages.len() > 1
        && schema.pending.is_empty()
        && let Some(meta) = meta
    {
        let cost = |stage: &ReadStage| -> Option<f64> {
            let predicate = stage.predicate.as_ref()?;
            if !coordinator_expr::column_refs(predicate)
                .iter()
                .all(|p| stage.positions.contains(p))
            {
                return None;
            }
            let mut bytes = 0u64;
            for &position in &stage.positions {
                let def = &schema.shape.def.columns[position];
                let column = &meta.columns[meta.find_column(&def.name, position)?];
                if column.expired || column.ty != def.data_type {
                    return None;
                }
                bytes =
                    bytes.saturating_add(column.streams.iter().map(|stream| stream.bytes).sum());
            }
            Some(bytes as f64 / meta.rows.max(1) as f64)
        };
        if let Some(costs) = stages.iter().map(cost).collect::<Option<Vec<_>>>() {
            for (stage, cost) in stages.iter_mut().zip(costs) {
                stage.bytes_per_row = cost.max(f64::MIN_POSITIVE);
            }
            // A point seek already restricts the earlier key columns. Checking its
            // final component first can avoid opening the other predicate streams.
            let suffix_first =
                |stage: &ReadStage| !point_suffix.is_some_and(|p| stage.positions.contains(&p));
            stages.sort_by(|a, b| {
                suffix_first(a)
                    .cmp(&suffix_first(b))
                    .then_with(|| a.bytes_per_row.total_cmp(&b.bytes_per_row))
            });
        }
    }
    stages.push(ReadStage::payload(remaining, stages.len()));
    stages
}
