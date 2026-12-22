/*!
 * [`PartsCursor`]: a scan of a `MergeColumns` table, part by part, granule by granule,
 * skipping the parts and granules that lie wholly outside the requested key ranges, the
 * granules whose every row is removed, and the removed rows of the others, and reading
 * only the requested columns. [`PartMorsels`] splits one such scan into morsels of whole
 * granules, for threads to read at once.
 */

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap};
use std::mem::size_of;
use std::ops::Range;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering as AtomicOrder};
use std::sync::{Arc, OnceLock};

use coordinator_catalog::{SkippingIndexKind, TableDef};
use coordinator_columns::{
    Block as ColumnBlock, BlockSchema as ColumnBlockSchema, Column, ColumnBuffer, RowSelection,
};
use coordinator_files::FileStore;
use coordinator_memory::{MemoryTracker, Reservation};
use coordinator_storage::{
    IndexFilter, KeyRange, LiteralKeyRange, OwnedVectorScan, QBitScan, RowLocator,
    RuntimeFilterBinding, ScanCursor, ScanMorsels, SkipPredicate, VectorAddress, VectorCandidate,
    VectorCandidateCursor, VectorMaterialization, VectorScan, VectorScanMorsels,
};
use coordinator_types::{ComparisonOp, DataType, Result, Row, Value, VectorIndexDef, VectorMetric};
use roaring::RoaringTreemap;

mod ranked;
mod text;
pub(crate) use ranked::RankedParts;
pub(crate) use text::TextMorsels;

use crate::cache::PartSource;
use crate::columns::{ColumnView, PartColumns, PendingCommand};
use crate::key::{Key, compare_keys};
use crate::mask::{GranuleSkips, removed_in};
use crate::observer::Observer;
use crate::part::reader::{PartReader, ReadAhead, ReadWindow, SharedFiles};
use crate::parts::{PartEntry, TableShape};
use crate::tx::TxOverlay;

/** The rows a block scan accumulates from consecutive granules of one part before emitting. */
const SCAN_BLOCK_ROWS: usize = 1 << 17;
const FILTERED_BLOCK_ROWS: usize = 1 << 15;
const SAMPLE_GRANULES: u32 = 16;

/** All readers of a statement use the same immutable column types. */
pub(crate) fn table_block_schema(schema: &ReadSchema) -> Arc<ColumnBlockSchema> {
    schema
        .block_schema
        .get_or_init(|| {
            let types = schema
                .shape
                .def
                .columns
                .iter()
                .map(|c| c.data_type.clone())
                .collect::<Vec<_>>();
            Arc::new(ColumnBlockSchema::new(types))
        })
        .clone()
}

/** One end of a key range, owned by the cursor: the leading primary key values. */
#[derive(Debug, Clone)]
struct Bound {
    values: Vec<Value>,
    inclusive: bool,
}

/** A key range the cursor keeps: either end open when `None`. */
#[derive(Debug, Clone)]
pub struct OwnedRange {
    low: Option<Bound>,
    high: Option<Bound>,
}

impl OwnedRange {
    /**
     * The range `range` over the leading `primary_len` columns of the key: a bound over
     * more columns than the primary key holds is cut to the primary key and made
     * inclusive, which widens the range (the scan may return more, never fewer, rows).
     */
    pub fn of(range: &KeyRange<'_>, primary_len: usize) -> OwnedRange {
        let bound = |prefix: Option<coordinator_storage::KeyPrefix<'_>>| {
            prefix.map(|p| {
                let cut = p.values.len() > primary_len;
                Bound {
                    values: p.values[..p.values.len().min(primary_len)].to_vec(),
                    inclusive: p.inclusive || cut,
                }
            })
        };
        OwnedRange {
            low: bound(range.low),
            high: bound(range.high),
        }
    }

    /** Whether every key from `first` to `last` (inclusive) lies below the range. */
    pub(crate) fn wholly_below(&self, types: &[DataType], last: &[Value]) -> bool {
        self.low
            .as_ref()
            .is_some_and(|low| match compare_keys(types, last, &low.values) {
                Ordering::Less => true,
                Ordering::Equal => !low.inclusive,
                Ordering::Greater => false,
            })
    }

    /** Whether every key from `first` on lies above the range. */
    pub(crate) fn wholly_above(&self, types: &[DataType], first: &[Value]) -> bool {
        self.high
            .as_ref()
            .is_some_and(|high| match compare_keys(types, first, &high.values) {
                Ordering::Greater => true,
                Ordering::Equal => !high.inclusive,
                Ordering::Less => false,
            })
    }

    /** Whether the keys from `first` to `last` may hold a key in the range. */
    pub(crate) fn may_hold(&self, types: &[DataType], first: &[Value], last: &[Value]) -> bool {
        !self.wholly_below(types, last) && !self.wholly_above(types, first)
    }
}

/** The constrained primary-key width of a single inclusive point range. */
fn exact_point_width(ranges: &[OwnedRange]) -> Option<usize> {
    let [range] = ranges else { return None };
    let (low, high) = (range.low.as_ref()?, range.high.as_ref()?);
    (low.inclusive && high.inclusive && low.values == high.values).then_some(low.values.len())
}

/**
 * The granules of a part that may hold a key in one of `ranges`, as ascending, disjoint
 * ranges of granule numbers. Granule `g` holds the keys from its first, `index[g]`, to the
 * first of the next granule (a key equal to it may end granule `g`), the last granule to
 * the part's greatest key, `max_key`. Both ends are monotone in `g`, so each range is two
 * binary searches for a key condition that
 * is one range.
 *
 * # Arguments
 *
 * * `types` - The primary key's types.
 * * `index` - The part's primary index: `granules` keys of `types.len()` values each.
 */
fn select_granules<'a>(
    types: &[DataType],
    index: &[Value],
    max_key: &[Value],
    granules: u64,
    ranges: impl IntoIterator<Item = &'a OwnedRange>,
) -> Vec<Range<u64>> {
    let width = types.len();
    let first = |g: u64| &index[g as usize * width..(g as usize + 1) * width];
    let last = |g: u64| {
        if g + 1 < granules {
            first(g + 1)
        } else {
            max_key
        }
    };
    let mut selected: Vec<Range<u64>> = Vec::new();
    for range in ranges {
        let start = partition_point(granules, |g| range.wholly_below(types, last(g)));
        let end = partition_point(granules, |g| !range.wholly_above(types, first(g)));
        if start < end {
            selected.push(start..end);
        }
    }
    merge_ranges(selected)
}

fn merge_ranges(mut selected: Vec<Range<u64>>) -> Vec<Range<u64>> {
    selected.sort_by_key(|r| r.start);
    let mut merged: Vec<Range<u64>> = Vec::with_capacity(selected.len());
    for range in selected {
        match merged.last_mut() {
            Some(previous) if range.start <= previous.end => {
                previous.end = previous.end.max(range.end)
            }
            _ => merged.push(range),
        }
    }
    merged
}

/** The first `g` in `0..n` for which `before(g)` is false; `before` holds for a prefix. */
fn partition_point(n: u64, before: impl Fn(u64) -> bool) -> u64 {
    let (mut low, mut high) = (0, n);
    while low < high {
        let mid = low + (high - low) / 2;
        if before(mid) {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    low
}

/**
 * What a scan reads a table's parts as: the table as the statement knows it, and the changes of
 * columns the parts are read through. Shared by the morsels of a split scan.
 */
#[derive(Clone)]
pub struct ReadSchema {
    pub(crate) block_schema: OnceLock<Arc<ColumnBlockSchema>>,
    pub null_maps: Arc<[usize]>,
    /** Plain strings whose consumer can reuse values across verified repeating rows. */
    pub lengths: Arc<[usize]>,
    /** The table, as the statement planned over it. */
    pub shape: Arc<TableShape>,
    /** The changes of columns not yet applied to every part, as the statement sees them. */
    pub pending: Arc<Vec<PendingCommand>>,
}

/** Map logical rows of successive granules to one copy of each verified period. */
#[derive(Default)]
struct StringRows {
    ranges: Vec<(std::ops::Range<u32>, usize)>,
}

impl StringRows {
    fn append(&mut self, start: usize, period: usize, rows: usize) {
        if period != 0 {
            self.ranges
                .push((start as u32..(start + period) as u32, rows / period));
            let tail = rows % period;
            if tail != 0 {
                self.ranges.push((start as u32..(start + tail) as u32, 1));
            }
        }
    }
}

/** The part being read. */
struct PartScan<'a> {
    null_maps: Arc<[usize]>,
    lengths: Arc<[usize]>,
    periods: Vec<Option<StringRows>>,
    reader: PartReader<'a>,
    /** The rows its mask removes. */
    mask: Option<Arc<RoaringTreemap>>,
    /** Where the columns asked for come from in this part. */
    columns: PartColumns<'a>,
    stages: Vec<ReadStage>,
    compact: Vec<bool>,
    independent_predicates: bool,
    stage_sample: Option<Arc<StageSample>>,
    dense_granules: u8,
    prewhere_checked: u32,
    prewhere_hit: u32,
    computed_inputs: Vec<(usize, usize)>,
    part_name: crate::part::PartName,
    /** Snapshot index of this part (used when `include_row_locator` is set). */
    part_index: u64,
    /** The selected granules, in order. */
    granules: GranuleBatches,
    /** Effective index filters for this part (explicit scan indexes + runtime filter pruners). */
    effective_indexes: Vec<IndexFilter>,
    /** The values of the current granule or accumulated block, one buffer per column of `columns.stored`. */
    values: Vec<Arc<ColumnBuffer>>,
    /** The number in the part of the current granule's first row. */
    first: u64,
    /** The next row of the current granule, and its rows. */
    row: usize,
    rows: usize,
    /** The rows of the current granule the mask removes. */
    skips: GranuleSkips,
    /** Explicit row candidates; ordinary scans leave this unset. */
    selected: Option<Arc<RoaringTreemap>>,
    /** Physical row positions surviving row candidates, deletes and early filters. */
    visible: RowSelection,
}

struct ReadStage {
    sample_index: usize,
    positions: Vec<usize>,
    predicate: Option<coordinator_expr::EvalExpr>,
    runtime_filters: Vec<RuntimeFilterBinding>,
    opened: Option<Range<usize>>,
    bytes_per_row: f64,
    benefit: f64,
}

impl ReadStage {
    fn payload(positions: Vec<usize>, sample_index: usize) -> Self {
        Self {
            sample_index,
            positions,
            predicate: None,
            runtime_filters: Vec::new(),
            opened: None,
            bytes_per_row: 0.0,
            benefit: 0.0,
        }
    }

    #[inline]
    fn has_filter(&self) -> bool {
        self.predicate.is_some() || !self.runtime_filters.is_empty()
    }
}

/** Sample the same predicate order across short parallel morsels before ranking by cost. */
pub(crate) struct StageSample {
    started: AtomicU32,
    completed: AtomicU32,
    // Upper bits count evaluated granules. Lower bits count avoided reads of whole granules.
    counts: Box<[AtomicU64]>,
}

impl StageSample {
    fn new(stages: usize) -> Self {
        Self {
            started: AtomicU32::new(0),
            completed: AtomicU32::new(0),
            counts: (0..stages).map(|_| AtomicU64::new(0)).collect(),
        }
    }

    fn start(&self) -> bool {
        self.started
            .try_update(AtomicOrder::Relaxed, AtomicOrder::Relaxed, |n| {
                (n < SAMPLE_GRANULES).then_some(n + 1)
            })
            .is_ok()
    }

    fn apply(&self, stages: &mut [ReadStage]) -> bool {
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
fn part_predicate(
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

fn unchanged_column<'a>(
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

fn read_stages(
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
        });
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

#[derive(Clone)]
enum PartSelection {
    Granules(Option<Range<u64>>),
    TaskGranules {
        span: usize,
        range: Range<u64>,
        rows: Option<Arc<RoaringTreemap>>,
    },
    Rows(RoaringTreemap),
}

struct TaskLease {
    shared: Arc<SharedFiles>,
    id: usize,
}
impl Drop for TaskLease {
    fn drop(&mut self) {
        self.shared.finish(self.id);
    }
}

/**
 * A scan of a table's parts, as one snapshot lists them. Rows come part
 * by part, each part in its key order; nothing orders the parts among themselves. A row
 * the part's mask removes is not returned.
 */
pub struct PartsCursor<'a> {
    /** Where the parts are read from: their records through the database's cache. */
    source: PartSource<'a>,
    shared_files: Option<Arc<TaskLease>>,
    probe_read_ahead: bool,
    schema: Arc<ReadSchema>,
    observer: Option<&'a dyn Observer>,
    /** The positions of the stored columns to read. */
    read: Vec<usize>,
    /** The key ranges; empty for every row. */
    ranges: Vec<OwnedRange>,
    indexes: Arc<[IndexFilter]>,
    prewhere: Option<Arc<coordinator_expr::EvalExpr>>,
    runtime_filters: Arc<[RuntimeFilterBinding]>,
    /** The block schema of the table's columns, built once for every PREWHERE evaluation. */
    block_schema: Arc<ColumnBlockSchema>,
    /**
     * The parts not yet started, each with preselected granules or explicit row addresses.
     */
    parts: std::vec::IntoIter<(Arc<PartEntry>, PartSelection)>,
    current: Option<PartScan<'a>>,
    emitted_row: Option<u64>,
    sorted: Option<Vec<usize>>,
    /** Whether to append a hidden `UInt128` [`RowLocator`] column at index `def.columns.len()`. */
    include_row_locator: bool,
    /** Mapping from `PartName` to its index in the pinned snapshot (populated only when `include_row_locator`). */
    part_indices: HashMap<crate::part::PartName, u64>,
}

impl<'a> PartsCursor<'a> {
    /**
     * A scan of `parts`, the parts of the table in a snapshot, from `source`, reading the
     * stored columns `read`, skipping what lies outside every one of `ranges`.
     *
     * The parts wholly outside the ranges are left out here, from their least and greatest
     * keys, without opening their files, and so are the parts with no row left.
     */
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        source: PartSource<'a>,
        schema: Arc<ReadSchema>,
        observer: Option<&'a dyn Observer>,
        read: Vec<usize>,
        ranges: Vec<OwnedRange>,
        indexes: &[IndexFilter],
        prewhere: Option<&coordinator_expr::EvalExpr>,
        parts: &[Arc<PartEntry>],
    ) -> PartsCursor<'a> {
        let parts: Vec<(Arc<PartEntry>, PartSelection)> = parts
            .iter()
            .filter(|p| may_hold(&schema.shape.key, &ranges, p))
            .map(|p| (Arc::clone(p), PartSelection::Granules(None)))
            .collect();
        let sorted = (parts.len() == 1).then(|| schema.shape.key.columns.clone());
        let block_schema = table_block_schema(&schema);
        PartsCursor {
            source,
            shared_files: None,
            probe_read_ahead: false,
            schema,
            observer,
            read,
            ranges,
            indexes: Arc::from(indexes),
            prewhere: prewhere.map(|expr| Arc::new(expr.clone())),
            runtime_filters: Arc::from([]),
            block_schema,
            parts: parts.into_iter(),
            current: None,
            emitted_row: None,
            sorted,
            include_row_locator: false,
            part_indices: HashMap::new(),
        }
    }

    /** Attach conservative join runtime filters evaluated at part, granule, and row level. */
    pub(crate) fn with_runtime_filters(&mut self, filters: &[RuntimeFilterBinding]) {
        self.runtime_filters = Arc::from(filters);
    }

    /** Append a hidden `UInt128` [`RowLocator`] column indexed against `snapshot_parts`. */
    pub(crate) fn enable_row_locator(&mut self, snapshot_parts: &[Arc<PartEntry>]) {
        self.include_row_locator = true;
        self.part_indices = snapshot_parts
            .iter()
            .enumerate()
            .map(|(idx, part)| (part.name, idx as u64))
            .collect();
    }

    /** Restrict a single-part cursor to one granule. */
    pub(crate) fn restrict_granule(&mut self, granule: u64) {
        self.restrict_granules(granule..granule + 1);
    }

    /** Restrict a single-part cursor to a contiguous granule range for bounded sampling. */
    pub(crate) fn restrict_granules(&mut self, granules: Range<u64>) {
        let part = self.parts.next().expect("single base part").0;
        self.parts = vec![(part, PartSelection::Granules(Some(granules)))].into_iter();
    }

    pub(crate) fn use_probe_read_ahead(&mut self, enabled: bool) {
        self.probe_read_ahead = enabled;
    }

    pub(crate) fn use_projections(
        &mut self,
        requests: &[coordinator_storage::ProjectionRange<'_>],
    ) -> Result<()> {
        if requests.is_empty() || !self.schema.pending.is_empty() {
            return Ok(());
        }
        let shape = &self.schema.shape;
        let mut chosen = Vec::new();
        for (part, selection) in self.parts.by_ref() {
            if self.source.has_tx_changes(part.name) {
                chosen.push((part, selection));
                continue;
            }
            let reader = self.source.open(part.name, &shape.def, &shape.key)?;
            let primary = primary_ranges(&shape.key, &self.ranges, &reader, &part)?;
            let rows = crate::part::projection::addresses(
                &reader, &shape.def, &self.read, requests, &primary,
            );
            chosen.push((
                part,
                rows.map_or(selection, |(_, rows)| PartSelection::Rows(rows)),
            ));
        }
        self.parts = chosen.into_iter();
        Ok(())
    }

    /**
     * Open the next part, or return `false` when none is left.
     *
     * # Errors
     *
     * The errors of opening the part, its mask, and its columns.
     */
    fn open_next_part(&mut self) -> Result<bool> {
        self.open_part(false)
    }

    fn open_part(&mut self, reverse: bool) -> Result<bool> {
        self.open_part_with_leading(reverse, None)
    }

    fn open_part_with_leading(&mut self, reverse: bool, leading: Option<usize>) -> Result<bool> {
        let Some((part, selection)) = self.parts.next() else {
            return Ok(false);
        };
        let shape = &self.schema.shape;
        // Short-circuit empty runtime filters before opening any part files.
        for rf in self.runtime_filters.iter() {
            if rf.column < shape.def.columns.len()
                && let Some(data) = rf.filter.data()
                && data.is_compatible_with(&shape.def.columns[rf.column].data_type)
                && data.is_empty()
            {
                return Ok(true);
            }
        }
        let sparse = !self.ranges.is_empty()
            || !self.indexes.is_empty()
            || matches!(
                selection,
                PartSelection::Rows(_) | PartSelection::TaskGranules { rows: Some(_), .. }
            );
        let mode = if self.probe_read_ahead {
            ReadAhead::Probe
        } else if sparse {
            ReadAhead::Selected
        } else {
            ReadAhead::Sequential
        };
        let reader = match (&self.shared_files, &selection) {
            (Some(task), PartSelection::TaskGranules { span, range, .. }) => self
                .source
                .open_shared(part.name, &shape.def, &shape.key, &task.shared, *span)?
                .with_shared_files(task.shared.clone(), *span, range.clone()),
            _ => self.source.open(part.name, &shape.def, &shape.key)?,
        }
        .with_read_ahead(mode);
        let predicate = self.prewhere.as_deref();
        let predicate = if reader.has_tx_patch() {
            predicate
        } else {
            match predicate.and_then(|expr| part_predicate(expr, &self.schema, reader.meta())) {
                Some(false) => return Ok(true),
                Some(true) => None,
                None => predicate,
            }
        };
        // Apply part-level runtime filter pruning and synthesize granule-level primary-key /
        // data skipping index pruners from Ready runtime filters.
        let mut effective_indexes = self.indexes.to_vec();
        if !self.runtime_filters.is_empty() {
            let meta = reader.meta();
            let part_clean =
                self.schema.pending.is_empty() && !reader.has_tx_patch() && meta.patch_bytes == 0;
            for rf in self.runtime_filters.iter() {
                if rf.column >= shape.def.columns.len() {
                    continue;
                }
                let Some(data) = rf.filter.data() else {
                    continue;
                };
                let col_ty = &shape.def.columns[rf.column].data_type;
                if !data.is_compatible_with(col_ty) {
                    continue;
                }
                if data.is_empty() {
                    return Ok(true);
                }
                if !part_clean {
                    continue;
                }
                if let Some([lo, hi]) = column_bounds(rf.column, &self.schema, meta)
                    && !data.may_contain_min_max(&lo, &hi)
                {
                    return Ok(true);
                }
                let unchanged = unchanged_column(rf.column, &self.schema, meta).is_some();
                if !unchanged {
                    continue;
                }
                if shape.key.primary_len > 0
                    && rf.column == shape.key.columns[0]
                    && !part.min_key.is_empty()
                    && !part.max_key.is_empty()
                    && !data.may_contain_min_max(&part.min_key[0], &part.max_key[0])
                {
                    return Ok(true);
                }
                if let Some(pk) = &shape.def.storage.partition_key
                    && let Some(slot) = pk.columns.iter().position(|&c| c == rf.column)
                    && part.partition.col_minmax_types.get(slot) == Some(col_ty)
                    && let Some((Some(lo), Some(hi))) = part.partition.col_minmax.get(slot)
                    && !data.may_contain_min_max(lo, hi)
                {
                    return Ok(true);
                }
                // Primary-key granule pruning via MinMaxEnvelope.
                if shape.key.primary_len > 0
                    && rf.column == shape.key.columns[0]
                    && let Some(env) = data.min_max()
                {
                    match env.to_column_bounds(data.key_type(), col_ty) {
                        Some(None) => return Ok(true),
                        Some(Some((lo, hi))) => {
                            effective_indexes.push(IndexFilter::Ordered {
                                projection: None,
                                ranges: vec![LiteralKeyRange {
                                    low: Some((vec![lo], true)),
                                    high: Some((vec![hi], true)),
                                }],
                            });
                        }
                        None => {}
                    }
                }
                // Skipping index granule pruning (`minmax`, `set`, `bloom_filter`) on `rf.column`.
                let col_name = &shape.def.columns[rf.column].name;
                for index in shape.def.skipping_indexes() {
                    if index.dependencies.as_slice() != [rf.column]
                        || index.data_type != *col_ty
                        || !matches!(
                            &index.expr,
                            coordinator_sql::Expr::Column {
                                schema: None,
                                table: None,
                                name,
                            } if name == col_name
                        )
                    {
                        continue;
                    }
                    match index.kind {
                        SkippingIndexKind::MinMax => {
                            if let Some(env) = data.min_max() {
                                match env.to_column_bounds(data.key_type(), col_ty) {
                                    Some(None) => return Ok(true),
                                    Some(Some((lo, hi))) => {
                                        effective_indexes.push(IndexFilter::Probe {
                                            id: index.id,
                                            predicate: SkipPredicate::And(
                                                Box::new(SkipPredicate::Compare {
                                                    component: None,
                                                    op: ComparisonOp::GreaterOrEquals,
                                                    value: lo,
                                                }),
                                                Box::new(SkipPredicate::Compare {
                                                    component: None,
                                                    op: ComparisonOp::LessOrEquals,
                                                    value: hi,
                                                }),
                                            ),
                                        });
                                    }
                                    None => {}
                                }
                            }
                        }
                        SkippingIndexKind::Set(_) | SkippingIndexKind::BloomFilter(_) => {
                            if let Some(small) = data.small_set()
                                && let Some(vals) = small.to_column_values(data.key_type(), col_ty)
                            {
                                if vals.is_empty() {
                                    return Ok(true);
                                }
                                effective_indexes.push(IndexFilter::Probe {
                                    id: index.id,
                                    predicate: SkipPredicate::In {
                                        component: None,
                                        values: vals,
                                    },
                                });
                            }
                        }
                        SkippingIndexKind::FullText(_) | SkippingIndexKind::VectorSimilarity(_) => {
                        }
                    }
                }
            }
        }
        let mask = self.source.mask(&part)?;
        let (chosen, selected) = match selection {
            PartSelection::Granules(range) => (range.map(|range| vec![range]), None),
            PartSelection::TaskGranules { range, rows, .. } => (Some(vec![range]), rows),
            PartSelection::Rows(rows) => {
                let ranges = row_granule_ranges(&rows, reader.meta().layout());
                (Some(ranges), Some(Arc::new(rows)))
            }
        };
        let mut granules =
            GranuleBatches::for_part(&shape.key, &self.ranges, &reader, &part, chosen)?;
        let pruning = Pruning {
            table: &shape.def,
            key: &shape.key,
            projections: self.schema.pending.is_empty() && !self.source.has_tx_changes(part.name),
            reader: &reader,
            mask: mask.as_deref(),
        };
        granules.reverse = reverse;
        granules.selective =
            mode == ReadAhead::Selected || effective_indexes.len() > self.indexes.len();
        if !granules.refill(&pruning, &effective_indexes, self.observer, |_, _, _, _| {})? {
            return Ok(true);
        }
        let view = ColumnView {
            def: &shape.def,
            fills: &shape.fills,
            pending: &self.schema.pending,
            upto: u64::MAX,
        };
        let point_suffix = exact_point_width(&self.ranges)
            .filter(|&width| width > 1)
            .map(|width| shape.key.columns[width - 1]);
        let mut stages = read_stages(
            &self.read,
            predicate,
            &self.runtime_filters,
            Some(reader.meta()),
            point_suffix,
            &self.schema,
        );
        if let Some(leading) = leading
            && stages.len() == 1
            && stages[0].positions.len() > 1
            && stages[0].positions.contains(&leading)
        {
            stages[0].positions.retain(|&position| position != leading);
            stages.insert(0, ReadStage::payload(vec![leading], 0));
        }
        let independent_predicates =
            self.runtime_filters.is_empty() && stages.len() > 2 && stages[0].bytes_per_row > 0.0;
        let stage_sample = independent_predicates
            .then(|| {
                let make = || Arc::new(StageSample::new(stages.len() - 1));
                self.shared_files.as_ref().map_or_else(make, |lease| {
                    Arc::clone(lease.shared.stage_sample.get_or_init(make))
                })
            })
            .filter(|sample| !sample.apply(&mut stages));
        let columns = PartColumns::open(
            self.source.files(),
            &reader,
            &view,
            part.name,
            &stages[0].positions,
        )?;
        let values = columns
            .stored
            .iter()
            .map(|column| {
                Arc::new(ColumnBuffer::new(
                    &shape.def.columns[column.position].data_type,
                ))
            })
            .collect();
        stages[0].opened = Some(0..columns.stored.len());
        let computed_inputs = computed_inputs(&columns);
        let part_index = self.part_indices.get(&part.name).copied().unwrap_or(0);
        self.current = Some(PartScan {
            null_maps: self.schema.null_maps.clone(),
            lengths: self.schema.lengths.clone(),
            periods: Vec::new(),
            reader,
            mask,
            columns,
            compact: Vec::new(),
            independent_predicates,
            stage_sample,
            dense_granules: 0,
            prewhere_checked: 0,
            prewhere_hit: 0,
            stages,
            computed_inputs,
            part_name: part.name,
            part_index,
            granules,
            effective_indexes,
            values,
            first: 0,
            row: 0,
            rows: 0,
            skips: GranuleSkips::default(),
            selected,
            visible: RowSelection::All,
        });
        Ok(true)
    }

    fn emitted_row(&self) -> u64 {
        self.emitted_row
            .expect("a PartsCursor row was emitted before its address is requested")
    }
}

fn computed_inputs(columns: &PartColumns<'_>) -> Vec<(usize, usize)> {
    if columns.computed.is_empty() {
        return Vec::new();
    }
    columns
        .stored
        .iter()
        .enumerate()
        .filter_map(|(i, col)| {
            columns
                .computed
                .iter()
                .any(|(_, expr)| expr.reads().contains(&col.position))
                .then_some((i, col.position))
        })
        .collect()
}

/**
 * Read the stored columns `range` of one granule. With `base == 0` the buffers are reset
 * for a new block; otherwise the granule's rows are appended to the `base` rows already
 * accumulated. A buffer the last emitted block still shares is replaced by a fresh one
 * instead of being cloned row by row: resetting it would discard the rows anyway.
 */
#[allow(clippy::too_many_arguments)]
fn read_granule_columns(
    scan: &mut PartScan<'_>,
    granule: u64,
    range: std::ops::Range<usize>,
    base: usize,
    reserve: usize,
    allow_periods: bool,
    sparse: Option<&RowSelection>,
    through: Option<ReadWindow>,
) -> Result<()> {
    for index in range {
        let column_count = scan.columns.stored.len();
        let column = &mut scan.columns.stored[index];
        column.reader.read_through(through);
        let buffer = &mut scan.values[index];
        if base == 0 && Arc::strong_count(buffer) != 1 {
            let ty = buffer.data_type().clone();
            *buffer = Arc::new(ColumnBuffer::new(&ty));
        }
        let values = Arc::make_mut(buffer);
        if base == 0 {
            values.clear();
        }
        if base == 0
            && let Some(slot) = scan.periods.get_mut(index)
        {
            *slot = None;
        }
        if allow_periods
            && scan.columns.computed.is_empty()
            && column.cast.is_none()
            && scan.lengths.contains(&column.position)
        {
            let start = values.len();
            if let Some(period) = column.reader.string_period(granule, values)? {
                if period < scan.rows || scan.periods.get(index).is_some_and(Option::is_some) {
                    scan.periods.resize_with(column_count, || None);
                    let periods = scan.periods[index].get_or_insert_with(|| {
                        let mut periods = StringRows::default();
                        // Earlier uncompressed granules were written in logical order.
                        periods.append(0, start, start);
                        periods
                    });
                    periods.append(start, period, scan.rows);
                }
                continue;
            }
        }
        if column.cast.is_none()
            && scan.null_maps.contains(&column.position)
            && column.reader.try_read_null_map(granule, values)?
        {
            continue;
        }
        if let Some(selection) = sparse
            && column.cast.is_none()
            && column.reader.try_read_sparse(granule, selection, values)?
        {
            scan.compact.resize(column_count, false);
            scan.compact[index] = true;
            continue;
        }
        values.reserve(reserve.max(scan.rows));
        if let Some(cast) = &column.cast {
            let mut decoded = Vec::new();
            column.reader.read_granule(granule, &mut decoded)?;
            for value in decoded {
                values.push(cast.cast(value)?)?;
            }
        } else {
            column.reader.read_granule_into(granule, values)?;
        }
    }
    Ok(())
}

struct RankSelection<'a> {
    leading: usize,
    threshold: &'a Value,
    visitor: &'a dyn coordinator_storage::RankVisitor,
}

#[allow(clippy::too_many_arguments)]
fn prepare_granule(
    source: &PartSource<'_>,
    schema: &Arc<ReadSchema>,
    block_schema: &Arc<ColumnBlockSchema>,
    read_payload: bool,
    observer: Option<&dyn Observer>,
    scan: &mut PartScan<'_>,
    granule: u64,
    rank: Option<RankSelection<'_>>,
) -> Result<()> {
    scan.first = scan.reader.meta().layout().first(granule);
    scan.row = 0;
    scan.rows = scan.reader.granule_rows(granule);
    scan.skips.load(scan.mask.as_deref(), scan.first, scan.rows);
    scan.compact.clear();
    let physical = scan.rows;
    let mut selection = if let Some(selected) = &scan.selected {
        let mut candidates = selected.iter();
        candidates.advance_to(scan.first);
        let end = scan.first + physical as u64;
        RowSelection::indices(
            candidates
                .take_while(|&row| row < end)
                .filter(|&row| scan.mask.as_ref().is_none_or(|mask| !mask.contains(row)))
                .map(|row| (row - scan.first) as u32)
                .collect::<Vec<_>>(),
        )
    } else if scan.skips.is_empty() {
        RowSelection::All
    } else {
        let mut rows = Vec::with_capacity(scan.skips.left(0, physical) as usize);
        let mut r = scan.skips.next_kept(0);
        while r < physical {
            rows.push(r as u32);
            r = scan.skips.next_kept(r + 1);
        }
        RowSelection::indices(rows)
    };
    let sampling = scan
        .stage_sample
        .as_ref()
        .is_some_and(|sample| sample.start());
    for stage in 0..scan.stages.len() {
        if selection.len(physical) == 0 || (!read_payload && !scan.stages[stage].has_filter()) {
            break;
        }
        if scan.stages[stage].opened.is_none() {
            let view = ColumnView {
                def: &schema.shape.def,
                fills: &schema.shape.fills,
                pending: &schema.pending,
                upto: u64::MAX,
            };
            let more = PartColumns::open(
                source.files(),
                &scan.reader,
                &view,
                scan.part_name,
                &scan.stages[stage].positions,
            )?;
            let start = scan.values.len();
            for col in more.stored {
                if scan
                    .columns
                    .stored
                    .iter()
                    .any(|c| c.position == col.position)
                {
                    continue;
                }
                scan.values.push(Arc::new(ColumnBuffer::new(
                    &schema.shape.def.columns[col.position].data_type,
                )));
                scan.columns.stored.push(col);
            }
            scan.columns.constants.extend(more.constants);
            scan.columns.computed.extend(more.computed);
            scan.computed_inputs = computed_inputs(&scan.columns);
            scan.stages[stage].opened = Some(start..scan.values.len());
        }
        let range = scan.stages[stage].opened.clone().unwrap();
        let sparse = ((stage != 0 || rank.is_none())
            && !scan.stages[stage].has_filter()
            && selection.len(physical) <= physical / 16)
            .then_some(&selection);
        // A late filter or ranked leading-column stage only knows which rows survived in
        // this granule. Keep per-granule windows for ranked scans and selective filters,
        // but preserve sequential read-ahead once PREWHERE hits most granules.
        let frequent_prewhere_hits = scan.stages[0].has_filter()
            && scan.prewhere_checked >= 2
            && scan.prewhere_hit.saturating_mul(4) >= scan.prewhere_checked;
        let through = if stage > 0
            && (rank.is_some() || (scan.stages[0].has_filter() && !frequent_prewhere_hits))
            && (sparse.is_some() || scan.granules.selective)
        {
            Some(ReadWindow {
                end: granule + 1,
                next: None,
            })
        } else {
            scan.granules.read_window(granule)
        };
        read_granule_columns(scan, granule, range.clone(), 0, 0, false, sparse, through)?;
        if !range.is_empty()
            && let Some(observer) = observer
        {
            let positions = scan.columns.stored[range.clone()]
                .iter()
                .map(|c| c.position)
                .collect::<Vec<_>>();
            observer.granule_columns_read(&schema.shape.def.name, &positions);
        }
        if stage == 0
            && let Some(rank) = &rank
        {
            let rows = selection.len(physical);
            let column = if let Some(i) = scan
                .columns
                .stored
                .iter()
                .position(|column| column.position == rank.leading)
            {
                Some(Column::new(Arc::clone(&scan.values[i])).selected(selection.clone()))
            } else if let Some((_, value)) = scan
                .columns
                .constants
                .iter()
                .find(|(position, _)| *position == rank.leading)
            {
                Some(Column::constant(
                    block_schema.types()[rank.leading].clone(),
                    value.clone(),
                    rows,
                ))
            } else if scan
                .columns
                .computed
                .iter()
                .any(|(position, _)| *position == rank.leading)
            {
                // A computed default column on an old part is materialized by `scan_block`.
                None
            } else {
                return Err(coordinator_types::Error::internal(
                    "missing leading sort column",
                ));
            };
            if let Some(column) = column {
                let matching = rank.visitor.leading_rows(&column, rank.threshold)?;
                selection = selection.select(&matching, physical);
            }
        }
        // Key-first runtime filter narrowing before evaluating PREWHERE or reading payload columns.
        if !scan.stages[stage].runtime_filters.is_empty() {
            for rf in &scan.stages[stage].runtime_filters {
                if selection.len(physical) == 0 {
                    break;
                }
                let Some(data) = rf.filter.data() else {
                    continue;
                };
                if data.is_empty() {
                    selection = RowSelection::range(0..0);
                    break;
                }
                if let Some(col_idx) = scan
                    .columns
                    .stored
                    .iter()
                    .position(|c| c.position == rf.column)
                {
                    let col = Column::new(Arc::clone(&scan.values[col_idx]));
                    selection = rf.filter.filter_column(&col, selection);
                } else if let Some((_, value)) = scan
                    .columns
                    .constants
                    .iter()
                    .find(|(pos, _)| *pos == rf.column)
                    && !data.may_contain_value(value)
                {
                    selection = RowSelection::range(0..0);
                }
            }
            if stage == 0 && scan.stages[stage].predicate.is_none() {
                scan.prewhere_checked = scan.prewhere_checked.saturating_add(1);
                if selection.len(physical) > 0 {
                    scan.prewhere_hit = scan.prewhere_hit.saturating_add(1);
                }
            }
        }
        if selection.len(physical) > 0
            && let Some(expr) = &scan.stages[stage].predicate
        {
            let single_direct = range.len() == 1 && scan.columns.stored[range.start].cast.is_none();
            let direct_matching = if single_direct
                && !(schema.pending.is_empty()
                    && schema.shape.key.primary_len > 0
                    && scan.columns.stored[range.start].position == schema.shape.key.columns[0])
            {
                coordinator_expr::eval_column_prewhere_selection(
                    expr,
                    scan.columns.stored[range.start].position,
                    &scan.values[range.start],
                    &selection,
                )
            } else {
                None
            };
            let matching = if let Some(matching) = direct_matching {
                matching
            } else {
                let rows = selection.len(physical);
                let mut columns = vec![None; block_schema.len()];
                let start = if scan.independent_predicates {
                    range.start
                } else {
                    0
                };
                for (buffer, stored) in scan.values[start..range.end]
                    .iter()
                    .zip(&scan.columns.stored[start..range.end])
                {
                    columns[stored.position] =
                        Some(Column::new(Arc::clone(buffer)).selected(selection.clone()));
                }
                for (pos, value) in &scan.columns.constants {
                    columns[*pos] = Some(Column::constant(
                        block_schema.types()[*pos].clone(),
                        value.clone(),
                        rows,
                    ));
                }
                let block = ColumnBlock::new(Arc::clone(block_schema), columns, rows)?;
                let key = &schema.shape.key;
                let matching = if schema.pending.is_empty()
                    && key.primary_len > 0
                    && single_direct
                    && scan.columns.stored[range.start].position == key.columns[0]
                {
                    sorted_key_list(expr, key.columns[0], &block)?
                } else {
                    None
                };
                match matching {
                    Some(matching) => matching,
                    None => coordinator_expr::eval_block_prewhere_selection(expr, &block)?,
                }
            };
            selection = selection.select(&matching, physical);
            if stage == 0 {
                scan.prewhere_checked = scan.prewhere_checked.saturating_add(1);
                if selection.len(physical) > 0 {
                    scan.prewhere_hit = scan.prewhere_hit.saturating_add(1);
                }
            }
            if sampling && let Some(sample) = &scan.stage_sample {
                // Only empty granules avoid the next column read. Counting individual
                // rejected rows can move an expensive nullable filter ahead of a cheap one.
                let rejected = u64::from(selection.len(physical) == 0);
                sample.counts[scan.stages[stage].sample_index]
                    .fetch_add((1 << 32) + rejected, AtomicOrder::Relaxed);
            }
        }
    }
    if let Some(sample) = &scan.stage_sample {
        if sampling {
            sample.completed.fetch_add(1, AtomicOrder::AcqRel);
        }
        if sample.apply(&mut scan.stages) {
            scan.stage_sample = None;
        }
    }
    scan.rows = selection.len(physical);
    scan.dense_granules = if scan.rows >= physical - physical / 8 {
        scan.dense_granules.saturating_add(1)
    } else {
        0
    };
    scan.visible = selection;
    if scan.stages[0].predicate.is_some()
        && let Some(observer) = observer
    {
        observer.prewhere_granule(&schema.shape.def.name, scan.rows);
    }
    Ok(())
}

/** Look up constant unsigned keys in an ordered granule, keeping every equal row. */
fn sorted_key_list(
    predicate: &coordinator_expr::EvalExpr,
    register: usize,
    block: &ColumnBlock,
) -> Result<Option<RowSelection>> {
    use coordinator_columns::ColumnView;
    use coordinator_expr::EvalExpr;
    let EvalExpr::InList {
        negated: false,
        subject,
        set,
        items,
        ..
    } = predicate
    else {
        return Ok(None);
    };
    if !items.is_empty()
        || !matches!(subject.as_ref(), EvalExpr::Column(i) if *i == register)
        || set.ty != DataType::UInt64
        || set.values.len() > block.rows() / 16
    {
        return Ok(None);
    }
    let Some((buffer, selection)) = block.column(register)?.buffer() else {
        return Ok(None);
    };
    let view = buffer.view();
    let ColumnView::UInt64(keys) = view.values else {
        return Ok(None);
    };
    if view.nulls.is_some() || buffer.data_type() != &set.ty {
        return Ok(None);
    }
    let key_at = |row| keys[selection.source_row(row)];
    let mut matching = Vec::new();
    let mut end = 0;
    for value in set.values.iter() {
        let key = value.as_u64().expect("bound UInt64 literal");
        let start = end
            + partition_point((block.rows() - end) as u64, |row| {
                key_at(end + row as usize) < key
            }) as usize;
        end = start;
        while end < block.rows() && key_at(end) == key {
            matching.push(end as u32);
            end += 1;
        }
    }
    Ok(Some(RowSelection::indices(matching)))
}

/**
 * Read one granule of a scan without PREWHERE, appending its rows to the `base` rows the
 * next block already holds (`base == 0` resets the buffers). Without PREWHERE every
 * requested column is opened with the part, so no second-phase read is needed.
 */
fn append_granule(
    schema: &Arc<ReadSchema>,
    observer: Option<&dyn Observer>,
    scan: &mut PartScan<'_>,
    granule: u64,
    base: usize,
    target: usize,
) -> Result<()> {
    scan.compact.clear();
    scan.first = scan.reader.meta().layout().first(granule);
    scan.rows = scan.reader.granule_rows(granule);
    scan.skips.load(scan.mask.as_deref(), scan.first, scan.rows);
    let through = scan.granules.read_window(granule);
    // The current pruning batch already contains the granules this cursor will consume.
    // Reserve their actual rows once so a short task never allocates a full scan block.
    let mut reserve = scan.rows;
    if base == 0 {
        for &next in &scan.granules.selected[scan.granules.next..] {
            if reserve >= target {
                break;
            }
            reserve += scan.reader.granule_rows(next);
        }
    }
    read_granule_columns(
        scan,
        granule,
        0..scan.columns.stored.len(),
        base,
        reserve,
        true,
        None,
        through,
    )?;
    if let Some(observer) = observer {
        let positions = scan
            .columns
            .stored
            .iter()
            .map(|column| column.position)
            .collect::<Vec<_>>();
        observer.granule_columns_read(&schema.shape.def.name, &positions);
    }
    Ok(())
}

/** Assemble one block of the `rows` rows `selection` keeps of the scan's accumulated buffers. */
fn scan_block(
    scan: &PartScan<'_>,
    def: &coordinator_catalog::TableDef,
    schema: &Arc<ColumnBlockSchema>,
    selection: RowSelection,
    rows: usize,
    include_row_locator: bool,
) -> Result<ColumnBlock> {
    let total_width = def.columns.len() + usize::from(include_row_locator);
    let mut columns = (0..total_width).map(|_| None).collect::<Vec<_>>();
    let logical = scan.rows.saturating_sub(rows);
    for (i, (buffer, stored)) in scan.values.iter().zip(&scan.columns.stored).enumerate() {
        let selection = if scan.compact.get(i) == Some(&true) {
            RowSelection::range(logical as u32..(logical + rows) as u32)
        } else {
            selection.clone()
        };
        let mut column = Column::new(Arc::clone(buffer));
        if let Some(Some(periods)) = scan.periods.get(i) {
            column = column.selected(RowSelection::repeated(periods.ranges.clone()));
        }
        columns[stored.position] = Some(column.selected(selection));
    }
    for (position, value) in &scan.columns.constants {
        columns[*position] = Some(Column::constant(
            def.columns[*position].data_type.clone(),
            value.clone(),
            rows,
        ));
    }
    if include_row_locator {
        let mut loc_buf = ColumnBuffer::new(&DataType::UInt128);
        loc_buf.reserve(rows);
        for selected_row in 0..rows {
            let phys = scan.first + selection.source_row(selected_row) as u64;
            loc_buf.push(Value::from_u128(
                RowLocator::new(scan.part_index, phys).to_u128(),
            ))?;
        }
        columns[def.columns.len()] = Some(Column::new(Arc::new(loc_buf)));
    }
    if scan.columns.computed.is_empty() {
        return ColumnBlock::new(Arc::clone(schema), columns, rows);
    }
    let mut computed = scan
        .columns
        .computed
        .iter()
        .map(|(position, _)| ColumnBuffer::new(&def.columns[*position].data_type))
        .collect::<Vec<_>>();
    let mut scratch = vec![Value::Null; def.columns.len()];
    for (position, value) in &scan.columns.constants {
        scratch[*position] = value.clone();
    }
    for selected_row in 0..rows {
        for &(index, position) in &scan.computed_inputs {
            let row = if scan.compact.get(index) == Some(&true) {
                logical + selected_row
            } else {
                selection.source_row(selected_row)
            };
            scratch[position] = scan.values[index].value(row)?;
        }
        for ((position, expr), output) in scan.columns.computed.iter().zip(&mut computed) {
            let value = expr.eval(&scratch)?;
            scratch[*position] = value.clone();
            output.push(value)?;
        }
    }
    for ((position, _), output) in scan.columns.computed.iter().zip(computed) {
        columns[*position] = Some(Column::new(Arc::new(output)));
    }
    ColumnBlock::new(Arc::clone(schema), columns, rows)
}

enum GranuleDecision {
    Read,
    Skip,
    End,
}

impl PartsCursor<'_> {
    /** Leave the next visible row ready, opening only predicate columns when counting. */
    fn reach_visible_granule(&mut self, read_payload: bool) -> Result<bool> {
        self.reach_filtered_granule(read_payload, None, |_, _| Ok(GranuleDecision::Read))
    }

    fn reach_filtered_granule(
        &mut self,
        read_payload: bool,
        rank: Option<(usize, &dyn coordinator_storage::RankVisitor)>,
        mut keep: impl FnMut(&PartScan<'_>, u64) -> Result<GranuleDecision>,
    ) -> Result<bool> {
        loop {
            if let Some(scan) = &mut self.current {
                if scan.row < scan.rows {
                    return Ok(true);
                }
                let pruning = Pruning {
                    table: &self.schema.shape.def,
                    key: &self.schema.shape.key,
                    projections: self.schema.pending.is_empty(),
                    reader: &scan.reader,
                    mask: scan.mask.as_deref(),
                };
                if let Some(granule) =
                    scan.granules
                        .next(&pruning, &scan.effective_indexes, self.observer)?
                {
                    match keep(scan, granule)? {
                        GranuleDecision::Read => {}
                        GranuleDecision::Skip => continue,
                        GranuleDecision::End => return Ok(false),
                    }
                    let threshold = rank.and_then(|(_, visitor)| visitor.threshold());
                    prepare_granule(
                        &self.source,
                        &self.schema,
                        &self.block_schema,
                        read_payload,
                        self.observer,
                        scan,
                        granule,
                        rank.zip(threshold.as_ref())
                            .map(|((leading, visitor), threshold)| RankSelection {
                                leading,
                                threshold,
                                visitor,
                            }),
                    )?;
                    continue;
                }
                self.current = None;
            }
            if !self.open_next_part()? {
                return Ok(false);
            }
        }
    }

    /**
     * Accumulate whole granules into one block of up to [`SCAN_BLOCK_ROWS`] rows: a granule
     * no mask or explicit row candidates filter costs no per-row work at all, and only the
     * filtered granules contribute indices to the block's selection.
     */
    fn next_scan_block(&mut self, schema: &Arc<ColumnBlockSchema>) -> Result<Option<ColumnBlock>> {
        let dense = self.prewhere.is_some();
        loop {
            if self.current.is_none() && !self.open_next_part()? {
                return Ok(None);
            }
            let Some(scan) = self.current.as_mut() else {
                continue;
            };
            let target = if dense {
                FILTERED_BLOCK_ROWS
            } else {
                let stored_cols = scan.columns.stored.len();
                if stored_cols >= 4 {
                    // Keep wide multi-column scan blocks around ~1 MiB per worker so
                    // decompressed columns stay L1/L2-resident and avoid large-slab mmap churn.
                    ((1 << 20) / (stored_cols * 8)).clamp(8192, SCAN_BLOCK_ROWS)
                } else {
                    SCAN_BLOCK_ROWS
                }
            };
            let mut rows = 0usize;
            let mut kept: Option<Vec<u32>> = None;
            let mut exhausted = false;
            while rows < target {
                let pruning = Pruning {
                    table: &self.schema.shape.def,
                    key: &self.schema.shape.key,
                    projections: self.schema.pending.is_empty(),
                    reader: &scan.reader,
                    mask: scan.mask.as_deref(),
                };
                let Some(granule) =
                    scan.granules
                        .next(&pruning, &scan.effective_indexes, self.observer)?
                else {
                    exhausted = true;
                    break;
                };
                append_granule(&self.schema, self.observer, scan, granule, rows, target)?;
                let granule_rows = scan.rows;
                if scan.skips.is_empty() && scan.selected.is_none() {
                    if let Some(indices) = &mut kept {
                        indices.extend((rows..rows + granule_rows).map(|row| row as u32));
                    }
                } else {
                    let indices = kept.get_or_insert_with(|| (0..rows as u32).collect());
                    let mut row = 0;
                    while row < granule_rows {
                        row = scan.skips.next_kept(row);
                        while row < granule_rows
                            && scan
                                .selected
                                .as_ref()
                                .is_some_and(|selected| !selected.contains(scan.first + row as u64))
                        {
                            row = scan.skips.next_kept(row + 1);
                        }
                        if row < granule_rows {
                            indices.push((rows + row) as u32);
                            row += 1;
                        }
                    }
                }
                rows += granule_rows;
            }
            let selected = kept.as_ref().map_or(rows, Vec::len);
            if selected == 0 {
                if exhausted {
                    self.current = None;
                }
                if dense {
                    return self.next_block(schema);
                }
                continue;
            }
            let selection = match kept {
                Some(indices) => RowSelection::indices(indices),
                None => RowSelection::All,
            };
            let mut block = scan_block(
                scan,
                &self.schema.shape.def,
                schema,
                selection,
                selected,
                false,
            )?;
            if dense {
                for predicate in scan
                    .stages
                    .iter()
                    .filter_map(|stage| stage.predicate.as_ref())
                {
                    if block.rows() == 0 {
                        break;
                    }
                    let selection =
                        coordinator_expr::eval_block_prewhere(predicate, &block)?.true_selection();
                    if !matches!(selection, RowSelection::All) {
                        block = block.selected(selection)?;
                    }
                }
                if block.rows() < selected - selected / 8 {
                    scan.dense_granules = 0;
                }
            }
            scan.row = 0;
            scan.rows = 0;
            if exhausted {
                self.current = None;
            }
            if block.rows() > 0 {
                return Ok(Some(block));
            }
            if dense {
                return self.next_block(schema);
            }
        }
    }
}

impl ScanCursor for PartsCursor<'_> {
    fn sorting_key(&self) -> Option<&[usize]> {
        self.sorted.as_deref()
    }

    fn next_row(&mut self) -> Result<Option<Row>> {
        if !self.reach_visible_granule(true)? {
            return Ok(None);
        }
        let scan = self.current.as_mut().expect("a visible granule is ready");
        let physical = scan.visible.source_row(scan.row);
        let width = self.schema.shape.def.columns.len();
        let mut row = vec![Value::Null; width + usize::from(self.include_row_locator)];
        for (i, (values, column)) in scan.values.iter().zip(&scan.columns.stored).enumerate() {
            let index = if scan.compact.get(i) == Some(&true) {
                scan.row
            } else {
                physical
            };
            row[column.position] = values.value(index)?;
        }
        scan.columns.fill_row(&mut row[..width])?;
        let phys_row = scan.first + physical as u64;
        if self.include_row_locator {
            row[width] = Value::from_u128(RowLocator::new(scan.part_index, phys_row).to_u128());
        }
        self.emitted_row = Some(phys_row);
        scan.row += 1;
        Ok(Some(row))
    }

    /** Return the next selected rows as shared columns without assembling intermediate rows. */
    fn next_block(&mut self, schema: &Arc<ColumnBlockSchema>) -> Result<Option<ColumnBlock>> {
        let has_runtime_filters = self
            .runtime_filters
            .iter()
            .any(|rf| !rf.filter.is_bypassed());
        if !self.include_row_locator
            && self.prewhere.is_none()
            && !has_runtime_filters
            && self.current.as_ref().is_none_or(|s| s.row >= s.rows)
        {
            return self.next_scan_block(schema);
        }
        if !self.include_row_locator
            && !has_runtime_filters
            && self.observer.is_none()
            && self.schema.pending.is_empty()
            && self.current.as_ref().is_some_and(|scan| {
                scan.row >= scan.rows
                    && scan.dense_granules >= 4
                    && scan.stage_sample.is_none()
                    && scan.selected.is_none()
                    && scan.mask.is_none()
                    && scan.columns.computed.is_empty()
                    && scan
                        .columns
                        .stored
                        .iter()
                        .all(|column| column.cast.is_none())
                    && scan.stages.iter().all(|stage| stage.opened.is_some())
            })
        {
            return self.next_scan_block(schema);
        }
        if !self.reach_visible_granule(true)? {
            return Ok(None);
        }
        let scan = self.current.as_mut().expect("a visible granule is ready");
        let rows = scan.rows - scan.row;
        let selection = if scan.row == 0 {
            scan.visible.clone()
        } else {
            scan.visible.slice(scan.row..scan.rows, scan.rows)
        };
        scan.row = scan.rows;
        scan_block(
            scan,
            &self.schema.shape.def,
            schema,
            selection,
            rows,
            self.include_row_locator,
        )
        .map(Some)
    }

    /**
     * Count surviving rows. Exact filters only read their input columns. An unrestricted scan
     * uses each part's stored live row count without opening its columns.
     */
    fn count(&mut self) -> Result<u64> {
        let mut n = 0;
        if self.prewhere.is_some()
            || self
                .runtime_filters
                .iter()
                .any(|rf| !rf.filter.is_bypassed())
        {
            while self.reach_visible_granule(false)? {
                let scan = self.current.as_mut().expect("a visible granule is ready");
                n += (scan.rows - scan.row) as u64;
                scan.row = scan.rows;
            }
            return Ok(n);
        }
        if let Some(mut scan) = self.current.take() {
            n += (scan.rows - scan.row) as u64;
            let layout = scan.reader.meta().layout();
            let pruning = Pruning {
                table: &self.schema.shape.def,
                key: &self.schema.shape.key,
                projections: self.schema.pending.is_empty()
                    && !self.source.has_tx_changes(scan.part_name),
                reader: &scan.reader,
                mask: scan.mask.as_deref(),
            };
            while let Some(g) = scan.granules.next(&pruning, &self.indexes, self.observer)? {
                let rows = scan.reader.granule_rows(g) as u64;
                n += scan.selected.as_ref().map_or_else(
                    || {
                        rows - scan
                            .mask
                            .as_ref()
                            .map_or(0, |mask| removed_in(mask, layout.first(g), rows))
                    },
                    |selected| selected_left(selected, scan.mask.as_deref(), layout.first(g), rows),
                );
            }
        }
        for (part, selection) in self.parts.by_ref() {
            let shape = &self.schema.shape;
            if matches!(&selection, PartSelection::Granules(None))
                && self.indexes.is_empty()
                && (self.ranges.is_empty() || shape.key.primary_len == 0)
            {
                if let Some(observer) = self.observer {
                    observer.granules_selected(&shape.def.name, part.marks);
                }
                n += part.rows - part.deleted;
                continue;
            }
            let reader = self.source.open(part.name, &shape.def, &shape.key)?;
            let mask = self.source.mask(&part)?;
            let layout = reader.meta().layout();
            let (chosen, selected) = match selection {
                PartSelection::Granules(range) => (range.map(|range| vec![range]), None),
                PartSelection::TaskGranules { range, rows, .. } => (Some(vec![range]), rows),
                PartSelection::Rows(rows) => {
                    let ranges = row_granule_ranges(&rows, layout);
                    (Some(ranges), Some(Arc::new(rows)))
                }
            };
            let mut granules =
                GranuleBatches::for_part(&shape.key, &self.ranges, &reader, &part, chosen)?;
            let pruning = Pruning {
                table: &shape.def,
                key: &shape.key,
                projections: self.schema.pending.is_empty()
                    && !self.source.has_tx_changes(part.name),
                reader: &reader,
                mask: mask.as_deref(),
            };
            while let Some(g) = granules.next(&pruning, &self.indexes, self.observer)? {
                let rows = reader.granule_rows(g) as u64;
                n += selected.as_ref().map_or_else(
                    || {
                        rows - mask
                            .as_ref()
                            .map_or(0, |mask| removed_in(mask, layout.first(g), rows))
                    },
                    |selected| selected_left(selected, mask.as_deref(), layout.first(g), rows),
                );
            }
        }
        Ok(n)
    }
}

pub(crate) fn row_granule_ranges(
    rows: &RoaringTreemap,
    layout: crate::part::meta::GranuleMap<'_>,
) -> Vec<Range<u64>> {
    let mut ranges: Vec<Range<u64>> = Vec::new();
    let mut addresses = rows.iter();
    while let Some(address) = addresses.next() {
        let granule = layout.granule(address);
        addresses.advance_to(layout.first(granule + 1));
        if let Some(last) = ranges.last_mut()
            && last.end == granule
        {
            last.end = granule + 1;
            continue;
        }
        ranges.push(granule..granule + 1);
    }
    ranges
}

fn selected_left(
    selected: &RoaringTreemap,
    mask: Option<&RoaringTreemap>,
    first: u64,
    rows: u64,
) -> u64 {
    let mut candidates = selected.iter();
    candidates.advance_to(first);
    candidates
        .take_while(|row| *row < first + rows)
        .filter(|row| mask.is_none_or(|mask| !mask.contains(*row)))
        .count() as u64
}

/**
 * Whether `part` has a row left, and may hold a row of `ranges` by its least and greatest
 * keys (any part may without ranges).
 */
pub(crate) fn may_hold(key: &Key, ranges: &[OwnedRange], part: &PartEntry) -> bool {
    let types = key.primary_types();
    !part.is_empty()
        && (ranges.is_empty()
            || types.is_empty()
            || ranges
                .iter()
                .any(|r| r.may_hold(types, &part.min_key, &part.max_key)))
}

/**
 * The granules of `part` a scan of `table` reads (every one without key `ranges`), less
 * those whose every row `mask` removes, told to the observer.
 *
 * # Errors
 *
 * The errors of reading the part's primary index.
 */
pub(crate) fn granules_of(
    table: &TableDef,
    key: &Key,
    observer: Option<&dyn Observer>,
    ranges: &[OwnedRange],
    reader: &PartReader<'_>,
    part: &PartEntry,
    mask: Option<&RoaringTreemap>,
) -> Result<Vec<u64>> {
    let mut selected: Vec<_> = primary_ranges(key, ranges, reader, part)?
        .into_iter()
        .flatten()
        .collect();
    let pruning = Pruning {
        table,
        key,
        projections: false,
        reader,
        mask,
    };
    pruning.retain_visible(&mut selected);
    if let Some(observer) = observer {
        observer.granules_selected(&table.name, selected.len() as u64);
    }
    Ok(selected)
}

/** Candidates from the primary key; a morsel can supply its preselected physical range. */
pub(crate) fn primary_ranges(
    key: &Key,
    ranges: &[OwnedRange],
    reader: &PartReader<'_>,
    part: &PartEntry,
) -> Result<Vec<Range<u64>>> {
    let types = key.primary_types();
    if ranges.is_empty() || types.is_empty() {
        return Ok(std::iter::once(0..part.marks).collect());
    }
    matching_primary_ranges(types, ranges, reader)
}

fn matching_primary_ranges(
    types: &[DataType],
    ranges: &[OwnedRange],
    reader: &PartReader<'_>,
) -> Result<Vec<Range<u64>>> {
    let meta = reader.meta();
    if ranges.is_empty() || meta.granules == 0 {
        return Ok(Vec::new());
    }
    let pages = &meta.primary_pages;
    if !pages.is_empty() {
        let mut selected = Vec::new();
        let mut boundaries = BTreeMap::<usize, Vec<&OwnedRange>>::new();
        for range in ranges {
            let start = pages
                .partition_point(|p| range.wholly_below(types, &p.first))
                .saturating_sub(1);
            let end = pages.partition_point(|p| !range.wholly_above(types, &p.first));
            if start >= end {
                continue;
            }
            // Interior pages are entirely in range. Share boundary reads among key ranges.
            boundaries.entry(start).or_default().push(range);
            if end > start + 1 {
                if end > start + 2 {
                    selected.push(pages[start + 1].granule..pages[end - 1].granule);
                }
                boundaries.entry(end - 1).or_default().push(range);
            }
        }
        for (page, ranges) in boundaries {
            let first = pages[page].granule;
            let count = pages.get(page + 1).map_or(meta.granules, |p| p.granule) - first;
            let keys = reader.primary_page(page, types)?;
            let last = pages
                .get(page + 1)
                .map_or(meta.max_key.as_slice(), |p| p.first.as_slice());
            selected.extend(
                select_granules(types, &keys, last, count, ranges)
                    .into_iter()
                    .map(|r| first + r.start..first + r.end),
            );
        }
        return Ok(merge_ranges(selected));
    }
    let index = reader.primary_index(types)?;
    Ok(select_granules(
        types,
        &index,
        &meta.max_key,
        meta.granules,
        ranges.iter(),
    ))
}

pub(crate) struct Pruning<'a, 'f> {
    pub table: &'a TableDef,
    pub key: &'a Key,
    pub projections: bool,
    pub reader: &'a PartReader<'f>,
    pub mask: Option<&'a RoaringTreemap>,
}

impl Pruning<'_, '_> {
    fn retain_visible(&self, selected: &mut Vec<u64>) {
        if let Some(mask) = self.mask {
            let layout = self.reader.meta().layout();
            selected.retain(|&g| {
                let rows = self.reader.granule_rows(g) as u64;
                removed_in(mask, layout.first(g), rows) < rows
            });
        }
    }

    fn apply(&self, filter: &IndexFilter, selected: &mut Vec<u64>) -> Result<bool> {
        match filter {
            IndexFilter::Ordered { projection, ranges } => {
                if selected.is_empty() {
                    return Ok(false);
                }
                if let Some(id) = projection {
                    if !self.projections {
                        return Ok(false);
                    }
                    return Ok(crate::part::projection::prune_granules(
                        self.reader,
                        self.table,
                        *id,
                        ranges,
                        selected,
                    ));
                }
                let types = self.key.primary_types();
                if types.is_empty() {
                    return Ok(false);
                }
                let ranges: Vec<_> = ranges
                    .iter()
                    .map(|range| OwnedRange::of(&range.borrowed(), types.len()))
                    .collect();
                let Ok(spans) = matching_primary_ranges(types, &ranges, self.reader) else {
                    return Ok(false);
                };
                let mut spans = spans.iter().peekable();
                selected.retain(|granule| {
                    while spans.peek().is_some_and(|span| span.end <= *granule) {
                        spans.next();
                    }
                    spans.peek().is_some_and(|span| span.contains(granule))
                });
                Ok(true)
            }
            IndexFilter::Probe { id, predicate } => {
                let Some(index) = self.table.skipping_indexes().iter().find(|i| i.id == *id) else {
                    return Ok(false);
                };
                crate::part::skipping::prune(
                    self.reader,
                    index,
                    predicate,
                    self.table.storage.metadata_revision,
                    selected,
                )
            }
            IndexFilter::Union { left, right } => {
                let mut lhs = selected.clone();
                for filter in left {
                    self.apply(filter, &mut lhs)?;
                }
                // Every granule admitted by the left side already belongs to the union.
                // In particular, a missing left index cannot authorize pruning by the right.
                if lhs.len() == selected.len() {
                    return Ok(false);
                }
                let mut kept = lhs.iter().peekable();
                let mut rhs: Vec<_> = selected
                    .iter()
                    .filter(|g| kept.next_if_eq(g).is_none())
                    .copied()
                    .collect();
                let mut applied = false;
                for filter in right {
                    applied |= self.apply(filter, &mut rhs)?;
                }
                if !applied {
                    return Ok(false);
                }
                let mut left = lhs.iter().peekable();
                let mut right = rhs.iter().peekable();
                selected
                    .retain(|g| left.next_if_eq(&g).is_some() || right.next_if_eq(&g).is_some());
                Ok(true)
            }
        }
    }
}

/** Bound transient selection memory independently of the size of a part or parallel task. */
const BATCH_GRANULES: usize = 1024;

pub(crate) struct GranuleBatches {
    reverse: bool,
    candidates: std::iter::Flatten<std::vec::IntoIter<Range<u64>>>,
    selected: Vec<u64>,
    next: usize,
    selective: bool,
}

impl GranuleBatches {
    pub fn for_part(
        key: &Key,
        ranges: &[OwnedRange],
        reader: &PartReader<'_>,
        part: &PartEntry,
        chosen: Option<Vec<Range<u64>>>,
    ) -> Result<Self> {
        let ranges = match chosen {
            Some(ranges) => ranges,
            None => primary_ranges(key, ranges, reader, part)?,
        };
        Ok(Self {
            reverse: false,
            candidates: ranges.into_iter().flatten(),
            selected: Vec::new(),
            next: 0,
            selective: false,
        })
    }

    fn read_window(&self, granule: u64) -> Option<ReadWindow> {
        if !self.selective {
            return None;
        }
        if self.reverse || self.next == 0 || self.selected[self.next - 1] != granule {
            return Some(ReadWindow {
                end: granule + 1,
                next: None,
            });
        }
        let count = |first: u64, rest: &[u64]| {
            partition_point(rest.len() as u64, |i| rest[i as usize] == first + i)
        };
        let remaining = &self.selected[self.next..];
        let tail = count(granule + 1, remaining);
        let remaining = &remaining[tail as usize..];
        Some(ReadWindow {
            end: granule + 1 + tail,
            next: remaining
                .first()
                .map(|&first| (first, first + count(first, remaining))),
        })
    }

    /** Load the next nonempty batch. EXPLAIN also visits rejected batches to count each step. */
    pub fn refill(
        &mut self,
        pruning: &Pruning<'_, '_>,
        filters: &[IndexFilter],
        observer: Option<&dyn Observer>,
        mut record: impl FnMut(usize, bool, u64, u64),
    ) -> Result<bool> {
        loop {
            self.next = 0;
            self.selected.clear();
            if self.reverse {
                self.selected
                    .extend(self.candidates.by_ref().rev().take(BATCH_GRANULES));
                self.selected.reverse();
            } else {
                self.selected
                    .extend(self.candidates.by_ref().take(BATCH_GRANULES));
            }
            if self.selected.is_empty() {
                return Ok(false);
            }
            pruning.retain_visible(&mut self.selected);
            for (at, filter) in filters.iter().enumerate() {
                let before = self.selected.len() as u64;
                let applied = pruning.apply(filter, &mut self.selected)?;
                record(at, applied, before, self.selected.len() as u64);
            }
            if let Some(observer) = observer {
                observer.granules_selected(&pruning.table.name, self.selected.len() as u64);
            }
            if !self.selected.is_empty() {
                if self.reverse {
                    self.selected.reverse();
                }
                return Ok(true);
            }
        }
    }

    fn next(
        &mut self,
        pruning: &Pruning<'_, '_>,
        filters: &[IndexFilter],
        observer: Option<&dyn Observer>,
    ) -> Result<Option<u64>> {
        if self.next == self.selected.len()
            && !self.refill(pruning, filters, observer, |_, _, _, _| {})?
        {
            return Ok(None);
        }
        let granule = self.selected[self.next];
        self.next += 1;
        Ok(Some(granule))
    }
}

#[derive(Debug, Clone, Copy)]
struct ScoredRow {
    distance: f64,
    part: usize,
    row: u64,
    descending: bool,
}

impl PartialEq for ScoredRow {
    fn eq(&self, other: &Self) -> bool {
        self.distance.to_bits() == other.distance.to_bits()
            && self.part == other.part
            && self.row == other.row
            && self.descending == other.descending
    }
}
impl Eq for ScoredRow {}
impl PartialOrd for ScoredRow {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for ScoredRow {
    fn cmp(&self, other: &Self) -> Ordering {
        let order = self
            .distance
            .total_cmp(&other.distance)
            .then(self.part.cmp(&other.part))
            .then(self.row.cmp(&other.row));
        if self.descending {
            order.reverse()
        } else {
            order
        }
    }
}

/** Compute top-k from selected QBit planes, retaining only candidate granules afterward. */
#[allow(clippy::too_many_arguments)]
pub fn nearest_qbit<'a>(
    source: PartSource<'a>,
    schema: Arc<ReadSchema>,
    observer: Option<&'a dyn Observer>,
    read: Vec<usize>,
    ranges: Vec<OwnedRange>,
    indexes: &[IndexFilter],
    parts: &[Arc<PartEntry>],
    probe: QBitScan<'_>,
) -> Result<Box<dyn ScanCursor + 'a>> {
    let capacity = usize::try_from(probe.candidates).unwrap_or(usize::MAX);
    let reference = reference_numbers(probe.reference, probe.used_dims)?;
    let descending = probe.metric.descending();
    let mut heap = BinaryHeap::new();
    let mut selected = vec![BTreeSet::new(); parts.len()];
    for (part_index, part) in parts
        .iter()
        .enumerate()
        .filter(|(_, part)| may_hold(&schema.shape.key, &ranges, part))
    {
        let reader = source.open(part.name, &schema.shape.def, &schema.shape.key)?;
        let view = ColumnView {
            def: &schema.shape.def,
            fills: &schema.shape.fills,
            pending: &schema.pending,
            upto: u64::MAX,
        };
        let mut columns =
            PartColumns::open(source.files(), &reader, &view, part.name, &[probe.column])?;
        if columns.stored.len() != 1
            || columns.stored[0].cast.is_some()
            || !columns.constants.is_empty()
            || !columns.computed.is_empty()
        {
            selected[part_index].extend(0..part.marks);
            continue;
        }
        let mask = source.mask(part)?;
        let column = &mut columns.stored[0].reader;
        let mut values = Vec::new();
        for granule in 0..part.marks {
            values.clear();
            column.read_qbit_granule(granule, probe.precision, probe.used_dims, &mut values)?;
            for (at, value) in values.iter().enumerate() {
                let row = reader.meta().layout().first(granule) + at as u64;
                if mask.as_ref().is_some_and(|mask| mask.contains(row)) {
                    continue;
                }
                let distance = qbit_distance(value, &reference, probe.metric)?;
                heap.push(ScoredRow {
                    distance,
                    part: part_index,
                    row,
                    descending,
                });
                if heap.len() > capacity {
                    heap.pop();
                }
            }
        }
    }
    for candidate in heap {
        let part = &parts[candidate.part];
        selected[candidate.part].insert(part.layout().granule(candidate.row));
    }
    let mut segments = Vec::new();
    for (part, granules) in parts.iter().zip(selected) {
        for granule in granules {
            segments.push((
                Arc::clone(part),
                PartSelection::Granules(Some(granule..granule + 1)),
            ));
        }
    }
    Ok(Box::new(PartsCursor {
        source,
        shared_files: None,
        probe_read_ahead: false,
        block_schema: table_block_schema(&schema),
        schema,
        observer,
        read,
        ranges,
        indexes: Arc::from(indexes),
        prewhere: None,
        runtime_filters: Arc::from([]),
        parts: segments.into_iter(),
        current: None,
        emitted_row: None,
        sorted: None,
        include_row_locator: false,
        part_indices: HashMap::new(),
    }))
}

fn reference_numbers(reference: &Value, used_dims: usize) -> Result<Vec<f64>> {
    let Some(elements) = reference.as_slice() else {
        return Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::IllegalTypeOfArgument,
            "QBit reference must be an array",
        ));
    };
    if elements.len() < used_dims {
        return Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::SizesOfArraysDontMatch,
            "QBit reference is shorter than used_dims",
        ));
    }
    elements[..used_dims]
        .iter()
        .map(crate::vector_index::reference_number)
        .collect()
}

fn qbit_distance(value: &Value, reference: &[f64], metric: VectorMetric) -> Result<f64> {
    let Some(elements) = value.as_slice() else {
        return Err(coordinator_types::Error::internal(
            "QBit value is not an array",
        ));
    };
    let mut dot = 0.0;
    let mut left_norm = 0.0;
    let mut right_norm = 0.0;
    let mut squared = 0.0;
    for (a, b) in elements.iter().zip(reference) {
        let a = crate::vector_index::reference_number(a)?;
        let b = *b;
        match metric {
            VectorMetric::L2Distance => squared += (a - b) * (a - b),
            VectorMetric::CosineDistance | VectorMetric::DotProduct => {
                dot += a * b;
                left_norm += a * a;
                right_norm += b * b;
            }
        }
    }
    Ok(match metric {
        VectorMetric::L2Distance => squared.sqrt(),
        VectorMetric::CosineDistance => 1.0 - dot / (left_norm.sqrt() * right_norm.sqrt()),
        VectorMetric::DotProduct => dot,
    })
}

/** Select candidate granules through HNSW, falling back to exact reads block by block. */
#[allow(clippy::too_many_arguments)]
pub fn nearest<'a>(
    source: PartSource<'a>,
    schema: Arc<ReadSchema>,
    observer: Option<&'a dyn Observer>,
    read: Vec<usize>,
    ranges: Vec<OwnedRange>,
    indexes: &[IndexFilter],
    parts: &[Arc<PartEntry>],
    probe: VectorScan<'_>,
) -> Result<Box<dyn ScanCursor + 'a>> {
    let shape = &schema.shape;
    if probe.exact {
        return Ok(Box::new(PartsCursor::new(
            source, schema, observer, read, ranges, indexes, None, parts,
        )));
    }
    let Some(index) = shape
        .def
        .skipping_indexes()
        .iter()
        .find(|index| index.id == probe.index)
    else {
        return Ok(Box::new(PartsCursor::new(
            source, schema, observer, read, ranges, indexes, None, parts,
        )));
    };
    let coordinator_catalog::SkippingIndexKind::VectorSimilarity(def) = index.kind else {
        return Err(coordinator_types::Error::internal(
            "nearest requires a vector similarity index",
        ));
    };
    let reference = crate::vector_index::reference_numbers(def, probe.reference)?;
    let mut segments = Vec::new();
    for part in parts
        .iter()
        .filter(|part| may_hold(&shape.key, &ranges, part))
    {
        let reader = source.open(part.name, &shape.def, &shape.key)?;
        let blocks = part.marks.div_ceil(index.granularity as u64);
        let mut selected = BTreeSet::new();
        for ordinal in 0..blocks {
            let first = ordinal * index.granularity as u64;
            let end = (first + index.granularity as u64).min(part.marks);
            let Some(graph) = crate::part::skipping::load_vector(
                &reader,
                index,
                ordinal,
                shape.def.storage.metadata_revision,
            )?
            else {
                selected.extend(first..end);
                continue;
            };
            let block_rows = graph.rows().min(probe.candidates);
            let count = usize::try_from(block_rows).map_err(|_| {
                coordinator_types::Error::internal(
                    "vector candidate count exceeds the address space",
                )
            })?;
            let expansion = usize::try_from(probe.expansion_search).map_err(|_| {
                coordinator_types::Error::internal("HNSW expansion exceeds the address space")
            })?;
            for candidate in graph.search(&reference, count, expansion)? {
                if candidate.row < reader.meta().rows {
                    selected.insert(reader.meta().layout().granule(candidate.row));
                }
            }
        }
        for granule in selected {
            segments.push((
                Arc::clone(part),
                PartSelection::Granules(Some(granule..granule + 1)),
            ));
        }
    }
    Ok(Box::new(PartsCursor {
        source,
        shared_files: None,
        probe_read_ahead: false,
        block_schema: table_block_schema(&schema),
        schema,
        observer,
        read,
        ranges,
        indexes: Arc::from(indexes),
        prewhere: None,
        runtime_filters: Arc::from([]),
        parts: segments.into_iter(),
        current: None,
        emitted_row: None,
        sorted: None,
        include_row_locator: false,
        part_indices: HashMap::new(),
    }))
}

#[derive(Debug, Clone)]
enum VectorTask {
    Search { part: usize, ordinal: u64 },
    Exact { part: usize, granules: Range<u64> },
}

/** Ordered independent HNSW and exact-fallback tasks over one pinned part snapshot. */
pub struct VectorMorsels {
    snapshot: AddressSnapshot,
    read: Vec<usize>,
    index: coordinator_catalog::SkippingIndex,
    probe: OwnedVectorScan,
    reference: Arc<[f64]>,
    exact_filter: Option<Arc<coordinator_expr::EvalExpr>>,
    tasks: Vec<VectorTask>,
}

pub struct AddressSnapshot {
    pub(super) files: Arc<dyn FileStore>,
    pub(super) table_id: u128,
    pub(super) overlay: Option<Arc<TxOverlay>>,
    pub(super) schema: Arc<ReadSchema>,
    pub(super) observer: Option<Arc<dyn Observer>>,
    pub(super) indexes: Arc<[IndexFilter]>,
    pub(super) parts: crate::parts::PartList,
}

impl std::ops::Deref for VectorMorsels {
    type Target = AddressSnapshot;
    fn deref(&self) -> &AddressSnapshot {
        &self.snapshot
    }
}

enum VectorSearch {
    Scored {
        scores: BTreeMap<u64, f64>,
        held: Reservation,
    },
    Exact(Range<u64>),
}

impl VectorMorsels {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        files: Arc<dyn FileStore>,
        table_id: u128,
        overlay: Option<Arc<TxOverlay>>,
        schema: Arc<ReadSchema>,
        observer: Option<Arc<dyn Observer>>,
        read: Vec<usize>,
        ranges: &[OwnedRange],
        indexes: &[IndexFilter],
        parts: &[Arc<PartEntry>],
        probe: OwnedVectorScan,
        prewhere: Option<&coordinator_expr::EvalExpr>,
        morsel_rows: u64,
    ) -> Result<Option<Self>> {
        let Some(index) = schema
            .shape
            .def
            .skipping_indexes()
            .iter()
            .find(|index| index.id == probe.index)
            .cloned()
        else {
            return Ok(None);
        };
        let SkippingIndexKind::VectorSimilarity(def) = index.kind else {
            return Err(coordinator_types::Error::internal(
                "VectorMorsels requires a vector similarity index",
            ));
        };
        let reference = crate::vector_index::reference_numbers(def, &probe.reference)?;
        let parts: Vec<_> = parts
            .iter()
            .filter(|part| may_hold(&schema.shape.key, ranges, part))
            .cloned()
            .collect();
        let source = PartSource::with_overlay(&*files, table_id, overlay.clone());
        let mut tasks = Vec::new();
        for (part_index, part) in parts.iter().enumerate() {
            if probe.exact {
                let reader = source.open(part.name, &schema.shape.def, &schema.shape.key)?;
                let selected = primary_ranges(&schema.shape.key, ranges, &reader, part)?;
                let step = morsel_rows.max(1).div_ceil(part.granularity).max(1);
                let layout = part.layout();
                for selected in selected {
                    let mut first = selected.start;
                    while first < selected.end {
                        let end = if part.granule_ends.is_some() {
                            let last = layout.first(first).saturating_add(morsel_rows.max(1) - 1);
                            (layout.granule(last.min(part.rows - 1)) + 1).min(selected.end)
                        } else {
                            (first + step).min(selected.end)
                        };
                        tasks.push(VectorTask::Exact {
                            part: part_index,
                            granules: first..end,
                        });
                        first = end;
                    }
                }
                continue;
            }
            for ordinal in 0..part.marks.div_ceil(index.granularity as u64) {
                tasks.push(VectorTask::Search {
                    part: part_index,
                    ordinal,
                });
            }
        }
        Ok(Some(Self {
            snapshot: AddressSnapshot {
                files,
                table_id,
                overlay,
                schema,
                observer,
                indexes: Arc::from(indexes),
                parts: Arc::new(parts),
            },
            read,
            index,
            exact_filter: if probe.exact {
                prewhere.cloned().map(Arc::new)
            } else {
                None
            },
            probe,
            reference: Arc::from(reference),
            tasks,
        }))
    }

    fn task(&self, morsel: usize) -> Result<&VectorTask> {
        self.tasks.get(morsel).ok_or_else(|| {
            coordinator_types::Error::internal(format!(
                "morsel {morsel} of a vector scan of {} morsels",
                self.tasks.len()
            ))
        })
    }

    fn block_range(&self, part: usize, ordinal: u64) -> Range<u64> {
        let part = &self.parts[part];
        let first = ordinal * self.index.granularity as u64;
        let end = (first + self.index.granularity as u64).min(part.marks);
        first..end
    }

    fn search(
        &self,
        part_index: usize,
        ordinal: u64,
        memory: &MemoryTracker,
    ) -> Result<VectorSearch> {
        let part = &self.parts[part_index];
        let granules = self.block_range(part_index, ordinal);
        let source = PartSource::with_overlay(&*self.files, self.table_id, self.overlay.clone());
        let reader = source.open(part.name, &self.schema.shape.def, &self.schema.shape.key)?;
        let removed = source.mask(part)?;
        let Some(graph) = crate::part::skipping::load_vector(
            &reader,
            &self.index,
            ordinal,
            self.schema.shape.def.storage.metadata_revision,
        )?
        else {
            return Ok(VectorSearch::Exact(granules));
        };
        let first_row = part.layout().first(granules.start);
        let end_row = part.layout().first(granules.end);
        let SkippingIndexKind::VectorSimilarity(def) = self.index.kind else {
            unreachable!("validated in VectorMorsels::new")
        };
        let single = crate::vector_index::metric_uses_f32(
            def,
            &self.index.data_type,
            &self.probe.reference_type,
        )?;
        let count = usize::try_from(graph.rows().min(self.probe.candidates)).map_err(|_| {
            coordinator_types::Error::internal("vector candidate count exceeds the address space")
        })?;
        let expansion = usize::try_from(self.probe.expansion_search).map_err(|_| {
            coordinator_types::Error::internal("HNSW expansion exceeds the address space")
        })?;
        let matches = graph.search(&self.reference, count, expansion)?;
        if let Some(observer) = &self.observer {
            observer.ann_candidates(&self.schema.shape.def.name, matches.len() as u64);
        }
        let match_bytes = (matches.len() * size_of::<crate::vector_index::VectorMatch>()) as u64;
        let mut held = Reservation::batched(memory);
        held.grow(match_bytes)?;
        let mut scored = BTreeMap::new();
        for candidate in matches {
            if removed
                .as_ref()
                .is_some_and(|mask| mask.contains(candidate.row))
            {
                continue;
            }
            if let Some(observer) = &self.observer {
                observer.ann_approximate_distance(&self.schema.shape.def.name, candidate.distance);
            }
            if candidate.row < first_row || candidate.row >= end_row {
                return Err(coordinator_types::Error::format(
                    "HNSW candidate is outside its index block",
                ));
            }
            let exact = match graph.distance_for_row(candidate.row, &self.reference, single) {
                Ok(distance) => distance,
                Err(error) if error.error_code() == coordinator_types::ErrorCode::FormatError => {
                    return Ok(VectorSearch::Exact(granules));
                }
                Err(error) => return Err(error),
            };
            held.grow(size_of::<(u64, f64)>() as u64)?;
            scored.insert(candidate.row, exact);
        }
        held.shrink(match_bytes);
        if let Some(observer) = &self.observer {
            observer.ann_rescored(&self.schema.shape.def.name, scored.len() as u64);
        }
        Ok(VectorSearch::Scored {
            scores: scored,
            held,
        })
    }

    fn exact_cursor<'a>(
        &'a self,
        part: usize,
        granules: Range<u64>,
        filter_columns: &[usize],
        memory: &MemoryTracker,
    ) -> Result<Box<dyn VectorCandidateCursor + 'a>> {
        let vector_column = self.index.dependencies[0];
        let mut read = Vec::with_capacity(filter_columns.len() + 1);
        read.push(vector_column);
        read.extend(filter_columns);
        read.sort_unstable();
        read.dedup();
        let rows = AddressedCursor::new(
            self,
            vec![(part, PartSelection::Granules(Some(granules)))],
            read,
            true,
            self.exact_filter.clone(),
            memory,
            0,
        )?;
        let SkippingIndexKind::VectorSimilarity(def) = self.index.kind else {
            unreachable!("validated in VectorMorsels::new")
        };
        let single = crate::vector_index::metric_uses_f32(
            def,
            &self.index.data_type,
            &self.probe.reference_type,
        )?;
        Ok(Box::new(ExactCandidates {
            rows,
            def,
            vector_column,
            reference: Arc::clone(&self.reference),
            single,
        }))
    }

    fn opened(&self, morsel: usize, ann: bool) {
        if let Some(observer) = &self.observer {
            observer.morsel_opened(&self.schema.shape.def.name, morsel);
            observer.ann_task(&self.schema.shape.def.name, ann);
        }
    }
}

impl ScanMorsels for VectorMorsels {
    fn len(&self) -> usize {
        self.tasks.len()
    }

    fn open(&self, morsel: usize) -> Result<Box<dyn ScanCursor + Send + '_>> {
        let task = self.task(morsel)?.clone();
        self.opened(morsel, matches!(&task, VectorTask::Search { .. }));
        let mut segments = Vec::new();
        match task {
            VectorTask::Search { part, ordinal } => {
                match self.search(part, ordinal, &MemoryTracker::unlimited())? {
                    VectorSearch::Scored { scores, .. } => {
                        let layout = self.parts[part].layout();
                        let granules: BTreeSet<_> =
                            scores.keys().map(|&row| layout.granule(row)).collect();
                        for granule in granules {
                            segments.push((
                                Arc::clone(&self.parts[part]),
                                PartSelection::Granules(Some(granule..granule + 1)),
                            ));
                        }
                    }
                    VectorSearch::Exact(range) => segments.push((
                        Arc::clone(&self.parts[part]),
                        PartSelection::Granules(Some(range)),
                    )),
                }
            }
            VectorTask::Exact { part, granules } => segments.push((
                Arc::clone(&self.parts[part]),
                PartSelection::Granules(Some(granules)),
            )),
        }
        Ok(Box::new(PartsCursor {
            source: PartSource::with_overlay(&*self.files, self.table_id, self.overlay.clone()),
            shared_files: None,
            probe_read_ahead: false,
            block_schema: table_block_schema(&self.schema),
            schema: Arc::clone(&self.schema),
            observer: self.observer.as_deref(),
            read: self.read.clone(),
            ranges: Vec::new(),
            indexes: Arc::clone(&self.indexes),
            prewhere: None,
            runtime_filters: Arc::from([]),
            parts: segments.into_iter(),
            current: None,
            emitted_row: None,
            sorted: None,
            include_row_locator: false,
            part_indices: HashMap::new(),
        }))
    }
}

impl VectorScanMorsels for VectorMorsels {
    fn open_candidates(
        &self,
        morsel: usize,
        filter_columns: &[usize],
        memory: &MemoryTracker,
    ) -> Result<Box<dyn VectorCandidateCursor + '_>> {
        let task = self.task(morsel)?.clone();
        self.opened(morsel, matches!(&task, VectorTask::Search { .. }));
        let (part, search) = match task {
            VectorTask::Search { part, ordinal } => (part, self.search(part, ordinal, memory)?),
            VectorTask::Exact { part, granules } => {
                return self.exact_cursor(part, granules, filter_columns, memory);
            }
        };
        match search {
            VectorSearch::Exact(granules) => {
                self.exact_cursor(part, granules, filter_columns, memory)
            }
            VectorSearch::Scored { scores, held }
                if filter_columns.is_empty() && self.indexes.is_empty() =>
            {
                Ok(Box::new(AnnCandidates::Addresses {
                    candidates: scores.into_iter().collect::<Vec<_>>().into_iter(),
                    part,
                    _held: held,
                }))
            }
            VectorSearch::Scored { scores, held } => {
                let selected = RoaringTreemap::from_iter(scores.keys().copied());
                let rows = AddressedCursor::new(
                    self,
                    vec![(part, PartSelection::Rows(selected))],
                    filter_columns.to_vec(),
                    true,
                    None,
                    memory,
                    scores.len(),
                )?;
                Ok(Box::new(AnnCandidates::Materialized {
                    scores: scores.into_iter().collect(),
                    rows,
                    _held: held,
                }))
            }
        }
    }

    fn materialize(
        &self,
        addresses: &[VectorAddress],
        columns: &[usize],
        memory: &MemoryTracker,
    ) -> Result<Box<dyn VectorMaterialization + '_>> {
        self.snapshot.fetch(addresses, columns, memory)
    }

    fn rows_after_filter(&self, rows: u64) {
        if let Some(observer) = &self.observer {
            observer.ann_rows_after_filter(&self.schema.shape.def.name, rows);
        }
    }

    fn next_candidate_limit(&self) -> Option<u64> {
        let expandable = self.tasks.iter().any(|task| match *task {
            VectorTask::Search { part, ordinal } => {
                let range = self.block_range(part, ordinal);
                let rows = self.parts[part].layout().first(range.end)
                    - self.parts[part].layout().first(range.start);
                rows > self.probe.candidates
            }
            VectorTask::Exact { .. } => false,
        });
        if !expandable {
            return None;
        }
        self.probe.candidates.checked_mul(2).or(Some(u64::MAX))
    }

    fn materialization_granules(&self, addresses: &[VectorAddress]) -> u64 {
        let granules: BTreeSet<_> = addresses
            .iter()
            .filter_map(|address| {
                self.parts
                    .get(address.part)
                    .map(|part| (address.part, part.layout().granule(address.row)))
            })
            .collect();
        if let Some(observer) = &self.observer {
            observer
                .ann_materialization_granules(&self.schema.shape.def.name, granules.len() as u64);
        }
        granules.len() as u64
    }
}

impl AddressSnapshot {
    fn fetch(
        &self,
        addresses: &[VectorAddress],
        columns: &[usize],
        memory: &MemoryTracker,
    ) -> Result<Box<dyn VectorMaterialization + '_>> {
        Ok(Box::new(self.fetch_cursor(addresses, columns, memory)?))
    }

    fn fetch_cursor(
        &self,
        addresses: &[VectorAddress],
        columns: &[usize],
        memory: &MemoryTracker,
    ) -> Result<AddressedCursor<'_>> {
        let mut selected: BTreeMap<usize, RoaringTreemap> = BTreeMap::new();
        for address in addresses {
            let Some(part) = self.parts.get(address.part) else {
                return Err(coordinator_types::Error::internal(
                    "row address names a part outside its snapshot",
                ));
            };
            if address.row >= part.rows {
                return Err(coordinator_types::Error::internal(
                    "row address is outside its part",
                ));
            }
            selected
                .entry(address.part)
                .or_default()
                .insert(address.row);
        }
        let segments = selected
            .into_iter()
            .map(|(part, rows)| (part, PartSelection::Rows(rows)))
            .collect();
        AddressedCursor::new(
            self,
            segments,
            columns.to_vec(),
            false,
            None,
            memory,
            addresses.len(),
        )
    }

    /** Gather payload columns in physical order and expose them in winner order. */
    fn fetch_block(
        &self,
        addresses: &[VectorAddress],
        columns: &[usize],
        schema: Arc<ColumnBlockSchema>,
        memory: &MemoryTracker,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<ColumnBlock> {
        let mut cursor = self.fetch_cursor(addresses, columns, memory)?;
        let mut order: Vec<_> = (0..addresses.len()).collect();
        order.sort_unstable_by_key(|&i| addresses[i]);
        let mut permutation = vec![0; order.len()];
        let mut next = 0;
        let mut buffers: Vec<_> = schema.types().iter().map(ColumnBuffer::new).collect();
        let mut held = Reservation::new(memory);
        for buffer in &mut buffers {
            buffer.reserve(addresses.len());
        }
        while let Some((part, first, visible, block)) = cursor.next_granule()? {
            check()?;
            for row in 0..block.rows() {
                let expected = order.get(next).copied().ok_or_else(ranked_address_error)?;
                let address = VectorAddress {
                    part,
                    row: first + visible.source_row(row) as u64,
                };
                if addresses[expected] != address {
                    return Err(ranked_address_error());
                }
                permutation[expected] = next as u32;
                next += 1;
            }
            for (&register, buffer) in columns.iter().zip(&mut buffers) {
                let source = block.column(register)?;
                buffer.extend_column(source)?;
            }
            let bytes: u64 = buffers.iter().map(ColumnBuffer::allocated_bytes).sum();
            held.grow(bytes.saturating_sub(held.bytes()))?;
        }
        if next != order.len() {
            return Err(ranked_address_error());
        }
        let selection = RowSelection::indices(permutation);
        let values = buffers
            .into_iter()
            .map(|buffer| Some(Column::new(Arc::new(buffer)).selected(selection.clone())))
            .collect();
        held.grow((addresses.len() * size_of::<u32>()) as u64)?;
        Ok(ColumnBlock::new(schema, values, addresses.len())?.with_reservation(held))
    }
}

fn ranked_address_error() -> coordinator_types::Error {
    coordinator_types::Error::internal("ranked row disappeared from its snapshot")
}

struct AddressedCursor<'a> {
    morsels: &'a AddressSnapshot,
    segments: std::vec::IntoIter<(usize, PartSelection)>,
    read: Vec<usize>,
    apply_indexes: bool,
    prewhere: Option<Arc<coordinator_expr::EvalExpr>>,
    current: Option<(usize, PartsCursor<'a>)>,
    _held: Reservation,
}

impl<'a> AddressedCursor<'a> {
    fn new(
        morsels: &'a AddressSnapshot,
        segments: Vec<(usize, PartSelection)>,
        read: Vec<usize>,
        apply_indexes: bool,
        prewhere: Option<Arc<coordinator_expr::EvalExpr>>,
        memory: &MemoryTracker,
        selected_rows: usize,
    ) -> Result<Self> {
        let mut held = Reservation::batched(memory);
        held.grow((selected_rows * size_of::<VectorAddress>()) as u64)?;
        Ok(Self {
            morsels,
            segments: segments.into_iter(),
            read,
            apply_indexes,
            prewhere,
            current: None,
            _held: held,
        })
    }

    fn next(&mut self) -> Result<Option<(VectorAddress, Row)>> {
        loop {
            if let Some((part, rows)) = &mut self.current {
                if let Some(row) = rows.next_row()? {
                    return Ok(Some((
                        VectorAddress {
                            part: *part,
                            row: rows.emitted_row(),
                        },
                        row,
                    )));
                }
                self.current = None;
            }
            if !self.open_next() {
                return Ok(None);
            }
        }
    }

    fn next_granule(&mut self) -> Result<Option<(usize, u64, RowSelection, ColumnBlock)>> {
        loop {
            if let Some((part, cursor)) = &mut self.current
                && cursor.reach_visible_granule(true)?
            {
                let scan = cursor.current.as_mut().unwrap();
                let visible = scan.visible.clone();
                let block = scan_block(
                    scan,
                    &cursor.schema.shape.def,
                    &cursor.block_schema,
                    visible.clone(),
                    scan.rows,
                    false,
                )?;
                scan.row = scan.rows;
                return Ok(Some((*part, scan.first, visible, block)));
            }
            if !self.open_next() {
                return Ok(None);
            }
        }
    }

    fn open_next(&mut self) -> bool {
        self.current = self.segments.next().map(|(part, selection)| {
            let indexes = if self.apply_indexes {
                Arc::clone(&self.morsels.indexes)
            } else {
                Arc::<[IndexFilter]>::from([])
            };
            (
                part,
                PartsCursor {
                    source: PartSource::with_overlay(
                        &*self.morsels.files,
                        self.morsels.table_id,
                        self.morsels.overlay.clone(),
                    ),
                    shared_files: None,
                    probe_read_ahead: false,
                    block_schema: table_block_schema(&self.morsels.schema),
                    schema: Arc::clone(&self.morsels.schema),
                    observer: self.morsels.observer.as_deref(),
                    read: self.read.clone(),
                    ranges: Vec::new(),
                    indexes,
                    prewhere: self.prewhere.clone(),
                    runtime_filters: Arc::from([]),
                    parts: vec![(Arc::clone(&self.morsels.parts[part]), selection)].into_iter(),
                    current: None,
                    emitted_row: None,
                    sorted: None,
                    include_row_locator: false,
                    part_indices: HashMap::new(),
                },
            )
        });
        self.current.is_some()
    }
}

impl VectorMaterialization for AddressedCursor<'_> {
    fn next_addressed_row(&mut self) -> Result<Option<(VectorAddress, Row)>> {
        self.next()
    }
}

#[allow(clippy::large_enum_variant)]
enum AnnCandidates<'a> {
    Addresses {
        candidates: std::vec::IntoIter<(u64, f64)>,
        part: usize,
        _held: Reservation,
    },
    Materialized {
        scores: HashMap<u64, f64>,
        rows: AddressedCursor<'a>,
        _held: Reservation,
    },
}

impl VectorCandidateCursor for AnnCandidates<'_> {
    fn next_candidate(&mut self) -> Result<Option<VectorCandidate>> {
        match self {
            Self::Addresses {
                candidates, part, ..
            } => Ok(candidates.next().map(|(row, distance)| VectorCandidate {
                address: VectorAddress { part: *part, row },
                distance,
                row: Vec::new(),
            })),
            Self::Materialized { scores, rows, .. } => {
                let Some((address, row)) = rows.next()? else {
                    return Ok(None);
                };
                let distance = scores.remove(&address.row).ok_or_else(|| {
                    coordinator_types::Error::internal(
                        "materialized a row that was not a search candidate",
                    )
                })?;
                Ok(Some(VectorCandidate {
                    address,
                    distance,
                    row,
                }))
            }
        }
    }
}

struct ExactCandidates<'a> {
    rows: AddressedCursor<'a>,
    def: VectorIndexDef,
    vector_column: usize,
    reference: Arc<[f64]>,
    single: bool,
}

impl VectorCandidateCursor for ExactCandidates<'_> {
    fn next_candidate(&mut self) -> Result<Option<VectorCandidate>> {
        let Some((address, row)) = self.rows.next()? else {
            return Ok(None);
        };
        let distance = crate::vector_index::exact_distance(
            self.def,
            &row[self.vector_column],
            &self.reference,
            self.single,
        )?;
        if let Some(observer) = &self.rows.morsels.observer {
            observer.ann_rescored(&self.rows.morsels.schema.shape.def.name, 1);
        }
        Ok(Some(VectorCandidate {
            address,
            distance,
            row,
        }))
    }
}

/** Parallel tasks address ranges in the ordered stream of primary-key candidates.
 * Secondary indexes and deletion masks are read only as a worker consumes its slice. */
pub struct PartMorsels {
    files: Arc<dyn FileStore>,
    table_id: u128,
    overlay: Option<Arc<TxOverlay>>,
    schema: Arc<ReadSchema>,
    observer: Option<Arc<dyn Observer>>,
    /** The positions of the stored columns read. */
    read: Vec<usize>,
    indexes: Arc<[IndexFilter]>,
    prewhere: Option<Arc<coordinator_expr::EvalExpr>>,
    runtime_filters: Arc<[RuntimeFilterBinding]>,
    shared_files: Arc<SharedFiles>,
    spans: Arc<[PartSpan]>,
    layout: Arc<MorselLayout>,
}

/** One contiguous range of a part and its exclusive end in the concatenated scan. */
struct PartSpan {
    rows: Option<Arc<RoaringTreemap>>,
    part: Arc<PartEntry>,
    physical: Range<u64>,
    end: u64,
}

/** A sequence of equally sized tasks. Even one task per granule needs one run in a uniform part. */
struct MorselRun {
    end_task: usize,
    end_granule: u64,
    step: u64,
}

#[derive(Default)]
struct MorselLayout {
    runs: Vec<MorselRun>,
    pending_rows: u64,
    pending_granules: u64,
}

impl MorselLayout {
    fn len(&self) -> usize {
        self.runs.last().map_or(0, |run| run.end_task)
    }

    fn emit(&mut self, count: u64, step: u64) {
        if count == 0 {
            return;
        }
        let end_task = self.len() + count as usize;
        let end_granule = self.runs.last().map_or(0, |r| r.end_granule) + count * step;
        if let Some(last) = self.runs.last_mut().filter(|run| run.step == step) {
            last.end_task = end_task;
            last.end_granule = end_granule;
        } else {
            self.runs.push(MorselRun {
                end_task,
                end_granule,
                step,
            });
        }
    }

    /** Pack a run of equally sized granules, carrying the unfinished task into the next part. */
    fn add(&mut self, count: u64, rows: u64, target: u64) {
        let needed = (target - self.pending_rows).div_ceil(rows);
        if count < needed {
            self.pending_rows += count * rows;
            self.pending_granules += count;
            return;
        }
        self.emit(1, self.pending_granules + needed);
        let remaining = count - needed;
        let step = target.div_ceil(rows);
        self.emit(remaining / step, step);
        self.pending_granules = remaining % step;
        self.pending_rows = self.pending_granules * rows;
    }

    fn range(&self, task: usize) -> Option<Range<u64>> {
        let run = self
            .runs
            .get(self.runs.partition_point(|run| run.end_task <= task))?;
        let start = run.end_granule - (run.end_task - task) as u64 * run.step;
        Some(start..start + run.step)
    }
}

impl PartMorsels {
    /** Split primary-key ranges by physical rows. Building the layout does not read any
     * secondary index or materialize individual granule numbers. */
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        files: Arc<dyn FileStore>,
        table_id: u128,
        overlay: Option<Arc<TxOverlay>>,
        schema: Arc<ReadSchema>,
        observer: Option<Arc<dyn Observer>>,
        read: Vec<usize>,
        ranges: &[OwnedRange],
        filters: &[IndexFilter],
        projections: &[coordinator_storage::ProjectionRange<'_>],
        prewhere: Option<&coordinator_expr::EvalExpr>,
        runtime_filters: &[RuntimeFilterBinding],
        parts: &[Arc<PartEntry>],
        morsel_rows: u64,
    ) -> Result<Option<PartMorsels>> {
        let (table, key) = (&schema.shape.def, &schema.shape.key);
        let parts = parts.iter().filter(|part| may_hold(key, ranges, part));
        let target = morsel_rows.max(1);
        if parts.clone().map(|part| part.rows).sum::<u64>() <= target {
            return Ok(None);
        }
        let source = PartSource::with_overlay(&*files, table_id, overlay.clone());
        let mut layout = MorselLayout::default();
        let probe_projections = !projections.is_empty() && schema.pending.is_empty();
        let mut spans = Vec::new();
        let mut end = 0;
        let first_column = read_stages(&read, prewhere, runtime_filters, None, None, &schema)
            .first()
            .and_then(|s| s.positions.first().copied());
        for part in parts {
            // For large ranges pack tasks to the first stream's compression boundaries.
            // Small parts retain row-based splitting and share their boundary blocks.
            let mut anchor = if ranges.is_empty()
                && filters.is_empty()
                && part.granule_ends.is_none()
                && part.rows / target >= 32
                && let Some(pos) = first_column
            {
                let reader = source.open(part.name, table, key)?;
                reader
                    .meta()
                    .find_column(&table.columns[pos].name, pos)
                    .filter(|&i| {
                        !reader.meta().columns[i].expired
                            && !reader.meta().columns[i].streams.is_empty()
                    })
                    .map(|i| reader.column_marks(i))
                    .transpose()?
            } else {
                None
            };
            let rows = if probe_projections && !source.has_tx_changes(part.name) {
                let reader = source.open(part.name, table, key)?;
                let primary = primary_ranges(key, ranges, &reader, part)?;
                crate::part::projection::addresses(&reader, table, &read, projections, &primary)
                    .map(|(_, rows)| Arc::new(rows))
            } else {
                None
            };
            let mut append = |physical: Range<u64>| -> Result<()> {
                let count = physical.end - physical.start;
                let tail = part.rows % part.granularity;
                if part.granule_ends.is_some() {
                    let granules = part.layout();
                    for g in physical.clone() {
                        layout.add(1, granules.rows(g) as u64, target);
                    }
                } else if let Some(marks) = &mut anchor {
                    if layout.pending_granules > 0 {
                        layout.emit(1, layout.pending_granules);
                        layout.pending_granules = 0;
                        layout.pending_rows = 0;
                    }
                    let mut begin = physical.start;
                    let step = target.div_ceil(part.granularity);
                    while begin < physical.end {
                        let tentative = begin.saturating_add(step).min(physical.end);
                        let block = marks.at(tentative - 1, 0)?.block;
                        let next = marks.after_block(tentative, physical.end, 0, block)?;
                        layout.emit(1, next - begin);
                        begin = next;
                    }
                } else if physical.end == part.marks && tail != 0 {
                    layout.add(count - 1, part.granularity, target);
                    layout.add(1, tail, target);
                } else {
                    layout.add(count, part.granularity, target);
                }
                end += count;
                spans.push(PartSpan {
                    rows: rows.clone(),
                    part: Arc::clone(part),
                    physical,
                    end,
                });
                Ok(())
            };
            if let Some(rows) = &rows {
                for span in row_granule_ranges(rows, part.layout()) {
                    append(span)?;
                }
            } else if ranges.is_empty() || key.primary_len == 0 {
                append(0..part.marks)?;
            } else {
                let reader = source.open(part.name, table, key)?;
                for range in primary_ranges(key, ranges, &reader, part)? {
                    append(range)?;
                }
            }
        }
        if layout.pending_granules > 0 {
            layout.emit(1, layout.pending_granules);
        }
        if layout.len() < 2 && !probe_projections {
            return Ok(None);
        }
        // Preserve the choice for a single task, including a rejected address probe:
        // opening a second serial scan would inspect the same projection pages again.
        if layout.len() == 0 {
            layout.emit(1, 0);
        }
        let spans: Arc<[PartSpan]> = spans.into();
        let layout = Arc::new(layout);
        let last_task = {
            let spans = spans.clone();
            let layout = layout.clone();
            move |span: usize, granule: u64| {
                // Skip holes from primary-key pruning, then locate the owner of the last
                // selected granule in the compressed block.
                let rest = &spans[span..];
                let count = rest.partition_point(|s| {
                    s.part.name == rest[0].part.name && s.physical.start <= granule
                });
                let end = &rest[count - 1];
                let physical = granule.min(end.physical.end - 1);
                let logical = end.end - (end.physical.end - physical);
                let run = &layout.runs[layout.runs.partition_point(|r| r.end_granule <= logical)];
                run.end_task - (run.end_granule - logical).div_ceil(run.step) as usize
            }
        };
        Ok(Some(Self {
            files,
            table_id,
            overlay,
            schema,
            observer: observer.clone(),
            read,
            indexes: Arc::from(filters),
            prewhere: prewhere.map(|expr| Arc::new(expr.clone())),
            runtime_filters: Arc::from(runtime_filters),
            shared_files: Arc::new(SharedFiles::new(observer.clone(), spans.len(), last_task)),
            spans,
            layout,
        }))
    }
}

impl ScanMorsels for PartMorsels {
    fn track_memory(&self, memory: &MemoryTracker) {
        let _ = self.shared_files.memory.set(memory.clone());
    }
    fn len(&self) -> usize {
        self.layout.len()
    }

    fn open(&self, morsel: usize) -> Result<Box<dyn ScanCursor + Send + '_>> {
        let range = self.layout.range(morsel).ok_or_else(|| {
            coordinator_types::Error::internal(format!(
                "morsel {morsel} of a scan of {} morsels",
                self.len()
            ))
        })?;
        let first = self.spans.partition_point(|span| span.end <= range.start);
        let mut segments = Vec::new();
        for (index, span) in self.spans.iter().enumerate().skip(first) {
            let start = span.end - (span.physical.end - span.physical.start);
            if start >= range.end {
                break;
            }
            let lo = span.physical.start + range.start.saturating_sub(start);
            let hi = span.physical.start + (range.end.min(span.end) - start);
            segments.push((
                Arc::clone(&span.part),
                PartSelection::TaskGranules {
                    span: index,
                    range: lo..hi,
                    rows: span.rows.clone(),
                },
            ));
        }
        if let Some(observer) = &self.observer {
            observer.morsel_opened(&self.schema.shape.def.name, morsel);
        }
        Ok(Box::new(PartsCursor {
            source: PartSource::with_overlay(&*self.files, self.table_id, self.overlay.clone()),
            probe_read_ahead: false,
            shared_files: Some(Arc::new(TaskLease {
                shared: self.shared_files.clone(),
                id: morsel,
            })),
            block_schema: table_block_schema(&self.schema),
            schema: Arc::clone(&self.schema),
            observer: self.observer.as_deref(),
            read: self.read.clone(),
            ranges: Vec::new(),
            indexes: Arc::clone(&self.indexes),
            prewhere: self.prewhere.clone(),
            runtime_filters: Arc::clone(&self.runtime_filters),
            parts: segments.into_iter(),
            current: None,
            emitted_row: None,
            sorted: None,
            include_row_locator: false,
            part_indices: HashMap::new(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_storage::KeyPrefix;

    fn range(low: Option<(i64, bool)>, high: Option<(i64, bool)>) -> OwnedRange {
        let bound = |b: Option<(i64, bool)>| {
            b.map(|(v, inclusive)| Bound {
                values: vec![Value::Int64(v)],
                inclusive,
            })
        };
        OwnedRange {
            low: bound(low),
            high: bound(high),
        }
    }

    /** Granules starting at 0, 10, 10, 20, 30 (part max 35). */
    fn select(ranges: &[OwnedRange]) -> Vec<Range<u64>> {
        let index: Vec<Value> = [0, 10, 10, 20, 30].map(Value::Int64).to_vec();
        select_granules(&[DataType::Int64], &index, &[Value::Int64(35)], 5, ranges)
    }

    #[test]
    fn morsel_layout_packs_part_tails_and_large_runs_without_enumerating_granules() {
        let mut layout = MorselLayout::default();
        layout.add(2, 3, 10);
        layout.add(1, 1, 10);
        layout.add(1_000_000, 4, 10);
        if layout.pending_granules > 0 {
            layout.emit(1, layout.pending_granules);
        }
        assert_eq!(layout.range(0), Some(0..4));
        assert_eq!(layout.range(1), Some(4..7));
        assert_eq!(layout.range(layout.len() - 1).unwrap().end, 1_000_003);
        assert!(layout.range(layout.len()).is_none());
        assert!(layout.runs.len() <= 3);
    }

    // The expected value is a list of granule ranges, often of one.
    #[test]
    #[allow(clippy::single_range_in_vec_init)]
    fn granules_are_selected_by_their_key_bounds() {
        assert_eq!(
            select(&[range(Some((10, true)), Some((10, true)))]),
            [0..3],
            "10 may end granule 0"
        );
        assert_eq!(
            select(&[range(Some((10, false)), Some((15, true)))]),
            [2..3],
            "granule 1 holds only 10"
        );
        assert_eq!(select(&[range(Some((36, true)), None)]), []);
        assert_eq!(select(&[range(None, Some((0, false)))]), []);
        assert_eq!(select(&[range(None, Some((0, true)))]), [0..1]);
        assert_eq!(select(&[range(Some((35, true)), None)]), [4..5]);
        assert_eq!(
            select(&[
                range(Some((21, true)), Some((22, true))),
                range(Some((0, true)), Some((1, true)))
            ]),
            [0..1, 3..4]
        );
        assert_eq!(
            select(&[
                range(Some((0, true)), Some((12, true))),
                range(Some((11, true)), Some((25, true)))
            ]),
            [0..4]
        );
        assert_eq!(select(&[range(None, None)]), [0..5]);
    }

    #[test]
    fn a_bound_past_the_primary_key_is_cut_and_widened() {
        let values = [Value::Int64(5), Value::Int64(7)];
        let narrow = KeyRange {
            low: Some(KeyPrefix {
                values: &values,
                inclusive: false,
            }),
            high: None,
        };
        let owned = OwnedRange::of(&narrow, 1);
        let low = owned.low.unwrap();
        assert_eq!((low.values, low.inclusive), (vec![Value::Int64(5)], true));
    }

    #[test]
    fn sparse_row_addresses_select_only_their_granules_and_visible_rows() {
        let rows = RoaringTreemap::from_iter([0u64, 3, 9, 17, 20, 20, 40]);
        assert_eq!(
            row_granule_ranges(
                &rows,
                crate::part::meta::GranuleMap {
                    rows: 48,
                    step: 8,
                    ends: &[]
                }
            ),
            [0..3, 5..6]
        );
        let mask = RoaringTreemap::from_iter([3u64, 20]);
        assert_eq!(selected_left(&rows, Some(&mask), 0, 8), 1);
        assert_eq!(selected_left(&rows, Some(&mask), 8, 8), 1);
        assert_eq!(selected_left(&rows, Some(&mask), 16, 8), 1);
        assert_eq!(selected_left(&rows, Some(&mask), 0, 48), 4);
        assert_eq!(selected_left(&rows, None, 0, 48), 6);
    }
}
