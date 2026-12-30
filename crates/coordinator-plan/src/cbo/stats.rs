/*!
 * Relation/column statistics, [`PlanStatsProvider`] implementations, and selectivity /
 * cardinality estimation for the Cost-Based Optimizer (CBO).
 */

use std::cell::RefCell;
use std::collections::BTreeMap;

use coordinator_catalog::{Catalog, TableDef};
use coordinator_expr::EvalExpr;
use coordinator_storage::{
    ColumnStats, KeyPrefix, KeyRange, PartitionPredicate, ScanRequest, StatsRequest, StorageView,
    TableStats,
};
use coordinator_types::{ComparisonOp, DataType, DatabaseId, LogicalOp, Value};

use crate::access::{KeyTerm, SeqScan, SortingKeyScan};
use crate::distributed::ClusterStats;
use crate::limit::{RowBound, RowCount};
use crate::plan::{Aggregate, Join, JoinStrategy, JoinType, PlanNode, SetOpKind};

/** Fallback row count when no storage or cluster statistics are available for a leaf. */
pub const DEFAULT_UNKNOWN_ROWS: f64 = 10_000.0;

/** Lower bound on predicate selectivity to avoid zeroing out downstream join estimates. */
pub const MIN_SELECTIVITY: f64 = 1e-6;

/** Default selectivity for an equality predicate without NDV metadata. */
const DEFAULT_EQ_SELECTIVITY: f64 = 0.10;

/** Default selectivity for a one-sided range predicate without min/max metadata. */
const DEFAULT_RANGE_SELECTIVITY: f64 = 0.33;

/** Default selectivity for a `BETWEEN` predicate without min/max metadata. */
const DEFAULT_BETWEEN_SELECTIVITY: f64 = 0.25;

/** Default null fraction for nullable columns without null-count metadata. */
const DEFAULT_NULLABLE_NULL_FRAC: f64 = 0.05;

/**
 * Engine-neutral statistics source consumed by the Cost-Based Optimizer.
 *
 * Implementations return per-table row/byte totals and optional per-column metadata
 * (`min_value`, `max_value`, `distinct_count`, `null_count`, `avg_byte_width`) without
 * mutating storage state. Statement-scoped providers should cache results per table so
 * repeated lookups during join enumeration are O(1).
 */
pub trait PlanStatsProvider {
    /**
     * Fetch table-level and optional column-level statistics for `(db, table)`.
     *
     * # Returns
     *
     * `Some(TableStats)` when statistics are known, or `None` when unavailable.
     */
    fn table_stats(&self, db: DatabaseId, table: &str) -> Option<TableStats>;

    /**
     * Estimate candidate rows and projected uncompressed bytes after primary-key pruning
     * for a [`SortingKeyScan`], when backed by a live storage snapshot.
     */
    fn scan_cost(&self, _scan: &SortingKeyScan) -> Option<(u64, u64)> {
        None
    }
}

/** No-op statistics provider used when planning without a storage snapshot or cluster stats. */
#[derive(Debug, Default, Clone, Copy)]
pub struct EmptyStatsProvider;

impl PlanStatsProvider for EmptyStatsProvider {
    fn table_stats(&self, _db: DatabaseId, _table: &str) -> Option<TableStats> {
        None
    }
}

/**
 * Snapshot-backed statistics provider that queries
 * [`StorageTable::statistics`](coordinator_storage::StorageTable::statistics) with
 * [`StatsRequest::with_columns`] at most once per `(DatabaseId, table)` per statement.
 */
pub struct StorageStatsProvider<'a> {
    catalog: &'a dyn Catalog,
    storage: StorageView<'a>,
    cache: RefCell<BTreeMap<(DatabaseId, String), Option<TableStats>>>,
}

impl<'a> StorageStatsProvider<'a> {
    /** Create a statement-scoped cached statistics provider over `storage`. */
    pub fn new(catalog: &'a dyn Catalog, storage: StorageView<'a>) -> Self {
        Self {
            catalog,
            storage,
            cache: RefCell::new(BTreeMap::new()),
        }
    }
}

impl PlanStatsProvider for StorageStatsProvider<'_> {
    fn table_stats(&self, db: DatabaseId, table: &str) -> Option<TableStats> {
        let key = (db, table.to_ascii_lowercase());
        if let Some(cached) = self.cache.borrow().get(&key) {
            return cached.clone();
        }
        let fetched = (|| {
            let def = self.catalog.table_in(db, table).ok()??;
            let handle = self.storage.table(self.catalog, db, def).ok()?;
            let read_ctx = self.storage.read(db).ok()?;
            handle
                .statistics(read_ctx, &StatsRequest::with_columns())
                .ok()
        })();
        self.cache.borrow_mut().insert(key, fetched.clone());
        fetched
    }

    fn scan_cost(&self, scan: &SortingKeyScan) -> Option<(u64, u64)> {
        fn prefix(end: &crate::PrefixEnd) -> Option<KeyPrefix<'_>> {
            end.as_ref().map(|(values, inclusive)| KeyPrefix {
                values,
                inclusive: *inclusive,
            })
        }
        let def = self.catalog.table_in(scan.db, &scan.table).ok()??;
        let handle = self.storage.table(self.catalog, scan.db, def).ok()?;
        let read_ctx = self.storage.read(scan.db).ok()?;
        let key_ends = crate::literal_key_ranges(&scan.key)?;
        let ranges: Vec<_> = key_ends
            .iter()
            .map(|(lo, hi)| KeyRange {
                low: prefix(lo),
                high: prefix(hi),
            })
            .collect();
        let req = ScanRequest {
            columns: scan.columns.as_deref(),
            key_ranges: &ranges,
            partition_filter: &scan.partition_filter,
            final_merge: scan.final_merge,
            ..Default::default()
        };
        handle.scan_cost(read_ctx, &req).ok()?
    }
}

/**
 * Deterministic statistics provider backed solely by cluster-wide [`ClusterStats`].
 *
 * Performs zero local disk I/O so coordinator and every worker shard derive identical
 * cardinalities and join orders during distributed DAG planning.
 */
pub struct ClusterStatsProvider<'a> {
    catalog: &'a dyn Catalog,
    cluster_stats: &'a ClusterStats,
}

impl<'a> ClusterStatsProvider<'a> {
    /** Create a deterministic provider over `cluster_stats`. */
    pub fn new(catalog: &'a dyn Catalog, cluster_stats: &'a ClusterStats) -> Self {
        Self {
            catalog,
            cluster_stats,
        }
    }
}

impl PlanStatsProvider for ClusterStatsProvider<'_> {
    fn table_stats(&self, db: DatabaseId, table: &str) -> Option<TableStats> {
        let db_name = self.catalog.database_name(db)?;
        let snap = self
            .cluster_stats
            .get(&(db_name.to_ascii_lowercase(), table.to_ascii_lowercase()))?;
        Some(TableStats {
            rows: Some(snap.rows),
            total_bytes: Some(snap.bytes),
            columns: Vec::new(),
        })
    }
}

/**
 * In-memory deterministic statistics provider keyed by `(DatabaseId, lowercase_table_name)`.
 *
 * Useful for unit testing CBO selectivity, cardinality, join reordering, and runtime filter
 * planning with exact table and column statistics without mounting a storage engine.
 */
#[derive(Debug, Default, Clone)]
pub struct StaticStatsProvider {
    tables: BTreeMap<(DatabaseId, String), TableStats>,
}

impl StaticStatsProvider {
    /** Create an empty provider. */
    pub fn new() -> Self {
        Self::default()
    }

    /** Insert table statistics for `(db, table)` (matched case-insensitively). */
    pub fn insert(&mut self, db: DatabaseId, table: &str, stats: TableStats) {
        self.tables.insert((db, table.to_ascii_lowercase()), stats);
    }
}

impl PlanStatsProvider for StaticStatsProvider {
    fn table_stats(&self, db: DatabaseId, table: &str) -> Option<TableStats> {
        self.tables.get(&(db, table.to_ascii_lowercase())).cloned()
    }
}

/** Column-level statistics tracked across relational operators by the CBO. */
#[derive(Debug, Clone)]
pub struct ColStat {
    /** Estimated number of distinct non-NULL values (NDV), when known or derived. */
    pub ndv: Option<f64>,
    /** Estimated fraction of NULL rows in `[0.0, 1.0]`. */
    pub null_fraction: f64,
    /** Observed minimum non-NULL value, when available. */
    pub min: Option<Value>,
    /** Observed maximum non-NULL value, when available. */
    pub max: Option<Value>,
    /** Estimated uncompressed width of one value in bytes. */
    pub avg_byte_width: f64,
    /** `true` when `min`/`max` were populated from storage metadata. */
    pub has_bounds: bool,
}

impl ColStat {
    /** Build conservative column statistics solely from a static [`DataType`]. */
    pub fn from_type(ty: &DataType) -> Self {
        Self {
            ndv: None,
            null_fraction: if ty.holds_null() {
                DEFAULT_NULLABLE_NULL_FRAC
            } else {
                0.0
            },
            min: None,
            max: None,
            avg_byte_width: default_type_byte_width(ty),
            has_bounds: false,
        }
    }

    /** Merge storage [`ColumnStats`] with table row count and declared column type. */
    pub fn from_storage(ty: &DataType, total_rows: f64, col: &ColumnStats) -> Self {
        let null_fraction = match col.null_count {
            Some(nc) if total_rows > 0.0 => (nc as f64 / total_rows).clamp(0.0, 1.0),
            Some(_) => 0.0,
            None => {
                if ty.holds_null() {
                    DEFAULT_NULLABLE_NULL_FRAC
                } else {
                    0.0
                }
            }
        };
        let ndv = col.distinct_count.map(|d| (d as f64).max(1.0));
        let avg_byte_width = col
            .avg_byte_width
            .map(|b| (b as f64).max(1.0))
            .unwrap_or_else(|| default_type_byte_width(ty));
        let has_bounds = col.min_value.is_some() && col.max_value.is_some();
        Self {
            ndv,
            null_fraction,
            min: col.min_value.clone(),
            max: col.max_value.clone(),
            avg_byte_width,
            has_bounds,
        }
    }

    /** Adjust NDV after filtering `before_rows` down to `after_rows` via Cardenas' formula. */
    pub fn scale_ndv(&self, after_rows: f64) -> Self {
        let mut out = self.clone();
        if let Some(ndv) = self.ndv {
            if after_rows <= 0.0 {
                out.ndv = Some(1.0);
            } else if ndv > 1.0 {
                // Cardenas / Yao expected distinct count: ndv * (1 - exp(-after_rows / ndv))
                let ratio = after_rows / ndv;
                let adjusted = if ratio > 50.0 {
                    ndv
                } else {
                    ndv * (1.0 - (-ratio).exp())
                };
                out.ndv = Some(adjusted.clamp(1.0, after_rows.max(1.0)));
            } else {
                out.ndv = Some(1.0);
            }
        }
        out
    }
}

/** Estimated cardinality, row width, and per-register statistics of one relational operator. */
#[derive(Debug, Clone)]
pub struct RelationStats {
    /** Estimated output row count (`>= 0.0`). */
    pub rows: f64,
    /** Estimated average uncompressed output row width in bytes (`>= 8.0`). */
    pub avg_row_bytes: f64,
    /** Per-register column statistics aligned with the operator's emitted row layout. */
    pub columns: Vec<ColStat>,
    /** `true` when derived from real storage/cluster statistics rather than defaults. */
    pub known: bool,
}

impl RelationStats {
    /** Apply a filter selectivity in `[0.0, 1.0]` and adjust per-column NDVs. */
    pub fn apply_selectivity(&self, sel: f64) -> Self {
        let clamped = sel.clamp(0.0, 1.0);
        let new_rows = if self.rows <= 0.0 {
            0.0
        } else {
            (self.rows * clamped).max(if clamped > 0.0 { 1.0 } else { 0.0 })
        };
        let columns = self.columns.iter().map(|c| c.scale_ndv(new_rows)).collect();
        Self {
            rows: new_rows,
            avg_row_bytes: self.avg_row_bytes,
            columns,
            known: self.known,
        }
    }

    /** Estimated total payload bytes (`rows * avg_row_bytes`). */
    #[inline]
    pub fn total_bytes(&self) -> f64 {
        self.rows * self.avg_row_bytes
    }
}

/** Default average byte width heuristic for one value of `ty`. */
pub(crate) fn default_type_byte_width(ty: &DataType) -> f64 {
    match ty.remove_nullable() {
        DataType::Bool | DataType::Int8 | DataType::UInt8 | DataType::Enum8(_) => 1.0,
        DataType::Int16
        | DataType::UInt16
        | DataType::Date
        | DataType::Float16
        | DataType::BFloat16
        | DataType::Enum16(_) => 2.0,
        DataType::Int32
        | DataType::UInt32
        | DataType::Float32
        | DataType::Date32
        | DataType::DateTime(_)
        | DataType::IPv4 => 4.0,
        DataType::Int64
        | DataType::UInt64
        | DataType::Float64
        | DataType::DateTime64(..)
        | DataType::Time
        | DataType::Time64(_)
        | DataType::Interval(_) => 8.0,
        DataType::Int128 | DataType::UInt128 | DataType::Uuid | DataType::IPv6 => 16.0,
        DataType::Int256 | DataType::UInt256 => 32.0,
        DataType::FixedString(n) => (*n as f64).max(1.0),
        DataType::String => 24.0,
        DataType::LowCardinality(inner) => default_type_byte_width(inner).min(8.0),
        DataType::Decimal { precision, .. } if *precision <= 9 => 4.0,
        DataType::Decimal { precision, .. } if *precision <= 18 => 8.0,
        DataType::Decimal { .. } => 16.0,
        DataType::Array(_) | DataType::Map(..) | DataType::Json(_) | DataType::Dynamic { .. } => {
            48.0
        }
        DataType::Tuple(elems) => elems
            .elements
            .iter()
            .map(default_type_byte_width)
            .sum::<f64>()
            .max(8.0),
        _ => 16.0,
    }
}

/** Extract an ordered numeric representation from a scalar [`Value`] for range interpolation. */
fn value_as_f64(val: &Value) -> Option<f64> {
    match val {
        Value::UInt64(v) => Some(*v as f64),
        Value::Int64(v) => Some(*v as f64),
        Value::Float64(v) if v.is_finite() => Some(*v),
        Value::UInt128([lo, hi]) => Some(((*hi as u128) << 64 | (*lo as u128)) as f64),
        Value::Int128([lo, hi]) => {
            let v = (((*hi as u128) << 64) | (*lo as u128)) as i128;
            Some(v as f64)
        }
        _ => None,
    }
}

/** Check whether literal `val` falls strictly outside `[min, max]` (returns `true` if outside). */
fn literal_outside_bounds(val: &Value, min: &Value, max: &Value) -> bool {
    if let (Some(v), Some(lo), Some(hi)) = (value_as_f64(val), value_as_f64(min), value_as_f64(max))
    {
        return v < lo || v > hi;
    }
    if let (Value::String(v), Value::String(lo), Value::String(hi)) = (val, min, max) {
        return v.as_ref() < lo.as_ref() || v.as_ref() > hi.as_ref();
    }
    false
}

/** Estimate fraction of `[min, max]` satisfying `x <op> val` via linear interpolation. */
fn range_fraction(op: ComparisonOp, val: &Value, col: &ColStat) -> Option<f64> {
    let (Some(lo_val), Some(hi_val)) = (&col.min, &col.max) else {
        return None;
    };
    let (v, lo, hi) = (
        value_as_f64(val)?,
        value_as_f64(lo_val)?,
        value_as_f64(hi_val)?,
    );
    if hi < lo {
        return None;
    }
    let span = hi - lo;
    if !span.is_finite() {
        return None;
    }
    let frac = match op {
        ComparisonOp::Less => {
            if v <= lo {
                MIN_SELECTIVITY
            } else if v > hi {
                1.0
            } else if span <= 0.0 {
                MIN_SELECTIVITY
            } else {
                (v - lo) / span
            }
        }
        ComparisonOp::LessOrEquals => {
            if v < lo {
                MIN_SELECTIVITY
            } else if v >= hi || span <= 0.0 {
                1.0
            } else {
                (v - lo) / span
            }
        }
        ComparisonOp::Greater => {
            if v >= hi {
                MIN_SELECTIVITY
            } else if v < lo {
                1.0
            } else if span <= 0.0 {
                MIN_SELECTIVITY
            } else {
                (hi - v) / span
            }
        }
        ComparisonOp::GreaterOrEquals => {
            if v > hi {
                MIN_SELECTIVITY
            } else if v <= lo || span <= 0.0 {
                1.0
            } else {
                (hi - v) / span
            }
        }
        ComparisonOp::Equals | ComparisonOp::NotEquals => return None,
    };
    Some(frac.clamp(MIN_SELECTIVITY, 1.0))
}

/** Estimate the fraction of two column value domains `[min_a, max_a]` and `[min_b, max_b]` that overlap. */
fn range_overlap(a: &ColStat, b: &ColStat) -> f64 {
    let (Some(a_lo), Some(a_hi), Some(b_lo), Some(b_hi)) = (&a.min, &a.max, &b.min, &b.max) else {
        return 1.0;
    };
    if let (Some(al), Some(ah), Some(bl), Some(bh)) = (
        value_as_f64(a_lo),
        value_as_f64(a_hi),
        value_as_f64(b_lo),
        value_as_f64(b_hi),
    ) {
        if ah < bl || bh < al {
            return MIN_SELECTIVITY;
        }
        let overlap_lo = al.max(bl);
        let overlap_hi = ah.min(bh);
        let union_span = ah.max(bh) - al.min(bl);
        if !union_span.is_finite() || union_span <= 0.0 {
            return 1.0;
        }
        let overlap_span = (overlap_hi - overlap_lo).max(0.0);
        return (overlap_span / union_span).clamp(MIN_SELECTIVITY, 1.0);
    }
    if let (Value::String(al), Value::String(ah), Value::String(bl), Value::String(bh)) =
        (a_lo, a_hi, b_lo, b_hi)
        && (ah.as_ref() < bl.as_ref() || bh.as_ref() < al.as_ref())
    {
        return MIN_SELECTIVITY;
    }
    1.0
}

/** Flip a comparison operator when swapping `(literal <op> col)` into `(col <op'> literal)`. */
fn flip_comparison(op: ComparisonOp) -> ComparisonOp {
    match op {
        ComparisonOp::Equals => ComparisonOp::Equals,
        ComparisonOp::NotEquals => ComparisonOp::NotEquals,
        ComparisonOp::Less => ComparisonOp::Greater,
        ComparisonOp::LessOrEquals => ComparisonOp::GreaterOrEquals,
        ComparisonOp::Greater => ComparisonOp::Less,
        ComparisonOp::GreaterOrEquals => ComparisonOp::LessOrEquals,
    }
}

/** Unwrap a transparent `Cast` around a column reference when estimating column selectivity. */
fn unwrap_col_ref(expr: &EvalExpr) -> Option<usize> {
    match expr {
        EvalExpr::Column(i) => Some(*i),
        EvalExpr::Cast { operand, .. } => unwrap_col_ref(operand),
        _ => None,
    }
}

/** Extract a literal value, unwrapping transparent constant casts when present. */
fn unwrap_literal(expr: &EvalExpr) -> Option<&Value> {
    match expr {
        EvalExpr::Literal(v) => Some(v),
        EvalExpr::Cast { operand, .. } => unwrap_literal(operand),
        _ => None,
    }
}

/** Flatten nested `EvalExpr::And` into a flat vector of conjunct references. */
fn collect_and_conjuncts<'a>(expr: &'a EvalExpr, out: &mut Vec<&'a EvalExpr>) {
    match expr {
        EvalExpr::And(l, r) => {
            collect_and_conjuncts(l, out);
            collect_and_conjuncts(r, out);
        }
        _ => out.push(expr),
    }
}

/** Flatten nested `EvalExpr::Or` into a flat vector of disjunct references. */
fn collect_or_disjuncts<'a>(expr: &'a EvalExpr, out: &mut Vec<&'a EvalExpr>) {
    match expr {
        EvalExpr::Or(l, r) => {
            collect_or_disjuncts(l, out);
            collect_or_disjuncts(r, out);
        }
        _ => out.push(expr),
    }
}

/**
 * Combine multiple conjunctive selectivities using exponential correlation dampening:
 * `prod_{i=0}^{m-1} s_i ^ (0.5 ^ min(i, 3))` after sorting ascending (`s_0 <= s_1 <= ...`).
 */
pub(crate) fn combine_and_selectivities(mut sels: Vec<f64>) -> f64 {
    if sels.is_empty() {
        return 1.0;
    }
    sels.sort_by(|a, b| a.total_cmp(b));
    let mut combined = 1.0;
    for (idx, s) in sels.into_iter().enumerate() {
        let exponent = match idx {
            0 => 1.0,
            1 => 0.5,
            2 => 0.25,
            _ => 0.125,
        };
        combined *= s.clamp(MIN_SELECTIVITY, 1.0).powf(exponent);
    }
    combined.clamp(MIN_SELECTIVITY, 1.0)
}

/**
 * Estimate the selectivity (in `[MIN_SELECTIVITY, 1.0]`) of predicate `expr` evaluated
 * against a relation with statistics `rel`.
 */
pub fn estimate_predicate_selectivity(expr: &EvalExpr, rel: &RelationStats) -> f64 {
    match expr {
        EvalExpr::Literal(v) => match v {
            Value::Null => MIN_SELECTIVITY,
            Value::UInt64(0) | Value::Int64(0) => MIN_SELECTIVITY,
            Value::Float64(f) if *f == 0.0 || f.is_nan() => MIN_SELECTIVITY,
            _ => 1.0,
        },
        EvalExpr::And(..) => {
            let mut conjuncts = Vec::new();
            collect_and_conjuncts(expr, &mut conjuncts);
            let sels = conjuncts
                .into_iter()
                .map(|c| estimate_predicate_selectivity(c, rel))
                .collect();
            combine_and_selectivities(sels)
        }
        EvalExpr::Or(..) => {
            let mut disjuncts = Vec::new();
            collect_or_disjuncts(expr, &mut disjuncts);
            let mut complement = 1.0;
            for d in disjuncts {
                let s = estimate_predicate_selectivity(d, rel).clamp(MIN_SELECTIVITY, 1.0);
                complement *= 1.0 - s;
            }
            (1.0 - complement).clamp(MIN_SELECTIVITY, 1.0)
        }
        EvalExpr::Logic { op, args, .. } => match op {
            LogicalOp::Not => {
                let inner = args
                    .first()
                    .map_or(0.5, |a| estimate_predicate_selectivity(a, rel));
                (1.0 - inner).clamp(MIN_SELECTIVITY, 1.0)
            }
            LogicalOp::And => {
                let sels = args
                    .iter()
                    .map(|a| estimate_predicate_selectivity(a, rel))
                    .collect();
                combine_and_selectivities(sels)
            }
            LogicalOp::Or => {
                let mut complement = 1.0;
                for a in args {
                    let s = estimate_predicate_selectivity(a, rel).clamp(MIN_SELECTIVITY, 1.0);
                    complement *= 1.0 - s;
                }
                (1.0 - complement).clamp(MIN_SELECTIVITY, 1.0)
            }
            LogicalOp::Xor => 0.5,
        },
        EvalExpr::IsNull(inner) => {
            if let Some(col_idx) = unwrap_col_ref(inner)
                && let Some(col) = rel.columns.get(col_idx)
            {
                return col.null_fraction.clamp(MIN_SELECTIVITY, 1.0);
            }
            DEFAULT_NULLABLE_NULL_FRAC
        }
        EvalExpr::NotNull(inner) => {
            if let Some(col_idx) = unwrap_col_ref(inner)
                && let Some(col) = rel.columns.get(col_idx)
            {
                return (1.0 - col.null_fraction).clamp(MIN_SELECTIVITY, 1.0);
            }
            1.0 - DEFAULT_NULLABLE_NULL_FRAC
        }
        EvalExpr::Compare {
            op,
            null_safe,
            left,
            right,
            ..
        } => {
            // Normalize `lit <op> col` -> `col <op'> lit`.
            let (col_idx, lit, eff_op) =
                if let (Some(c), Some(v)) = (unwrap_col_ref(left), unwrap_literal(right)) {
                    (Some(c), Some(v), *op)
                } else if let (Some(v), Some(c)) = (unwrap_literal(left), unwrap_col_ref(right)) {
                    (Some(c), Some(v), flip_comparison(*op))
                } else {
                    (None, None, *op)
                };

            if let (Some(c), Some(v)) = (col_idx, lit) {
                if v.is_null() {
                    return if *null_safe {
                        let nf = rel
                            .columns
                            .get(c)
                            .map_or(DEFAULT_NULLABLE_NULL_FRAC, |col| col.null_fraction);
                        match eff_op {
                            ComparisonOp::Equals => nf.clamp(MIN_SELECTIVITY, 1.0),
                            ComparisonOp::NotEquals => (1.0 - nf).clamp(MIN_SELECTIVITY, 1.0),
                            _ => MIN_SELECTIVITY,
                        }
                    } else {
                        MIN_SELECTIVITY
                    };
                }
                let Some(col) = rel.columns.get(c) else {
                    return default_cmp_selectivity(eff_op);
                };
                let non_null = (1.0 - col.null_fraction).clamp(MIN_SELECTIVITY, 1.0);
                return match eff_op {
                    ComparisonOp::Equals => {
                        if let (Some(lo), Some(hi)) = (&col.min, &col.max)
                            && literal_outside_bounds(v, lo, hi)
                        {
                            return MIN_SELECTIVITY;
                        }
                        let base = match col.ndv {
                            Some(ndv) => 1.0 / ndv.max(1.0),
                            None => DEFAULT_EQ_SELECTIVITY,
                        };
                        (base * non_null).clamp(MIN_SELECTIVITY, 1.0)
                    }
                    ComparisonOp::NotEquals => {
                        let eq = if let (Some(lo), Some(hi)) = (&col.min, &col.max)
                            && literal_outside_bounds(v, lo, hi)
                        {
                            0.0
                        } else {
                            match col.ndv {
                                Some(ndv) => 1.0 / ndv.max(1.0),
                                None => DEFAULT_EQ_SELECTIVITY,
                            }
                        };
                        let base = (1.0 - eq).clamp(MIN_SELECTIVITY, 1.0);
                        (base * non_null).clamp(MIN_SELECTIVITY, 1.0)
                    }
                    ComparisonOp::Less
                    | ComparisonOp::LessOrEquals
                    | ComparisonOp::Greater
                    | ComparisonOp::GreaterOrEquals => {
                        let frac =
                            range_fraction(eff_op, v, col).unwrap_or(DEFAULT_RANGE_SELECTIVITY);
                        (frac * non_null).clamp(MIN_SELECTIVITY, 1.0)
                    }
                };
            }

            // Column-to-column comparison inside the same relation.
            if let (Some(c1), Some(c2)) = (unwrap_col_ref(left), unwrap_col_ref(right)) {
                let s1 = rel.columns.get(c1);
                let s2 = rel.columns.get(c2);
                return match (op, s1, s2) {
                    (ComparisonOp::Equals, Some(a), Some(b)) => {
                        let nn = (1.0 - a.null_fraction) * (1.0 - b.null_fraction);
                        let ov = range_overlap(a, b);
                        let denom = match (a.ndv, b.ndv) {
                            (Some(na), Some(nb)) => na.max(nb).max(1.0),
                            (Some(n), None) | (None, Some(n)) => n.max(1.0),
                            (None, None) => 1.0 / DEFAULT_EQ_SELECTIVITY,
                        };
                        (nn * ov / denom).clamp(MIN_SELECTIVITY, 1.0)
                    }
                    (ComparisonOp::NotEquals, Some(a), Some(b)) => {
                        let nn = (1.0 - a.null_fraction) * (1.0 - b.null_fraction);
                        let denom = match (a.ndv, b.ndv) {
                            (Some(na), Some(nb)) => na.max(nb).max(1.0),
                            (Some(n), None) | (None, Some(n)) => n.max(1.0),
                            (None, None) => 1.0 / DEFAULT_EQ_SELECTIVITY,
                        };
                        (nn * (1.0 - 1.0 / denom)).clamp(MIN_SELECTIVITY, 1.0)
                    }
                    _ => default_cmp_selectivity(*op),
                };
            }

            default_cmp_selectivity(*op)
        }
        EvalExpr::Between {
            negated,
            subject,
            low,
            high,
            ..
        } => {
            let mut base = DEFAULT_BETWEEN_SELECTIVITY;
            if let (Some(c), Some(lo), Some(hi)) = (
                unwrap_col_ref(subject),
                unwrap_literal(low),
                unwrap_literal(high),
            ) && let Some(col) = rel.columns.get(c)
            {
                let non_null = (1.0 - col.null_fraction).clamp(MIN_SELECTIVITY, 1.0);
                if let (Some(ge_frac), Some(le_frac)) = (
                    range_fraction(ComparisonOp::GreaterOrEquals, lo, col),
                    range_fraction(ComparisonOp::LessOrEquals, hi, col),
                ) {
                    // Fraction in [lo, hi] = max(0, le_frac + ge_frac - 1.0).
                    let inside = (le_frac + ge_frac - 1.0).clamp(MIN_SELECTIVITY, 1.0);
                    base = (inside * non_null).clamp(MIN_SELECTIVITY, 1.0);
                } else {
                    base = (DEFAULT_BETWEEN_SELECTIVITY * non_null).clamp(MIN_SELECTIVITY, 1.0);
                }
            }
            if *negated {
                (1.0 - base).clamp(MIN_SELECTIVITY, 1.0)
            } else {
                base
            }
        }
        EvalExpr::InList {
            negated,
            subject,
            set,
            items,
            ..
        } => {
            let total_k = set.values.len() + items.len();
            if total_k == 0 {
                return if *negated { 1.0 } else { MIN_SELECTIVITY };
            }
            let base = if let Some(c) = unwrap_col_ref(subject)
                && let Some(col) = rel.columns.get(c)
            {
                let non_null = (1.0 - col.null_fraction).clamp(MIN_SELECTIVITY, 1.0);
                let in_range_const = if let (Some(lo), Some(hi)) = (&col.min, &col.max) {
                    set.values
                        .iter()
                        .filter(|v| !literal_outside_bounds(v, lo, hi))
                        .count()
                } else {
                    set.values.len()
                };
                let effective_k = in_range_const + items.len();
                if effective_k == 0 {
                    MIN_SELECTIVITY
                } else if let Some(ndv) = col.ndv {
                    ((effective_k as f64 / ndv.max(1.0)).min(1.0) * non_null)
                        .clamp(MIN_SELECTIVITY, 1.0)
                } else {
                    ((effective_k as f64 * 0.05).min(0.5) * non_null).clamp(MIN_SELECTIVITY, 1.0)
                }
            } else {
                (total_k as f64 * 0.05).clamp(MIN_SELECTIVITY, 0.5)
            };
            if *negated {
                (1.0 - base).clamp(MIN_SELECTIVITY, 1.0)
            } else {
                base
            }
        }
        EvalExpr::Like {
            call,
            subject,
            pattern,
            ..
        } => {
            let negated = call.source().negated;
            let raw = if let Some(Value::String(bytes)) = unwrap_literal(pattern) {
                let pat = bytes.as_ref();
                let has_wild = pat.contains(&b'%') || pat.contains(&b'_');
                if !has_wild {
                    if let Some(c) = unwrap_col_ref(subject)
                        && let Some(ndv) = rel.columns.get(c).and_then(|col| col.ndv)
                    {
                        (1.0 / ndv.max(1.0)).clamp(MIN_SELECTIVITY, 1.0)
                    } else {
                        0.05
                    }
                } else if !pat.starts_with(b"%") && !pat.starts_with(b"_") {
                    // Prefix pattern (`'foo%'`)
                    0.10
                } else {
                    // Substring / suffix pattern (`'%foo%'`)
                    0.25
                }
            } else {
                0.25
            };
            if negated {
                (1.0 - raw).clamp(MIN_SELECTIVITY, 1.0)
            } else {
                raw
            }
        }
        EvalExpr::Exists { .. } | EvalExpr::InSubquery { .. } | EvalExpr::InSubqueryRow { .. } => {
            0.5
        }
        _ => DEFAULT_RANGE_SELECTIVITY,
    }
}

fn default_cmp_selectivity(op: ComparisonOp) -> f64 {
    match op {
        ComparisonOp::Equals => DEFAULT_EQ_SELECTIVITY,
        ComparisonOp::NotEquals => 1.0 - DEFAULT_EQ_SELECTIVITY,
        ComparisonOp::Less
        | ComparisonOp::LessOrEquals
        | ComparisonOp::Greater
        | ComparisonOp::GreaterOrEquals => DEFAULT_RANGE_SELECTIVITY,
    }
}

/** Estimate selectivity of primary-key [`KeyTerm`] bounds on a [`SortingKeyScan`]. */
fn estimate_key_terms_selectivity(terms: &[KeyTerm], table: &TableDef, rel: &RelationStats) -> f64 {
    let Some(sk) = &table.storage.sorting_key else {
        return 1.0;
    };
    let mut sels = Vec::new();
    for (idx, term) in terms.iter().enumerate() {
        let Some(&col_idx) = sk.columns.get(idx) else {
            break;
        };
        let col = rel.columns.get(col_idx);
        let term_sel = match term {
            KeyTerm::Union(branches) => {
                if branches.is_empty() {
                    MIN_SELECTIVITY
                } else {
                    let mut complement = 1.0;
                    for branch in branches {
                        let bs = estimate_key_terms_selectivity(branch, table, rel);
                        complement *= 1.0 - bs;
                    }
                    (1.0 - complement).clamp(MIN_SELECTIVITY, 1.0)
                }
            }
            KeyTerm::Values(vals) => {
                if vals.is_empty() {
                    MIN_SELECTIVITY
                } else if let Some(col) = col {
                    let mut in_range = 0usize;
                    for expr in vals {
                        if let Some(v) = unwrap_literal(expr) {
                            if v.is_null() {
                                continue;
                            }
                            if let (Some(lo), Some(hi)) = (&col.min, &col.max)
                                && literal_outside_bounds(v, lo, hi)
                            {
                                continue;
                            }
                            in_range += 1;
                        } else {
                            in_range += 1;
                        }
                    }
                    if in_range == 0 {
                        MIN_SELECTIVITY
                    } else if let Some(ndv) = col.ndv {
                        (in_range as f64 / ndv.max(1.0)).clamp(MIN_SELECTIVITY, 1.0)
                    } else {
                        (in_range as f64 * DEFAULT_EQ_SELECTIVITY).clamp(MIN_SELECTIVITY, 0.5)
                    }
                } else {
                    (vals.len() as f64 * DEFAULT_EQ_SELECTIVITY).clamp(MIN_SELECTIVITY, 0.5)
                }
            }
            KeyTerm::Range { low, high } => {
                let lo_frac = low.as_ref().and_then(|b| {
                    let v = unwrap_literal(&b.value)?;
                    let op = if b.inclusive {
                        ComparisonOp::GreaterOrEquals
                    } else {
                        ComparisonOp::Greater
                    };
                    col.and_then(|c| range_fraction(op, v, c))
                });
                let hi_frac = high.as_ref().and_then(|b| {
                    let v = unwrap_literal(&b.value)?;
                    let op = if b.inclusive {
                        ComparisonOp::LessOrEquals
                    } else {
                        ComparisonOp::Less
                    };
                    col.and_then(|c| range_fraction(op, v, c))
                });
                match (lo_frac, hi_frac) {
                    (Some(l), Some(h)) => (l + h - 1.0).clamp(MIN_SELECTIVITY, 1.0),
                    (Some(f), None) | (None, Some(f)) => f,
                    (None, None) => {
                        if low.is_some() && high.is_some() {
                            DEFAULT_BETWEEN_SELECTIVITY
                        } else if low.is_some() || high.is_some() {
                            DEFAULT_RANGE_SELECTIVITY
                        } else {
                            1.0
                        }
                    }
                }
            }
        };
        sels.push(term_sel);
    }
    combine_and_selectivities(sels)
}

/** Estimate conservative selectivity of partition-level pruning predicates. */
fn estimate_partition_filter_selectivity(preds: &[PartitionPredicate]) -> f64 {
    if preds.is_empty() {
        return 1.0;
    }
    let sels = preds
        .iter()
        .map(|p| match p {
            PartitionPredicate::KeyItem { op, .. }
            | PartitionPredicate::ColumnMinMax { op, .. } => default_cmp_selectivity(*op),
            PartitionPredicate::KeyItemIn { values, .. }
            | PartitionPredicate::ColumnIn { values, .. } => {
                (values.len() as f64 * 0.10).clamp(MIN_SELECTIVITY, 0.5)
            }
            PartitionPredicate::KeyItemNull { is_null, .. } => {
                if *is_null {
                    DEFAULT_NULLABLE_NULL_FRAC
                } else {
                    1.0 - DEFAULT_NULLABLE_NULL_FRAC
                }
            }
            PartitionPredicate::Or(branches) => {
                let mut complement = 1.0;
                for branch in branches {
                    complement *= 1.0 - estimate_partition_filter_selectivity(branch);
                }
                (1.0 - complement).clamp(MIN_SELECTIVITY, 1.0)
            }
        })
        .collect();
    combine_and_selectivities(sels)
}

/** Estimate base-table scan statistics for a [`SeqScan`] or [`SortingKeyScan`]. */
fn estimate_base_scan(
    db: DatabaseId,
    table_name: &str,
    projected: Option<&[usize]>,
    catalog: &dyn Catalog,
    stats: &dyn PlanStatsProvider,
) -> RelationStats {
    let td = catalog.table_in(db, table_name).ok().flatten();
    let table_stats = stats.table_stats(db, table_name);
    let known = table_stats.as_ref().and_then(|s| s.rows).is_some();
    let rows = table_stats
        .as_ref()
        .and_then(|s| s.rows)
        .map(|r| r as f64)
        .unwrap_or(DEFAULT_UNKNOWN_ROWS);

    let columns: Vec<ColStat> = match td {
        Some(def) => def
            .columns
            .iter()
            .enumerate()
            .map(|(idx, col_def)| {
                if let Some(cs) = table_stats
                    .as_ref()
                    .and_then(|ts| ts.columns.iter().find(|c| c.column == idx))
                {
                    ColStat::from_storage(&col_def.data_type, rows, cs)
                } else {
                    ColStat::from_type(&col_def.data_type)
                }
            })
            .collect(),
        None => Vec::new(),
    };

    // Compute projected average row width in bytes.
    let col_sum_bytes: f64 = match projected {
        Some(cols) if !cols.is_empty() => cols
            .iter()
            .filter_map(|&i| columns.get(i))
            .map(|c| c.avg_byte_width)
            .sum(),
        Some(_) => 8.0,
        None => columns.iter().map(|c| c.avg_byte_width).sum(),
    };
    let avg_row_bytes = if let Some(total_bytes) = table_stats.as_ref().and_then(|s| s.total_bytes)
        && rows > 0.0
        && projected.is_none()
    {
        (total_bytes as f64 / rows).max(col_sum_bytes).max(8.0)
    } else if let Some(total_bytes) = table_stats.as_ref().and_then(|s| s.total_bytes)
        && rows > 0.0
        && !columns.is_empty()
    {
        let full_sum: f64 = columns
            .iter()
            .map(|c| c.avg_byte_width)
            .sum::<f64>()
            .max(1.0);
        let scale = (col_sum_bytes / full_sum).clamp(0.1, 1.0);
        ((total_bytes as f64 / rows) * scale)
            .max(col_sum_bytes)
            .max(8.0)
    } else {
        col_sum_bytes.max(8.0)
    };

    RelationStats {
        rows,
        avg_row_bytes,
        columns,
        known,
    }
}

/** Estimate statistics for a [`SeqScan`]. */
pub fn estimate_seq_scan_stats(
    scan: &SeqScan,
    catalog: &dyn Catalog,
    stats: &dyn PlanStatsProvider,
) -> RelationStats {
    estimate_base_scan(
        scan.db,
        &scan.table,
        scan.columns.as_deref(),
        catalog,
        stats,
    )
}

/** Estimate statistics for a [`SortingKeyScan`], incorporating key, partition, and `PREWHERE` pruning. */
pub fn estimate_sorting_key_scan_stats(
    scan: &SortingKeyScan,
    catalog: &dyn Catalog,
    stats: &dyn PlanStatsProvider,
) -> RelationStats {
    let mut rel = estimate_base_scan(
        scan.db,
        &scan.table,
        scan.columns.as_deref(),
        catalog,
        stats,
    );
    let td = catalog.table_in(scan.db, &scan.table).ok().flatten();

    // If the live storage provider reports exact primary-key granule pruning via `scan_cost`,
    // prefer that upper bound over heuristic key-range interpolation.
    if let Some((cand_rows, cand_bytes)) = stats.scan_cost(scan) {
        let pruned_rows = cand_rows as f64;
        if pruned_rows < rel.rows || !rel.known {
            rel.rows = pruned_rows;
            rel.known = true;
            if cand_rows > 0 && cand_bytes > 0 {
                rel.avg_row_bytes = (cand_bytes as f64 / pruned_rows).max(8.0);
            }
            rel.columns = rel.columns.iter().map(|c| c.scale_ndv(rel.rows)).collect();
        }
    } else {
        let mut sels = Vec::new();
        if !scan.key.is_empty()
            && let Some(def) = td
        {
            sels.push(estimate_key_terms_selectivity(&scan.key, def, &rel));
        }
        if !scan.partition_filter.is_empty() {
            sels.push(estimate_partition_filter_selectivity(
                &scan.partition_filter,
            ));
        }
        if !sels.is_empty() {
            rel = rel.apply_selectivity(combine_and_selectivities(sels));
        }
    }

    if let Some(prewhere) = &scan.prewhere {
        let sel = estimate_predicate_selectivity(prewhere, &rel);
        rel = rel.apply_selectivity(sel);
    }

    rel
}

/** Fallback NDV heuristic when a column lacks explicit distinct-count metadata. */
fn fallback_ndv(rows: f64) -> f64 {
    if rows <= 1.0 {
        1.0
    } else {
        // Conservative square-root/capped heuristic: large tables have high key cardinality.
        (rows * 0.5).max(1.0)
    }
}

/**
 * Estimate output [`RelationStats`] of joining `left` and `right` with `join_type`,
 * equijoin key expressions `(left_keys, right_keys)`, and optional residual predicate `on`
 * (bound against `[left ++ right]`).
 */
pub fn estimate_join_stats(
    left: &RelationStats,
    right: &RelationStats,
    join_type: &JoinType,
    left_keys: &[EvalExpr],
    right_keys: &[EvalExpr],
    on: Option<&EvalExpr>,
) -> RelationStats {
    let known = left.known && right.known;

    // Combine column vectors for residual evaluation and output propagation.
    let mut combined_cols = Vec::with_capacity(left.columns.len() + right.columns.len());
    combined_cols.extend(left.columns.iter().cloned());
    combined_cols.extend(right.columns.iter().cloned());

    // Compute per-key equijoin selectivities.
    let mut key_sels = Vec::with_capacity(left_keys.len());
    let mut semi_match_probs_l = Vec::with_capacity(left_keys.len());
    let mut semi_match_probs_r = Vec::with_capacity(left_keys.len());

    for (lk, rk) in left_keys.iter().zip(right_keys) {
        let l_col = unwrap_col_ref(lk).and_then(|i| left.columns.get(i));
        let r_col = unwrap_col_ref(rk).and_then(|i| right.columns.get(i));

        let (nn_l, nn_r, ov, ndv_l, ndv_r) = match (l_col, r_col) {
            (Some(lc), Some(rc)) => (
                (1.0 - lc.null_fraction).clamp(0.0, 1.0),
                (1.0 - rc.null_fraction).clamp(0.0, 1.0),
                range_overlap(lc, rc),
                lc.ndv.unwrap_or_else(|| fallback_ndv(left.rows)).max(1.0),
                rc.ndv.unwrap_or_else(|| fallback_ndv(right.rows)).max(1.0),
            ),
            (Some(lc), None) => (
                (1.0 - lc.null_fraction).clamp(0.0, 1.0),
                1.0,
                1.0,
                lc.ndv.unwrap_or_else(|| fallback_ndv(left.rows)).max(1.0),
                fallback_ndv(right.rows).max(1.0),
            ),
            (None, Some(rc)) => (
                1.0,
                (1.0 - rc.null_fraction).clamp(0.0, 1.0),
                1.0,
                fallback_ndv(left.rows).max(1.0),
                rc.ndv.unwrap_or_else(|| fallback_ndv(right.rows)).max(1.0),
            ),
            (None, None) => (
                1.0,
                1.0,
                1.0,
                fallback_ndv(left.rows).max(1.0),
                fallback_ndv(right.rows).max(1.0),
            ),
        };

        let denom = ndv_l.max(ndv_r).max(1.0);
        let sel = (nn_l * nn_r * ov / denom).clamp(MIN_SELECTIVITY, 1.0);
        key_sels.push(sel);

        let prob_l = (nn_l * ov * (ndv_r / ndv_l).min(1.0)).clamp(0.0, 1.0);
        let prob_r = (nn_r * ov * (ndv_l / ndv_r).min(1.0)).clamp(0.0, 1.0);
        semi_match_probs_l.push(prob_l);
        semi_match_probs_r.push(prob_r);
    }

    let eq_sel = if key_sels.is_empty() {
        1.0
    } else {
        combine_and_selectivities(key_sels)
    };

    let tmp_combined = RelationStats {
        rows: (left.rows * right.rows).max(1.0),
        avg_row_bytes: left.avg_row_bytes + right.avg_row_bytes,
        columns: combined_cols.clone(),
        known,
    };
    let residual_sel = on.map_or(1.0, |pred| {
        estimate_predicate_selectivity(pred, &tmp_combined)
    });

    let inner_rows = if left.rows <= 0.0 || right.rows <= 0.0 {
        0.0
    } else {
        (left.rows * right.rows * eq_sel * residual_sel).clamp(0.0, left.rows * right.rows)
    };

    let out_rows = match join_type {
        JoinType::Inner | JoinType::Asof => inner_rows,
        JoinType::Cross => (left.rows * right.rows * residual_sel).max(0.0),
        JoinType::Left | JoinType::AsofLeft => inner_rows.max(left.rows),
        JoinType::Right => inner_rows.max(right.rows),
        JoinType::Full => (left.rows + right.rows - inner_rows)
            .max(inner_rows)
            .max(left.rows)
            .max(right.rows),
        JoinType::Semi => {
            if left.rows <= 0.0 || right.rows <= 0.0 {
                0.0
            } else if semi_match_probs_l.is_empty() {
                (left.rows * residual_sel).clamp(0.0, left.rows)
            } else {
                let p = combine_and_selectivities(semi_match_probs_l) * residual_sel;
                (left.rows * p).clamp(0.0, left.rows)
            }
        }
        JoinType::RightSemi => {
            if left.rows <= 0.0 || right.rows <= 0.0 {
                0.0
            } else if semi_match_probs_r.is_empty() {
                (right.rows * residual_sel).clamp(0.0, right.rows)
            } else {
                let p = combine_and_selectivities(semi_match_probs_r) * residual_sel;
                (right.rows * p).clamp(0.0, right.rows)
            }
        }
        JoinType::Anti => {
            if left.rows <= 0.0 {
                0.0
            } else if right.rows <= 0.0 {
                left.rows
            } else {
                let semi = if semi_match_probs_l.is_empty() {
                    left.rows * residual_sel
                } else {
                    left.rows * combine_and_selectivities(semi_match_probs_l) * residual_sel
                };
                (left.rows - semi).clamp(0.0, left.rows)
            }
        }
        JoinType::RightAnti => {
            if right.rows <= 0.0 {
                0.0
            } else if left.rows <= 0.0 {
                right.rows
            } else {
                let semi = if semi_match_probs_r.is_empty() {
                    right.rows * residual_sel
                } else {
                    right.rows * combine_and_selectivities(semi_match_probs_r) * residual_sel
                };
                (right.rows - semi).clamp(0.0, right.rows)
            }
        }
    };

    // Update joined key NDVs and null fractions on output columns.
    if matches!(join_type, JoinType::Inner) {
        let left_len = left.columns.len();
        for (lk, rk) in left_keys.iter().zip(right_keys) {
            if let (Some(li), Some(ri)) = (unwrap_col_ref(lk), unwrap_col_ref(rk))
                && li < left_len
                && ri < right.columns.len()
            {
                let ndv_min = match (combined_cols[li].ndv, combined_cols[left_len + ri].ndv) {
                    (Some(a), Some(b)) => Some(a.min(b).min(out_rows.max(1.0))),
                    (Some(a), None) | (None, Some(a)) => Some(a.min(out_rows.max(1.0))),
                    (None, None) => None,
                };
                combined_cols[li].ndv = ndv_min;
                combined_cols[li].null_fraction = 0.0;
                combined_cols[left_len + ri].ndv = ndv_min;
                combined_cols[left_len + ri].null_fraction = 0.0;
            }
        }
    }

    // Account for NULL-padded columns on outer joins.
    let left_len = left.columns.len();
    if matches!(
        join_type,
        JoinType::Left | JoinType::Full | JoinType::AsofLeft
    ) && out_rows > 0.0
        && inner_rows < out_rows
    {
        let pad_frac = ((out_rows - inner_rows) / out_rows).clamp(0.0, 1.0);
        for col in combined_cols.iter_mut().skip(left_len) {
            col.null_fraction =
                (col.null_fraction + (1.0 - col.null_fraction) * pad_frac).clamp(0.0, 1.0);
        }
    }
    if matches!(join_type, JoinType::Right | JoinType::Full)
        && out_rows > 0.0
        && inner_rows < out_rows
    {
        let pad_frac = ((out_rows - inner_rows) / out_rows).clamp(0.0, 1.0);
        for col in combined_cols.iter_mut().take(left_len) {
            col.null_fraction =
                (col.null_fraction + (1.0 - col.null_fraction) * pad_frac).clamp(0.0, 1.0);
        }
    }

    let (avg_row_bytes, out_cols) = match join_type {
        JoinType::Semi | JoinType::Anti => (
            left.avg_row_bytes.max(8.0),
            combined_cols.into_iter().take(left_len).collect(),
        ),
        JoinType::RightSemi | JoinType::RightAnti => (
            right.avg_row_bytes.max(8.0),
            combined_cols.into_iter().skip(left_len).collect(),
        ),
        _ => (
            (left.avg_row_bytes + right.avg_row_bytes).max(8.0),
            combined_cols,
        ),
    };

    RelationStats {
        rows: out_rows,
        avg_row_bytes,
        columns: out_cols,
        known,
    }
}

/** Estimate output [`RelationStats`] for an [`Aggregate`] operator. */
fn estimate_aggregate_stats(agg: &Aggregate, input: &RelationStats) -> RelationStats {
    let mut out_cols = Vec::with_capacity(agg.output_key_count() + agg.aggregates.len());
    let mut group_ndvs = Vec::with_capacity(agg.group_by.len());

    for (expr, ty) in agg.group_by.iter().zip(&agg.group_types) {
        let col = if let Some(src) = unwrap_col_ref(expr)
            && let Some(c) = input.columns.get(src)
        {
            c.clone()
        } else {
            ColStat::from_type(ty)
        };
        let ndv = col.ndv.unwrap_or_else(|| (input.rows.sqrt()).max(1.0));
        group_ndvs.push(ndv.max(1.0));
        out_cols.push(col);
    }
    if agg.has_grouping_id() {
        out_cols.push(ColStat::from_type(&DataType::UInt64));
    }
    for call in &agg.aggregates {
        out_cols.push(ColStat::from_type(&call.bound.return_type));
    }

    let mut rows = if agg.group_by.is_empty() {
        1.0
    } else {
        // Combine multi-key NDVs with dampening to account for correlation across group keys.
        group_ndvs.sort_by(|a, b| b.total_cmp(a));
        let mut prod = 1.0;
        for (idx, ndv) in group_ndvs.into_iter().enumerate() {
            let exp = match idx {
                0 => 1.0,
                1 => 0.75,
                _ => 0.5,
            };
            prod *= ndv.powf(exp);
            if prod >= input.rows {
                prod = input.rows;
                break;
            }
        }
        let sets_mult = agg.grouping_sets.len().max(1) as f64;
        (prod * sets_mult).clamp(1.0, (input.rows * sets_mult).max(1.0))
    };

    let avg_row_bytes = out_cols
        .iter()
        .map(|c| c.avg_byte_width)
        .sum::<f64>()
        .max(8.0);
    let mut out = RelationStats {
        rows,
        avg_row_bytes,
        columns: out_cols,
        known: input.known,
    };
    if let Some(having) = &agg.having {
        let sel = estimate_predicate_selectivity(having, &out);
        rows = (out.rows * sel).max(if out.rows > 0.0 { 1.0 } else { 0.0 });
        out.rows = rows;
    }
    out
}

/**
 * Recursively estimate [`RelationStats`] for any [`PlanNode`].
 *
 * Pure read-only pass; never mutates storage or catalog state and never uses randomized
 * hash iteration.
 */
pub fn estimate_node_stats(
    node: &PlanNode,
    catalog: &dyn Catalog,
    stats: &dyn PlanStatsProvider,
) -> RelationStats {
    match node {
        PlanNode::SeqScan(scan) => estimate_seq_scan_stats(scan, catalog, stats),
        PlanNode::SortingKeyScan(scan) => estimate_sorting_key_scan_stats(scan, catalog, stats),
        PlanNode::SingleRow => RelationStats {
            rows: 1.0,
            avg_row_bytes: 8.0,
            columns: Vec::new(),
            known: true,
        },
        PlanNode::Values { rows } => {
            let width = rows.first().map_or(0, Vec::len);
            RelationStats {
                rows: rows.len() as f64,
                avg_row_bytes: (width as f64 * 16.0).max(8.0),
                columns: vec![ColStat::from_type(&DataType::Int64); width],
                known: true,
            }
        }
        PlanNode::Filter { input, predicate } => {
            let child = estimate_node_stats(input, catalog, stats);
            let sel = estimate_predicate_selectivity(predicate, &child);
            child.apply_selectivity(sel)
        }
        PlanNode::Project {
            input,
            exprs,
            types,
        } => {
            let child = estimate_node_stats(input, catalog, stats);
            let columns: Vec<ColStat> = exprs
                .iter()
                .zip(types)
                .map(|(expr, ty)| match unwrap_col_ref(expr) {
                    Some(idx) if idx < child.columns.len() => child.columns[idx].clone(),
                    _ => ColStat::from_type(ty),
                })
                .collect();
            let avg_row_bytes = columns
                .iter()
                .map(|c| c.avg_byte_width)
                .sum::<f64>()
                .max(8.0);
            RelationStats {
                rows: child.rows,
                avg_row_bytes,
                columns,
                known: child.known,
            }
        }
        PlanNode::Join(join) => estimate_join_node_stats(join, catalog, stats),
        PlanNode::Aggregate(agg) => {
            let child = estimate_node_stats(&agg.input, catalog, stats);
            estimate_aggregate_stats(agg, &child)
        }
        PlanNode::Distinct {
            input,
            column_types,
            ..
        } => {
            let child = estimate_node_stats(input, catalog, stats);
            let mut ndvs: Vec<f64> = child
                .columns
                .iter()
                .map(|c| c.ndv.unwrap_or_else(|| child.rows.sqrt().max(1.0)))
                .collect();
            let rows = if ndvs.is_empty() {
                child.rows.min(1.0)
            } else {
                ndvs.sort_by(|a, b| b.total_cmp(a));
                let mut prod = 1.0;
                for (i, n) in ndvs.into_iter().enumerate() {
                    let exp = if i == 0 { 1.0 } else { 0.75 };
                    prod *= n.max(1.0).powf(exp);
                    if prod >= child.rows {
                        prod = child.rows;
                        break;
                    }
                }
                prod.clamp(0.0, child.rows)
            };
            let avg_row_bytes = if child.columns.is_empty() {
                column_types
                    .iter()
                    .map(default_type_byte_width)
                    .sum::<f64>()
                    .max(8.0)
            } else {
                child.avg_row_bytes
            };
            RelationStats {
                rows,
                avg_row_bytes,
                columns: child.columns.iter().map(|c| c.scale_ndv(rows)).collect(),
                known: child.known,
            }
        }
        PlanNode::DistinctOn(d) => {
            let child = estimate_node_stats(&d.input, catalog, stats);
            let est_rows = (child.rows * 0.5).max(if child.rows > 0.0 { 1.0 } else { 0.0 });
            RelationStats {
                rows: est_rows,
                avg_row_bytes: child.avg_row_bytes,
                columns: child
                    .columns
                    .iter()
                    .map(|c| c.scale_ndv(est_rows))
                    .collect(),
                known: child.known,
            }
        }
        PlanNode::Limit {
            input,
            limit,
            offset,
            ..
        } => {
            let child = estimate_node_stats(input, catalog, stats);
            let skip = match offset {
                Some(RowBound::Known(RowCount::Head(n))) => *n as f64,
                _ => 0.0,
            };
            let after_offset = (child.rows - skip).max(0.0);
            let rows = match limit {
                Some(RowBound::Known(RowCount::Head(n))) => after_offset.min(*n as f64),
                _ => after_offset,
            };
            RelationStats {
                rows,
                avg_row_bytes: child.avg_row_bytes,
                columns: child.columns.iter().map(|c| c.scale_ndv(rows)).collect(),
                known: child.known,
            }
        }
        PlanNode::LimitBy(lb) => {
            let child = estimate_node_stats(&lb.input, catalog, stats);
            let rows = (child.rows * 0.5).max(if child.rows > 0.0 { 1.0 } else { 0.0 });
            RelationStats {
                rows,
                avg_row_bytes: child.avg_row_bytes,
                columns: child.columns,
                known: child.known,
            }
        }
        PlanNode::Sort { input, .. }
        | PlanNode::Parallel { input }
        | PlanNode::Loop { input, .. } => estimate_node_stats(input, catalog, stats),
        PlanNode::Fill(f) => estimate_node_stats(&f.input, catalog, stats),
        PlanNode::Expand {
            input, array_types, ..
        } => {
            let mut child = estimate_node_stats(input, catalog, stats);
            child.rows *= 4.0;
            for ty in array_types {
                child.columns.push(ColStat::from_type(ty));
            }
            child
        }
        PlanNode::Unpivot(u) => {
            let child = estimate_node_stats(&u.input, catalog, stats);
            let mult = u.entries.len().max(1) as f64;
            let mut columns: Vec<ColStat> = u
                .pass_through_types
                .iter()
                .map(ColStat::from_type)
                .collect();
            columns.push(ColStat::from_type(&DataType::String));
            for ty in &u.value_types {
                columns.push(ColStat::from_type(ty));
            }
            let avg_row_bytes = columns
                .iter()
                .map(|c| c.avg_byte_width)
                .sum::<f64>()
                .max(8.0);
            RelationStats {
                rows: child.rows * mult,
                avg_row_bytes,
                columns,
                known: child.known,
            }
        }
        PlanNode::Window(w) => {
            let mut child = estimate_node_stats(&w.input, catalog, stats);
            for func in &w.functions {
                let col = ColStat::from_type(&func.return_type);
                child.avg_row_bytes += col.avg_byte_width;
                child.columns.push(col);
            }
            child
        }
        PlanNode::SetOp(set) => {
            let left = estimate_node_stats(&set.left, catalog, stats);
            let right = estimate_node_stats(&set.right, catalog, stats);
            let rows = match set.op {
                SetOpKind::UnionAll => left.rows + right.rows,
                SetOpKind::UnionDistinct => (left.rows + right.rows) * 0.85,
                SetOpKind::IntersectAll | SetOpKind::IntersectDistinct => {
                    left.rows.min(right.rows) * 0.5
                }
                SetOpKind::ExceptAll | SetOpKind::ExceptDistinct => {
                    (left.rows - right.rows.min(left.rows) * 0.5).max(0.0)
                }
            };
            let columns: Vec<ColStat> = set.column_types.iter().map(ColStat::from_type).collect();
            let avg_row_bytes = columns
                .iter()
                .map(|c| c.avg_byte_width)
                .sum::<f64>()
                .max(8.0);
            RelationStats {
                rows,
                avg_row_bytes,
                columns,
                known: left.known && right.known,
            }
        }
        PlanNode::LateralJoin(lj) => {
            let left = estimate_node_stats(&lj.left, catalog, stats);
            let right_rows = match &lj.right {
                crate::plan::LateralRight::Subquery(sub) => {
                    estimate_node_stats(sub, catalog, stats)
                        .rows
                        .clamp(1.0, 100.0)
                }
                crate::plan::LateralRight::TableFunction { .. } => 4.0,
            };
            let mut columns = left.columns;
            for ty in &lj.right_types {
                columns.push(ColStat::from_type(ty));
            }
            let avg_row_bytes = columns
                .iter()
                .map(|c| c.avg_byte_width)
                .sum::<f64>()
                .max(8.0);
            RelationStats {
                rows: left.rows * right_rows,
                avg_row_bytes,
                columns,
                known: false,
            }
        }
        PlanNode::TableFunctionScan(scan) => {
            let columns: Vec<ColStat> = scan
                .function
                .columns
                .iter()
                .map(|c| ColStat::from_type(&c.data_type))
                .collect();
            let avg_row_bytes = columns
                .iter()
                .map(|c| c.avg_byte_width)
                .sum::<f64>()
                .max(8.0);
            RelationStats {
                rows: DEFAULT_UNKNOWN_ROWS,
                avg_row_bytes,
                columns,
                known: false,
            }
        }
        PlanNode::SystemTableScan(scan) => {
            let columns: Vec<ColStat> = scan
                .table
                .table()
                .columns()
                .iter()
                .map(|c| ColStat::from_type(&c.data_type()))
                .collect();
            let avg_row_bytes = columns
                .iter()
                .map(|c| c.avg_byte_width)
                .sum::<f64>()
                .max(8.0);
            RelationStats {
                rows: 100.0,
                avg_row_bytes,
                columns,
                known: false,
            }
        }
        PlanNode::ExchangeScan { types, .. } | PlanNode::InsertedBatch { types, .. } => {
            let columns: Vec<ColStat> = types.iter().map(ColStat::from_type).collect();
            let avg_row_bytes = columns
                .iter()
                .map(|c| c.avg_byte_width)
                .sum::<f64>()
                .max(8.0);
            RelationStats {
                rows: DEFAULT_UNKNOWN_ROWS,
                avg_row_bytes,
                columns,
                known: false,
            }
        }
        PlanNode::CteScan { column_count, .. } | PlanNode::RecursiveScan { column_count } => {
            RelationStats {
                rows: DEFAULT_UNKNOWN_ROWS,
                avg_row_bytes: (*column_count as f64 * 16.0).max(8.0),
                columns: vec![ColStat::from_type(&DataType::Int64); *column_count],
                known: false,
            }
        }
        PlanNode::Input { columns } => {
            let cols: Vec<ColStat> = columns
                .iter()
                .map(|c| ColStat::from_type(&c.data_type))
                .collect();
            let avg_row_bytes = cols.iter().map(|c| c.avg_byte_width).sum::<f64>().max(8.0);
            RelationStats {
                rows: DEFAULT_UNKNOWN_ROWS,
                avg_row_bytes,
                columns: cols,
                known: false,
            }
        }
        _ => RelationStats {
            rows: DEFAULT_UNKNOWN_ROWS,
            avg_row_bytes: 16.0,
            columns: Vec::new(),
            known: false,
        },
    }
}

fn estimate_join_node_stats(
    join: &Join,
    catalog: &dyn Catalog,
    stats: &dyn PlanStatsProvider,
) -> RelationStats {
    let left = estimate_node_stats(&join.left, catalog, stats);
    let right = estimate_node_stats(&join.right, catalog, stats);
    match &join.strategy {
        JoinStrategy::Hash {
            left_keys,
            right_keys,
            ..
        } => estimate_join_stats(
            &left,
            &right,
            &join.join_type,
            left_keys,
            right_keys,
            join.on.as_ref(),
        ),
        JoinStrategy::Asof {
            left_eq_keys,
            right_eq_keys,
            ..
        } => estimate_join_stats(
            &left,
            &right,
            &join.join_type,
            left_eq_keys,
            right_eq_keys,
            join.on.as_ref(),
        ),
        JoinStrategy::NestedLoop => {
            estimate_join_stats(&left, &right, &join.join_type, &[], &[], join.on.as_ref())
        }
    }
}
