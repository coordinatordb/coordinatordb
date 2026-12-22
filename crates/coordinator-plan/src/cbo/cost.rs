/*!
 * Physical cost model ([`PlanCost`]) for the Cost-Based Optimizer (CBO).
 *
 * Distinguishes scan I/O, hash-join build vs. probe CPU and memory (including row width
 * and L3-cache pressure), runtime Bloom filter probe savings, and nested-loop quadratic cost.
 */

use crate::cbo::stats::RelationStats;
use crate::plan::JoinType;

/** Weight of I/O cost units relative to CPU cost units. */
const IO_WEIGHT: f64 = 4.0;

/** Weight of memory cost units relative to CPU cost units. */
const MEMORY_WEIGHT: f64 = 2.0;

/** Approximate L3 cache budget (16 MiB) beyond which hash-table build incurs extra penalty. */
const L3_BUDGET_BYTES: f64 = 16.0 * 1024.0 * 1024.0;

/**
 * Multi-dimensional estimated execution cost of a plan subtree.
 *
 * [`PlanCost::total`] collapses `(cpu, io, memory)` into a single deterministic scalar
 * suitable for DP and greedy join-order comparison.
 */
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct PlanCost {
    /** Estimated CPU work units (hashing, probing, expression evaluation, row assembly). */
    pub cpu: f64,
    /** Estimated storage I/O work units (columnar granule/page reads). */
    pub io: f64,
    /** Estimated peak hash-table / buffering memory pressure units. */
    pub memory: f64,
    /** Estimated output cardinality produced by this subtree. */
    pub rows: f64,
}

impl PlanCost {
    /** Scalar comparison score combining CPU, I/O, and memory pressure. */
    #[inline]
    pub fn total(&self) -> f64 {
        self.cpu + IO_WEIGHT * self.io + MEMORY_WEIGHT * self.memory
    }

    /** Combine child costs with an operator's incremental cost, setting the new output rows. */
    #[inline]
    pub fn combine(left: Self, right: Self, op: Self, out_rows: f64) -> Self {
        Self {
            cpu: left.cpu + right.cpu + op.cpu,
            io: left.io + right.io + op.io,
            memory: left.memory + right.memory + op.memory,
            rows: out_rows,
        }
    }
}

/** Estimate the scan cost of a base relation leaf. */
pub fn scan_cost(stats: &RelationStats, indexed: bool) -> PlanCost {
    let io_factor = if indexed { 0.85 } else { 1.0 };
    let io = (stats.rows * stats.avg_row_bytes / 65_536.0) * io_factor;
    let cpu = stats.rows * 1.0;
    PlanCost {
        cpu,
        io,
        memory: 0.0,
        rows: stats.rows,
    }
}

/** Whether runtime Bloom filters can filter probe (`left`) rows for `join_type`. */
#[inline]
fn join_type_benefits_from_rf(join_type: &JoinType) -> bool {
    matches!(
        join_type,
        JoinType::Inner | JoinType::Semi | JoinType::Right
    )
}

/**
 * Estimate the operator cost of a Hash Join where `probe` is `Join::left` and `build` is
 * `Join::right`.
 *
 * Explicitly charges higher CPU and memory on the `build` side (proportional to both
 * `build.rows` and `build.avg_row_bytes`) so smaller and narrower relations are strongly
 * preferred on the build (`right`) side.
 */
pub fn hash_join_cost(
    probe: &RelationStats,
    build: &RelationStats,
    out_rows: f64,
    join_type: &JoinType,
    runtime_filters_enabled: bool,
) -> PlanCost {
    let build_bytes = build.total_bytes();
    let probe_bytes = probe.total_bytes();

    // Building the hash table hashes every build row and copies its payload columns.
    let build_cpu = build.rows * 2.5 + build_bytes / 64.0;

    // Runtime Bloom + Min/Max filters discount probe work when the build side is smaller.
    let rf_probe_factor = if runtime_filters_enabled
        && join_type_benefits_from_rf(join_type)
        && build.rows < probe.rows
        && probe.rows > 0.0
    {
        let ratio = (out_rows / probe.rows).clamp(0.0, 1.0);
        (0.35 + 0.65 * ratio).clamp(0.35, 1.0)
    } else {
        1.0
    };

    let probe_cpu = (probe.rows * 1.0 + probe_bytes / 512.0) * rf_probe_factor;
    let output_cpu = out_rows * 0.5;

    let cache_penalty = if build_bytes > L3_BUDGET_BYTES {
        1.5
    } else {
        1.0
    };
    let memory = (build_bytes / 1024.0) * cache_penalty;

    PlanCost {
        cpu: build_cpu + probe_cpu + output_cpu,
        io: 0.0,
        memory,
        rows: out_rows,
    }
}

/** Estimate the operator cost of a Nested-Loop / Cross Join (`left` outer, `right` inner). */
pub fn nested_loop_cost(left: &RelationStats, right: &RelationStats, out_rows: f64) -> PlanCost {
    let pairs = left.rows * right.rows;
    let cpu = pairs * 1.5 + out_rows * 0.5;
    let memory = right.total_bytes() / 1024.0;
    PlanCost {
        cpu,
        io: 0.0,
        memory,
        rows: out_rows,
    }
}
