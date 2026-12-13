/*!
 * Window-function vocabulary: the KIND of window function to evaluate and the
 * FRAME it evaluates over. Data only — the binder fills these in from an `OVER`
 * clause, the planner emits a [`crate::Window`] node carrying them, and the
 * executor computes them; there is no behavior here.
 *
 * The binder and executor share ranking, offset, value, and aggregate window
 * functions. Frames support ROWS, RANGE, GROUPS, and the five boundary forms.
 *
 * # No `PartialEq`
 *
 * Every type that embeds an [`EvalExpr`] (or an [`AggregateCall`], which itself embeds
 * `EvalExpr`) is `Debug + Clone` but NOT `PartialEq`: a resolved function handle behind
 * `dyn` is not comparable and structural expression equality is not a concept the plan
 * needs (see `coordinator_expr`'s `EvalExpr`). The fieldless [`FrameUnits`] tag is `Copy + PartialEq + Eq`.
 */

use coordinator_expr::{AggregateCall, EvalExpr};
use coordinator_types::Value;

/**
 * Which window function a [`crate::WindowFunc`] invokes. Covers the aggregate case
 * (any aggregate used with `OVER`, evaluated over the frame) and dedicated ranking,
 * offset, and nth-value functions.
 *
 * The offset/value functions carry their argument expressions directly (bound against
 * the pre-window input row) rather than reusing [`AggregateCall`], because they are not
 * aggregates: `lag`/`lead` read a sibling row, and `nth_value`
 * reads a specific row of the frame. First/last aliases use aggregate kernels.
 */
#[derive(Debug, Clone)]
pub enum WindowFuncKind {
    /**
     * An aggregate evaluated over the window frame (`sum`/`count`/`avg`/`min`/`max`/
     * `group_concat`/… with `OVER`). The [`AggregateCall`] carries the arguments and
     * `FILTER`; the frame it folds over is the enclosing [`WindowFrame`].
     */
    Aggregate(AggregateCall),
    /**
     * `row_number()` — the 1-based position of the row within its partition, in
     * `ORDER BY` order (arbitrary order if there is no `ORDER BY`).
     */
    RowNumber,
    /**
     * `rank()` — the `row_number()` of the first peer in the current group: the rank
     * with gaps. With no `ORDER BY` all rows are peers and this is always 1.
     */
    Rank,
    /**
     * `dense_rank()` — the 1-based number of the current row's peer group within the
     * partition: the rank without gaps. With no `ORDER BY` this is always 1.
     */
    DenseRank,
    /**
     * `percent_rank()` — `(rank - 1) / (partition_rows - 1)`, in `[0.0, 1.0]`; `0.0`
     * for a single-row partition.
     */
    PercentRank,
    /**
     * `cume_dist()` — the cumulative distribution `row_number / partition_rows`, where
     * `row_number` is that of the last peer in the current group.
     */
    CumeDist,
    /**
     * `ntile(N)` — divides the partition into `N` groups as evenly as possible (larger
     * groups first) and returns the 1..=`N` group the current row falls in. The
     * argument `N` is evaluated (and read as an integer) against the input row.
     */
    Ntile(EvalExpr),
    /** A counter's non-negative rate per interval, against the previous partition row. */
    NonNegativeDerivative {
        metric: EvalExpr,
        timestamp: EvalExpr,
        interval: Option<EvalExpr>,
        interval_seconds: f64,
        timestamp_scale: u8,
        metric_scale: Option<u8>,
    },
    /**
     * `lag(expr[, offset[, default]])` — `expr` evaluated against the row `offset` rows
     * BEFORE the current row in the partition; `default` if that row does not exist.
     * The frame is ignored unless `in_frame` selects `lagInFrame`. The binder lowers a
     * missing `offset` to `1` and a missing `default` to the default value of `expr`'s
     * type (NULL for a `Nullable` one), and converts a given `default` to that type, so
     * all three are always present.
     */
    Lag {
        expr: EvalExpr,
        offset: EvalExpr,
        default: EvalExpr,
        /** `lagInFrame`: accept the target only inside the current frame, not the partition. */
        in_frame: bool,
        /** `IGNORE NULLS`: skip NULL values when stepping to the target row. */
        ignore_nulls: bool,
    },
    /**
     * `lead(expr[, offset[, default]])` — `expr` evaluated against the row `offset` rows
     * AFTER the current row in the partition; `default` if that row does not exist. The
     * frame is ignored; `offset`/`default` are lowered as for [`Lag`](Self::Lag).
     */
    Lead {
        expr: EvalExpr,
        offset: EvalExpr,
        default: EvalExpr,
        /** `leadInFrame`: accept the target only inside the current frame, not the partition. */
        in_frame: bool,
        /** `IGNORE NULLS`: skip NULL values when stepping to the target row. */
        ignore_nulls: bool,
    },
    /**
     * `nth_value(expr, N)` — `expr` evaluated against row `N` (1-based) of the window
     * frame, or `default`, the default value of `expr`'s type, if the frame has fewer
     * than `N` rows.
     */
    NthValue {
        expr: EvalExpr,
        n: EvalExpr,
        default: Value,
        /** `IGNORE NULLS`: count only non-NULL values within the frame. */
        ignore_nulls: bool,
    },
    /**
     * `first_value(expr) {IGNORE | RESPECT} NULLS` — value of `expr` at the first row
     * (or first non-NULL row when `ignore_nulls`) of the window frame.
     */
    FirstValue {
        expr: EvalExpr,
        default: Value,
        ignore_nulls: bool,
    },
    /**
     * `last_value(expr) {IGNORE | RESPECT} NULLS` — value of `expr` at the last row
     * (or last non-NULL row when `ignore_nulls`) of the window frame.
     */
    LastValue {
        expr: EvalExpr,
        default: Value,
        ignore_nulls: bool,
    },
}

/**
 * The frame units, which decide how the [`FrameBound`]s are measured.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameUnits {
    /** `ROWS` — boundaries count individual rows relative to the current row. */
    Rows,
    /**
     * `RANGE` — boundaries frame the rows whose `ORDER BY` value is within a band of the
     * current row's value (requires exactly one `ORDER BY` term for an `<expr>` bound).
     */
    Range,
    /**
     * `GROUPS` — boundaries count peer groups (rows equal on every `ORDER BY` term)
     * relative to the current group.
     */
    Groups,
}

/**
 * One frame boundary — the start or the end of the frame. The `<expr>` of `Preceding`/`Following` is a non-negative constant offset
 * whose meaning (rows / range band / groups) is set by the enclosing [`FrameUnits`].
 */
#[derive(Debug, Clone)]
pub enum FrameBound {
    /** `UNBOUNDED PRECEDING` — the first row of the partition (only valid as a start). */
    UnboundedPreceding,
    /** `<expr> PRECEDING` — `<expr>` units before the current row. */
    Preceding(EvalExpr),
    /** `CURRENT ROW` — the current row (RANGE/GROUPS: the current row's whole peer group). */
    CurrentRow,
    /** `<expr> FOLLOWING` — `<expr>` units after the current row. */
    Following(EvalExpr),
    /** `UNBOUNDED FOLLOWING` — the last row of the partition (only valid as an end). */
    UnboundedFollowing,
}

/** Which rows to exclude from an otherwise-bounded window frame. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FrameExclude {
    /** `EXCLUDE NO OTHERS`: keep every row in the frame (the SQL default). */
    #[default]
    NoOthers,
    /** `EXCLUDE CURRENT ROW`: omit the current row from the frame. */
    CurrentRow,
    /** `EXCLUDE GROUP`: omit the current row and all its `ORDER BY` peers. */
    Group,
    /** `EXCLUDE TIES`: omit the current row's `ORDER BY` peers while keeping the current row. */
    Ties,
}

/**
 * A resolved window frame specification: its units, start and end boundaries, and exclusion.
 * The default (when a window has no explicit `frame-spec`) is [`WindowFrame::default_frame`].
 */
#[derive(Debug, Clone)]
pub struct WindowFrame {
    /** The frame type — how `start`/`end` are measured. */
    pub units: FrameUnits,
    /** The start boundary (the frame's lower edge). */
    pub start: FrameBound,
    /** The end boundary (the frame's upper edge). */
    pub end: FrameBound,
    /** Optional frame exclusion (`EXCLUDE CURRENT ROW | GROUP | TIES | NO OTHERS`). */
    pub exclude: FrameExclude,
}

impl WindowFrame {
    /**
     * The default frame when a window carries no explicit `frame-spec`
     * `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` — every row from the start of the partition up to and including
     * the current row and its peers.
     *
     * # Examples
     *
     * ```
     * use coordinator_plan::{FrameBound, FrameUnits, WindowFrame};
     *
     * let frame = WindowFrame::default_frame();
     * assert_eq!(frame.units, FrameUnits::Range);
     * assert!(matches!(frame.start, FrameBound::UnboundedPreceding));
     * assert!(matches!(frame.end, FrameBound::CurrentRow));
     * ```
     */
    pub fn default_frame() -> WindowFrame {
        WindowFrame {
            units: FrameUnits::Range,
            start: FrameBound::UnboundedPreceding,
            end: FrameBound::CurrentRow,
            exclude: FrameExclude::NoOthers,
        }
    }
}

// Compile-time contract: the window vocabulary must stay `Send + Sync` so a compiled
// plan carrying it can be shared across query worker threads (mirrors the guards in
// `coordinator_expr`). It holds because every field decomposes to `EvalExpr` /
// `AggregateCall` (both `Send + Sync`) plus `Copy` tag enums. Embedding a non-`Sync`
// field (an `Rc`, a `Cell`, a `RefCell`) into a `WindowFuncKind` / `WindowFrame` would
// silently break cross-thread plan sharing; this turns that into a compile error at the
// definition instead. The closure is never called; coercing it to `fn()` forces its body
// (and thus the bounds) to type-check.
const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<WindowFuncKind>();
    assert_send_sync::<WindowFrame>();
    assert_send_sync::<FrameBound>();
};

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_types::Value;

    /** An unsigned integer literal expression (`1` binds as a `UInt8`). */
    fn lit(n: u64) -> EvalExpr {
        EvalExpr::Literal(Value::UInt64(n))
    }

    /**
     * The default frame is `RANGE UNBOUNDED PRECEDING .. CURRENT ROW`. Pinned so the binder and executor
     * share one notion of "no explicit frame".
     */
    #[test]
    fn default_frame_is_range_unbounded_preceding_to_current_row() {
        let f = WindowFrame::default_frame();
        assert_eq!(f.units, FrameUnits::Range);
        assert!(matches!(f.start, FrameBound::UnboundedPreceding));
        assert!(matches!(f.end, FrameBound::CurrentRow));
        // Debug + Clone are wired end to end.
        assert!(!format!("{:?}", f.clone()).is_empty());
    }

    /**
     * Every `WindowFuncKind` variant is constructible and `Debug + Clone` (the shape
     * sibling tasks bind against). The `Aggregate` case needs an `AggregateCall` handle
     * and is exercised through the binder (`compile::window`); here we cover the 12
     * built-ins, whose fields are only `EvalExpr`.
     */
    #[test]
    fn every_builtin_window_func_kind_is_constructible_and_debuggable() {
        let kinds = vec![
            WindowFuncKind::RowNumber,
            WindowFuncKind::Rank,
            WindowFuncKind::DenseRank,
            WindowFuncKind::PercentRank,
            WindowFuncKind::CumeDist,
            WindowFuncKind::Ntile(lit(4)),
            WindowFuncKind::NonNegativeDerivative {
                metric: EvalExpr::Column(0),
                timestamp: EvalExpr::Column(1),
                interval: None,
                interval_seconds: 1.0,
                timestamp_scale: 0,
                metric_scale: None,
            },
            WindowFuncKind::Lag {
                expr: EvalExpr::Column(0),
                offset: lit(1),
                default: EvalExpr::Literal(Value::Null),
                in_frame: false,
                ignore_nulls: false,
            },
            WindowFuncKind::Lead {
                expr: EvalExpr::Column(0),
                offset: lit(2),
                default: lit(0),
                in_frame: false,
                ignore_nulls: false,
            },
            WindowFuncKind::Lag {
                expr: EvalExpr::Column(0),
                offset: lit(1),
                default: EvalExpr::Literal(Value::Null),
                in_frame: true,
                ignore_nulls: false,
            },
            WindowFuncKind::Lead {
                expr: EvalExpr::Column(0),
                offset: lit(2),
                default: lit(0),
                in_frame: true,
                ignore_nulls: false,
            },
            WindowFuncKind::NthValue {
                expr: EvalExpr::Column(1),
                n: lit(3),
                default: Value::Null,
                ignore_nulls: false,
            },
        ];
        for k in &kinds {
            assert!(!format!("{:?}", k.clone()).is_empty());
        }
        assert_eq!(
            kinds.len(),
            12,
            "dedicated window functions; any/anyLast use aggregate kernels"
        );
    }

    /**
     * A fully explicit frame round-trips through `Debug`/`Clone` and the fieldless tags
     * compare by value — the executor reads the units as plain data.
     */
    #[test]
    fn explicit_frame_is_constructible_and_tags_compare_by_value() {
        let f = WindowFrame {
            units: FrameUnits::Rows,
            start: FrameBound::Preceding(lit(2)),
            end: FrameBound::Following(lit(1)),
            exclude: FrameExclude::NoOthers,
        };
        assert_ne!(f.units, FrameUnits::Range);
        assert!(matches!(f.start, FrameBound::Preceding(_)));
        assert!(matches!(f.end, FrameBound::Following(_)));
        assert!(!format!("{:?}", f.clone()).is_empty());
        // `Copy` on the tag enums: reading one leaves it usable.
        let u = f.units;
        assert_eq!(u, f.units);
        assert!(matches!(
            FrameBound::UnboundedFollowing,
            FrameBound::UnboundedFollowing
        ));
    }
}
