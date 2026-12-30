/*!
 * `Fill` — `ORDER BY ... WITH FILL [FROM ...] [TO ...] [STEP ...] [STALENESS ...] [INTERPOLATE (...)]`:
 * densify an already-sorted stream by inserting synthetic rows for missing ordered steps,
 * honoring leading partition-prefix keys, nested multi-column `WITH FILL` keys, staleness
 * horizons, and `INTERPOLATE` / `LOCF` (Last Observation Carried Forward).
 *
 * Execution is fully streaming (ADR 0003): `BlockFillCursor` pulls input blocks on demand,
 * generates synthetic rows incrementally one at a time so `LIMIT` stops early in O(limit)
 * time, checks `rt.check_deadline()?` inside generation loops, and tracks emitted block
 * memory via [`Reservation`].
 */

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer};
use coordinator_expr::{SortKey, eval};
use coordinator_plan::{Fill, FillInterpolate, FillKey, FillSpec};
use coordinator_types::{
    ArithKernel, ArithmeticOp, CastMode, Caster, Collation, DataType, Error, ErrorCode, NullOrder,
    Result, Row, Value, compare_values,
};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::executor::{BlockCursor, RowCursor};
use crate::memory::Reservation;
use crate::runtime::Runtime;

/** Maximum rows packed into one emitted `Block` by [`BlockFillCursor`]. */
const FILL_BLOCK_ROWS: usize = 4096;

/** Build a native block cursor for [`Fill`]. */
pub(crate) fn block_fill<'e>(
    node: &'e Fill,
    env: Env<'e>,
    input: Box<dyn BlockCursor + 'e>,
) -> Box<dyn BlockCursor + 'e> {
    let schema = input
        .schema()
        .unwrap_or_else(|| Arc::new(BlockSchema::new(node.input_types.clone())));
    Box::new(BlockFillCursor {
        node,
        env,
        schema,
        input,
        cur_block: None,
        cur_row: 0,
        machine: None,
        done: false,
    })
}

/** Build a row-cursor fallback for [`Fill`] (e.g. inside correlated subqueries). */
pub(crate) fn fill<'e>(
    node: &'e Fill,
    env: Env<'e>,
    outer: &'e [Value],
    input: Box<dyn RowCursor + 'e>,
) -> Box<dyn RowCursor + 'e> {
    Box::new(FillRowCursor {
        node,
        env,
        outer,
        input,
        machine: None,
        done: false,
    })
}

// ============================================================================
// Runtime key & step helpers
// ============================================================================

struct RuntimeFillSpec {
    from: Option<Value>,
    to: Option<Value>,
    step: Value,
    step_kernel: ArithKernel,
    step_cast: Option<Caster>,
    staleness: Option<(Value, ArithKernel, Option<Caster>)>,
}

struct RuntimeKey {
    column: usize,
    base_ty: DataType,
    collation: Collation,
    desc: bool,
    fill: Option<RuntimeFillSpec>,
}

impl RuntimeKey {
    /** Compare two non-NULL key values under this key's type and collation. */
    fn cmp_vals(&self, a: &Value, b: &Value) -> Ordering {
        compare_values(&self.base_ty, a, b, NullOrder::Greatest, self.collation)
    }

    /** Whether two key values (possibly NULL) are equal (NULL == NULL). */
    fn eq_vals(&self, a: &Value, b: &Value) -> bool {
        if a.is_null() && b.is_null() {
            return true;
        }
        if a.is_null() || b.is_null() {
            return false;
        }
        self.cmp_vals(a, b) == Ordering::Equal
    }

    /** Whether `a` strictly precedes `b` in this key's sort direction. */
    fn before(&self, a: &Value, b: &Value) -> bool {
        let ord = self.cmp_vals(a, b);
        if self.desc {
            ord == Ordering::Greater
        } else {
            ord == Ordering::Less
        }
    }

    /** Whether `a` precedes or equals `b` in this key's sort direction. */
    fn at_or_before(&self, a: &Value, b: &Value) -> bool {
        let ord = self.cmp_vals(a, b);
        if self.desc {
            ord != Ordering::Less
        } else {
            ord != Ordering::Greater
        }
    }

    /** Advance `val` by one `step`, returning `None` if clamping/overflow stalls monotonicity. */
    fn advance(&self, val: &Value) -> Result<Option<Value>> {
        let Some(spec) = &self.fill else {
            return Ok(None);
        };
        let raw = match spec.step_kernel.apply(val, &spec.step) {
            Ok(v) => v,
            Err(_) => return Ok(None),
        };
        let next = match &spec.step_cast {
            Some(caster) => match caster.cast(raw) {
                Ok(v) => v,
                Err(_) => return Ok(None),
            },
            None => raw,
        };
        if !self.before(val, &next) {
            return Ok(None);
        }
        Ok(Some(next))
    }

    /** Compute the staleness horizon `last_real + staleness_delta`, or `None` if unbounded/overflowed. */
    fn staleness_limit(&self, last_real: &Value) -> Option<Value> {
        let spec = self.fill.as_ref()?;
        let (delta, kernel, caster) = spec.staleness.as_ref()?;
        let raw = kernel.apply(last_real, delta).ok()?;
        let limit = match caster {
            Some(c) => c.cast(raw).ok()?,
            None => raw,
        };
        if !self.before(last_real, &limit) {
            return None;
        }
        Some(limit)
    }
}

/** Whether a key value cannot be stepped from or stepped towards (`NULL`, `NaN`, or `±Inf`). */
fn is_non_fillable(val: &Value) -> bool {
    val.is_null() || matches!(val, Value::Float64(f) if !f.is_finite())
}

/** Sign classification of a numeric or interval delta value. */
fn delta_sign(val: &Value) -> Result<Ordering> {
    match val {
        Value::Null => Err(Error::new(
            ErrorCode::InvalidArgument,
            "WITH FILL STEP/STALENESS must not be NULL",
        )),
        Value::UInt64(n) => Ok(n.cmp(&0)),
        Value::Int64(n) => Ok(n.cmp(&0)),
        Value::Float64(f) => {
            if !f.is_finite() {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "WITH FILL STEP/STALENESS must be finite",
                ));
            }
            if *f > 0.0 {
                Ok(Ordering::Greater)
            } else if *f < 0.0 {
                Ok(Ordering::Less)
            } else {
                Ok(Ordering::Equal)
            }
        }
        Value::UInt128(_) => Ok(val.as_u128().unwrap_or(0).cmp(&0)),
        Value::Int128(_) => Ok(val.as_i128().unwrap_or(0).cmp(&0)),
        Value::UInt256(n) => Ok(if n.is_zero() {
            Ordering::Equal
        } else {
            Ordering::Greater
        }),
        Value::Int256(n) => {
            if n.is_zero() {
                Ok(Ordering::Equal)
            } else if n.is_negative() {
                Ok(Ordering::Less)
            } else {
                Ok(Ordering::Greater)
            }
        }
        _ => Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "WITH FILL STEP/STALENESS must be numeric or an interval",
        )),
    }
}

/** Negate a positive numeric/interval delta for `DESC` `STALENESS` when given as a positive duration. */
fn negate_delta(val: &Value, ty: &DataType) -> Result<(Value, DataType)> {
    match val {
        Value::Int64(n) => {
            let neg = n.checked_neg().ok_or_else(|| {
                Error::new(
                    ErrorCode::ArgumentOutOfBound,
                    "WITH FILL STALENESS overflow",
                )
            })?;
            Ok((Value::Int64(neg), ty.clone()))
        }
        Value::UInt64(n) => {
            let signed = i64::try_from(*n).map_err(|_| {
                Error::new(
                    ErrorCode::ArgumentOutOfBound,
                    "WITH FILL STALENESS overflow",
                )
            })?;
            let neg = signed.checked_neg().ok_or_else(|| {
                Error::new(
                    ErrorCode::ArgumentOutOfBound,
                    "WITH FILL STALENESS overflow",
                )
            })?;
            Ok((Value::Int64(neg), DataType::Int64))
        }
        Value::Float64(f) => Ok((Value::Float64(-*f), DataType::Float64)),
        Value::Int128(_) => {
            let n = val.as_i128().unwrap_or(0);
            let neg = n.checked_neg().ok_or_else(|| {
                Error::new(
                    ErrorCode::ArgumentOutOfBound,
                    "WITH FILL STALENESS overflow",
                )
            })?;
            Ok((Value::from_i128(neg), ty.clone()))
        }
        Value::UInt128(_) => {
            let n = i128::try_from(val.as_u128().unwrap_or(0)).map_err(|_| {
                Error::new(
                    ErrorCode::ArgumentOutOfBound,
                    "WITH FILL STALENESS overflow",
                )
            })?;
            let neg = n.checked_neg().ok_or_else(|| {
                Error::new(
                    ErrorCode::ArgumentOutOfBound,
                    "WITH FILL STALENESS overflow",
                )
            })?;
            Ok((Value::from_i128(neg), DataType::Int128))
        }
        Value::Int256(n) => {
            if **n == coordinator_types::I256::MIN {
                return Err(Error::new(
                    ErrorCode::ArgumentOutOfBound,
                    "WITH FILL STALENESS overflow",
                ));
            }
            Ok((Value::Int256(Box::new(n.wrapping_neg())), ty.clone()))
        }
        Value::UInt256(n) => {
            let neg = coordinator_types::I256::from_sign_magnitude(true, **n).ok_or_else(|| {
                Error::new(
                    ErrorCode::ArgumentOutOfBound,
                    "WITH FILL STALENESS overflow",
                )
            })?;
            Ok((Value::Int256(Box::new(neg)), DataType::Int256))
        }
        _ => Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "cannot negate WITH FILL STALENESS value",
        )),
    }
}

fn build_step_kernel(
    base_ty: &DataType,
    delta_ty: &DataType,
) -> Result<(ArithKernel, Option<Caster>)> {
    let (kernel, out_ty) = ArithKernel::new(ArithmeticOp::Plus, base_ty, delta_ty)?;
    let cast = if &out_ty != base_ty {
        Some(Caster::new(&out_ty, base_ty, CastMode::Cast)?)
    } else {
        None
    };
    Ok((kernel, cast))
}

fn eval_fill_spec(
    spec: &FillSpec,
    base_ty: &DataType,
    desc: bool,
    outer: &[Value],
    env: Env<'_>,
    rt: &mut Runtime,
) -> Result<RuntimeFillSpec> {
    let mut ctx = EvalCtx { rt, env, outer };
    let from = match &spec.from {
        Some(expr) => {
            let v = eval(expr, outer, &mut ctx)?;
            if v.is_null() {
                None
            } else if matches!(v, Value::Float64(f) if !f.is_finite()) {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "WITH FILL FROM must be finite",
                ));
            } else {
                Some(v)
            }
        }
        None => None,
    };
    let to = match &spec.to {
        Some(expr) => {
            let v = eval(expr, outer, &mut ctx)?;
            if v.is_null() {
                None
            } else if matches!(v, Value::Float64(f) if !f.is_finite()) {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "WITH FILL TO must be finite",
                ));
            } else {
                Some(v)
            }
        }
        None => None,
    };
    let step = eval(&spec.step, outer, &mut ctx)?;
    let sign = delta_sign(&step)?;
    match (desc, sign) {
        (_, Ordering::Equal) => {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "WITH FILL STEP must be non-zero",
            ));
        }
        (false, Ordering::Less) => {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "WITH FILL STEP must be positive for ASC ordering",
            ));
        }
        (true, Ordering::Greater) => {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "WITH FILL STEP must be negative for DESC ordering",
            ));
        }
        _ => {}
    }
    let (step_kernel, step_cast) = build_step_kernel(base_ty, &spec.step_type)?;

    let staleness = match (&spec.staleness, &spec.staleness_type) {
        (Some(expr), Some(st_ty)) => {
            let raw_val = eval(expr, outer, &mut ctx)?;
            let st_sign = delta_sign(&raw_val)?;
            let (delta_val, delta_ty) = match (desc, st_sign) {
                (_, Ordering::Equal) => {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        "WITH FILL STALENESS must be non-zero",
                    ));
                }
                (false, Ordering::Less) => {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        "WITH FILL STALENESS must be positive for ASC ordering",
                    ));
                }
                (false, Ordering::Greater) => (raw_val, st_ty.clone()),
                (true, Ordering::Less) => (raw_val, st_ty.clone()),
                (true, Ordering::Greater) => negate_delta(&raw_val, st_ty)?,
            };
            let (st_kernel, st_cast) = build_step_kernel(base_ty, &delta_ty)?;
            Some((delta_val, st_kernel, st_cast))
        }
        _ => None,
    };

    Ok(RuntimeFillSpec {
        from,
        to,
        step,
        step_kernel,
        step_cast,
        staleness,
    })
}

fn build_runtime_keys(
    keys: &[FillKey],
    outer: &[Value],
    env: Env<'_>,
    rt: &mut Runtime,
) -> Result<Vec<RuntimeKey>> {
    let mut out = Vec::with_capacity(keys.len());
    for key in keys {
        let base_ty = key
            .ty
            .storage_type()
            .remove_low_cardinality_recursive()
            .remove_nullable()
            .clone();
        let fill = key
            .fill
            .as_ref()
            .map(|spec| eval_fill_spec(spec, &base_ty, key.desc, outer, env, rt))
            .transpose()?;
        out.push(RuntimeKey {
            column: key.column,
            base_ty,
            collation: key.collation,
            desc: key.desc,
            fill,
        });
    }
    Ok(out)
}

// ============================================================================
// Incremental hierarchical fill state machine
// ============================================================================

/**
 * One active synthetic-generation task on the work stack.
 *
 * Generating synthetic rows via an explicit work stack rather than an eager `Vec<Row>`
 * guarantees O(depth) memory and allows `LIMIT` to stop pulling after a handful of rows
 * even over million-step `FROM ... TO ...` ranges.
 */
struct GapJob {
    /** Index into `FillMachine::keys` of the key currently stepping. */
    key_idx: usize,
    /** Prefix values for `keys[0..key_idx]`. */
    prefix: Vec<Value>,
    /** Next candidate value to emit at `key_idx`. */
    current: Value,
    /** Exclusive upper bound (either next real key or `spec.to`), if any. */
    stop_before: Option<Value>,
    /** Optional inclusive staleness cutoff from the last real observation at `key_idx`. */
    staleness_cutoff: Option<Value>,
    /** Whether this gap belongs to an existing partition (`true`) or an empty-input range (`false`). */
    inherit_partition_interp: bool,
}

/** Explicit state machine driving incremental gap-filling and interpolation. */
struct FillMachine<'e> {
    node: &'e Fill,
    keys: Vec<RuntimeKey>,
    /** Index of the first `ORDER BY` key carrying `WITH FILL`. */
    first_fill_idx: usize,
    /** Precomputed default row (all columns initialized to `DataType::default_value`). */
    default_row: Row,
    /** Key values of the most recent real row (length `keys.len()`), if any. */
    last_real_keys: Option<Vec<Value>>,
    /** Most recent real non-NULL key value per key index in the current prefix group. */
    last_real_at_level: Vec<Option<Value>>,
    /** Immediately preceding emitted row in the current partition (for `PrevRow` / `Expr`). */
    prev_emitted: Option<Row>,
    /** Per-column last non-NULL value seen in a real row of the current partition (for `Locf`). */
    last_non_null: Vec<Option<Value>>,
    /** Pending real row waiting to be emitted once the gap jobs ahead of it finish. */
    pending_real: Option<Row>,
    /** Whether `pending_real` starts a new partition (resets interpolation state after closing old tail). */
    pending_starts_new_partition: bool,
    /** FIFO queue of gap jobs to drain before emitting `pending_real` (or EOF). */
    gap_queue: VecDeque<GapJob>,
    /** Active nested inner expansion stack for the current synthetic row of an outer fill key. */
    nested_stack: Vec<GapJob>,
    /** Input exhausted flag. */
    input_eof: bool,
    /** EOF tail jobs already scheduled. */
    eof_scheduled: bool,
}

impl<'e> FillMachine<'e> {
    fn new(node: &'e Fill, outer: &[Value], env: Env<'_>, rt: &mut Runtime) -> Result<Self> {
        let keys = build_runtime_keys(&node.keys, outer, env, rt)?;
        let first_fill_idx = keys
            .iter()
            .position(|k| k.fill.is_some())
            .ok_or_else(|| Error::internal("PlanNode::Fill requires at least one WITH FILL key"))?;
        let default_row: Row = node
            .input_types
            .iter()
            .map(DataType::default_value)
            .collect();
        let width = node.input_types.len();
        let key_count = keys.len();
        Ok(Self {
            node,
            keys,
            first_fill_idx,
            default_row,
            last_real_keys: None,
            last_real_at_level: vec![None; key_count],
            prev_emitted: None,
            last_non_null: vec![None; width],
            pending_real: None,
            pending_starts_new_partition: false,
            gap_queue: VecDeque::new(),
            nested_stack: Vec::new(),
            input_eof: false,
            eof_scheduled: false,
        })
    }

    /** Reset partition-scoped interpolation / LOCF / last-real-key state. */
    fn reset_partition_state(&mut self) {
        self.prev_emitted = None;
        self.last_non_null.fill(None);
        for slot in &mut self.last_real_at_level[self.first_fill_idx..] {
            *slot = None;
        }
    }

    /** Build one synthetic row from `(prefix_keys ++ [key_idx = val] ++ trailing defaults)`. */
    fn materialize_synthetic_row(
        &mut self,
        key_values: &[(usize, Value)],
        env: Env<'_>,
        outer: &[Value],
        rt: &mut Runtime,
    ) -> Result<Row> {
        let mut row = self.default_row.clone();
        for (k_idx, val) in key_values {
            let col = self.keys[*k_idx].column;
            row[col] = val.clone();
        }
        for (reg, rule) in &self.node.interpolations {
            match rule {
                FillInterpolate::PrevRow => {
                    if let Some(prev) = &self.prev_emitted {
                        row[*reg] = prev[*reg].clone();
                    }
                }
                FillInterpolate::Locf => {
                    if let Some(val) = &self.last_non_null[*reg] {
                        row[*reg] = val.clone();
                    }
                }
                FillInterpolate::Expr(expr) => {
                    let val = {
                        let source_row = self.prev_emitted.as_deref().unwrap_or(&row);
                        let mut ctx = EvalCtx { rt, env, outer };
                        eval(expr, source_row, &mut ctx)?
                    };
                    row[*reg] = val;
                }
            }
        }
        self.prev_emitted = Some(row.clone());
        Ok(row)
    }

    /**
     * Compute the stricter of two exclusive stop bounds `a` and `b` in `key`'s direction
     * (i.e., whichever comes earlier).
     */
    fn earlier_bound(key: &RuntimeKey, a: Option<Value>, b: Option<Value>) -> Option<Value> {
        match (a, b) {
            (Some(x), Some(y)) => {
                if key.before(&x, &y) {
                    Some(x)
                } else {
                    Some(y)
                }
            }
            (Some(x), None) | (None, Some(x)) => Some(x),
            (None, None) => None,
        }
    }

    /** Enqueue a gap job at `key_idx` starting at `start` up to `stop_before` (and `spec.to`). */
    fn push_gap_job(
        &mut self,
        key_idx: usize,
        prefix: Vec<Value>,
        mut start: Value,
        target: Option<Value>,
        staleness_base: Option<&Value>,
        inherit_partition_interp: bool,
    ) {
        let key = &self.keys[key_idx];
        let Some(spec) = &key.fill else {
            return;
        };
        if let Some(ref from_val) = spec.from
            && key.before(&start, from_val)
        {
            start = from_val.clone();
        }
        let stop_before = Self::earlier_bound(key, target, spec.to.clone());
        let Some(ref stop) = stop_before else {
            return;
        };
        if !key.before(&start, stop) {
            return;
        }
        let staleness_cutoff = staleness_base.and_then(|lr| key.staleness_limit(lr));
        if let Some(ref cut) = staleness_cutoff
            && !key.at_or_before(&start, cut)
        {
            return;
        }
        self.gap_queue.push_back(GapJob {
            key_idx,
            prefix,
            current: start,
            stop_before,
            staleness_cutoff,
            inherit_partition_interp,
        });
    }

    /** Schedule tail fill jobs closing an active group from deepest key up to `from_level`. */
    fn schedule_closing_tails(&mut self, prev_keys: &[Value], from_level: usize) -> Result<()> {
        for level in (from_level..self.keys.len()).rev() {
            if self.keys[level].fill.is_none() {
                continue;
            }
            let prev_val = &prev_keys[level];
            if is_non_fillable(prev_val) {
                continue;
            }
            if let Some(next_val) = self.keys[level].advance(prev_val)? {
                let staleness_base = self.last_real_at_level[level].clone();
                self.push_gap_job(
                    level,
                    prev_keys[..level].to_vec(),
                    next_val,
                    None,
                    staleness_base.as_ref(),
                    true,
                );
            }
        }
        Ok(())
    }

    /** Schedule leading fill jobs from `FROM` up to `new_keys[level]` for `from_level..keys.len()`. */
    fn schedule_leading_fills(
        &mut self,
        new_keys: &[Value],
        from_level: usize,
        inherit_interp: bool,
    ) {
        let mut reset_pending = !inherit_interp;
        for level in from_level..self.keys.len() {
            let Some(spec) = &self.keys[level].fill else {
                continue;
            };
            let Some(from_val) = spec.from.clone() else {
                continue;
            };
            let target = &new_keys[level];
            if is_non_fillable(target) {
                continue;
            }
            let before = self.gap_queue.len();
            self.push_gap_job(
                level,
                new_keys[..level].to_vec(),
                from_val,
                Some(target.clone()),
                None,
                !reset_pending,
            );
            if self.gap_queue.len() > before {
                reset_pending = false;
            }
        }
    }

    /** Accept the next real input row and enqueue any synthetic gaps that precede it. */
    fn on_real_row(&mut self, row: Row) -> Result<()> {
        let new_keys: Vec<Value> = self.keys.iter().map(|k| row[k.column].clone()).collect();

        if let Some(prev_keys) = self.last_real_keys.clone() {
            // Find the earliest key index where `prev_keys` and `new_keys` differ.
            let diff_idx =
                (0..self.keys.len()).find(|&i| !self.keys[i].eq_vals(&prev_keys[i], &new_keys[i]));

            match diff_idx {
                None => {
                    // Exact duplicate of all ORDER BY keys: emit directly with no gap.
                    self.pending_starts_new_partition = false;
                }
                Some(d) if d < self.first_fill_idx => {
                    // Partition prefix changed: finish old partition's tails, then reset state
                    // before leading fills for the new partition.
                    self.schedule_closing_tails(&prev_keys, self.first_fill_idx)?;
                    self.pending_starts_new_partition = true;
                    // Leading fills for the new partition run AFTER `reset_partition_state`
                    // (scheduled with `inherit_partition_interp = false`).
                    self.schedule_leading_fills(&new_keys, self.first_fill_idx, false);
                }
                Some(d) => {
                    // Same partition prefix; keys diverged at `d >= first_fill_idx`.
                    // 1. Close inner tails strictly below `d`.
                    if d + 1 < self.keys.len() {
                        self.schedule_closing_tails(&prev_keys, d + 1)?;
                        for level in (d + 1)..self.keys.len() {
                            self.last_real_at_level[level] = None;
                        }
                    }
                    // 2. Fill gap at `d` between `prev_keys[d]` and `new_keys[d]`
                    //    (treating NULL and non-finite floats identically: close tail to `TO`
                    //    before them and start leading fill from `FROM` after them).
                    if let Some(spec) = &self.keys[d].fill {
                        match (
                            is_non_fillable(&prev_keys[d]),
                            is_non_fillable(&new_keys[d]),
                        ) {
                            (false, false) => {
                                if let Some(next_val) = self.keys[d].advance(&prev_keys[d])? {
                                    let staleness_base = self.last_real_at_level[d].clone();
                                    self.push_gap_job(
                                        d,
                                        prev_keys[..d].to_vec(),
                                        next_val,
                                        Some(new_keys[d].clone()),
                                        staleness_base.as_ref(),
                                        true,
                                    );
                                }
                            }
                            (false, true) => {
                                if let Some(next_val) = self.keys[d].advance(&prev_keys[d])? {
                                    let staleness_base = self.last_real_at_level[d].clone();
                                    self.push_gap_job(
                                        d,
                                        prev_keys[..d].to_vec(),
                                        next_val,
                                        None,
                                        staleness_base.as_ref(),
                                        true,
                                    );
                                }
                            }
                            (true, false) => {
                                if let Some(from_val) = spec.from.clone() {
                                    self.push_gap_job(
                                        d,
                                        new_keys[..d].to_vec(),
                                        from_val,
                                        Some(new_keys[d].clone()),
                                        None,
                                        true,
                                    );
                                }
                            }
                            (true, true) => {}
                        }
                    }
                    // 3. Leading fills for inner keys `d + 1 ..` up to `new_keys[inner]`.
                    if d + 1 < self.keys.len() {
                        self.schedule_leading_fills(&new_keys, d + 1, true);
                    }
                    self.pending_starts_new_partition = false;
                }
            }
        } else {
            // Very first real row overall: schedule leading fills from `FROM`.
            self.schedule_leading_fills(&new_keys, self.first_fill_idx, false);
            self.pending_starts_new_partition = false;
        }

        self.pending_real = Some(row);
        Ok(())
    }

    /** Schedule trailing fills on input EOF (or empty-table `[FROM, TO)` range). */
    fn on_eof(&mut self) -> Result<()> {
        if self.eof_scheduled {
            return Ok(());
        }
        self.eof_scheduled = true;
        if let Some(prev_keys) = self.last_real_keys.clone() {
            self.schedule_closing_tails(&prev_keys, self.first_fill_idx)?;
        } else if self.first_fill_idx == 0 {
            // Empty input with no partition prefix: generate `[FROM, TO)` if both bounds exist.
            if let Some(spec) = &self.keys[0].fill
                && let (Some(from_val), Some(to_val)) = (spec.from.clone(), spec.to.clone())
            {
                self.push_gap_job(0, Vec::new(), from_val, Some(to_val), None, false);
            }
        }
        Ok(())
    }

    /**
     * Pull the next synthetic row from `nested_stack` / `gap_queue`, returning `None`
     * when no synthetic rows are currently queued.
     */
    fn next_synthetic_row(
        &mut self,
        env: Env<'_>,
        outer: &[Value],
        rt: &mut Runtime,
    ) -> Result<Option<Row>> {
        loop {
            rt.check_deadline()?;
            if let Some(mut job) = self.nested_stack.pop() {
                if !job.inherit_partition_interp {
                    self.reset_partition_state();
                }
                let val = job.current.clone();
                let key_idx = job.key_idx;

                // Advance `job` and push it back if more steps remain at `key_idx`.
                if let Some(next_val) = self.keys[key_idx].advance(&val)? {
                    let within_stop = job
                        .stop_before
                        .as_ref()
                        .is_none_or(|stop| self.keys[key_idx].before(&next_val, stop));
                    let within_stale = job
                        .staleness_cutoff
                        .as_ref()
                        .is_none_or(|cut| self.keys[key_idx].at_or_before(&next_val, cut));
                    if within_stop && within_stale {
                        let next_job = GapJob {
                            key_idx,
                            prefix: job.prefix.clone(),
                            current: next_val,
                            stop_before: job.stop_before.take(),
                            staleness_cutoff: job.staleness_cutoff.take(),
                            inherit_partition_interp: true,
                        };
                        self.nested_stack.push(next_job);
                    }
                }

                // Check if a deeper nested `WITH FILL` key has both `FROM` and `TO` to expand.
                if let Some(inner_idx) = ((key_idx + 1)..self.keys.len()).find(|&i| {
                    self.keys[i]
                        .fill
                        .as_ref()
                        .is_some_and(|s| s.from.is_some() && s.to.is_some())
                }) {
                    let inner_spec = self.keys[inner_idx].fill.as_ref().unwrap();
                    let from_val = inner_spec.from.clone().unwrap();
                    let to_val = inner_spec.to.clone().unwrap();
                    if self.keys[inner_idx].before(&from_val, &to_val) {
                        let mut inner_prefix = job.prefix.clone();
                        inner_prefix.push(val);
                        for gap_i in (key_idx + 1)..inner_idx {
                            let col = self.keys[gap_i].column;
                            inner_prefix.push(self.default_row[col].clone());
                        }
                        self.nested_stack.push(GapJob {
                            key_idx: inner_idx,
                            prefix: inner_prefix,
                            current: from_val,
                            stop_before: Some(to_val),
                            staleness_cutoff: None,
                            inherit_partition_interp: true,
                        });
                        continue;
                    }
                }

                // Materialize the synthetic row at `(job.prefix ++ [val])`.
                let mut pairs: Vec<(usize, Value)> = Vec::with_capacity(job.prefix.len() + 1);
                for (i, pv) in job.prefix.into_iter().enumerate() {
                    pairs.push((i, pv));
                }
                pairs.push((key_idx, val));
                let row = self.materialize_synthetic_row(&pairs, env, outer, rt)?;
                return Ok(Some(row));
            }

            let Some(next_job) = self.gap_queue.pop_front() else {
                return Ok(None);
            };
            self.nested_stack.push(next_job);
        }
    }

    /** Commit and emit `self.pending_real` once all preceding gap jobs have drained. */
    fn emit_pending_real(&mut self) -> Option<Row> {
        let row = self.pending_real.take()?;
        if self.pending_starts_new_partition {
            self.reset_partition_state();
            self.pending_starts_new_partition = false;
        }
        let new_keys: Vec<Value> = self.keys.iter().map(|k| row[k.column].clone()).collect();
        for (i, kv) in new_keys.iter().enumerate() {
            if !is_non_fillable(kv) {
                self.last_real_at_level[i] = Some(kv.clone());
            }
        }
        self.last_real_keys = Some(new_keys);
        for (reg, val) in row.iter().enumerate() {
            if !val.is_null() {
                self.last_non_null[reg] = Some(val.clone());
            }
        }
        self.prev_emitted = Some(row.clone());
        Some(row)
    }

    /**
     * Pull the next output row (either synthetic or real), calling `pull_input` only
     * when all queued synthetic rows and any pending real row have been emitted.
     */
    fn next_row(
        &mut self,
        env: Env<'_>,
        outer: &[Value],
        rt: &mut Runtime,
        mut pull_input: impl FnMut(&mut Runtime) -> Result<Option<Row>>,
    ) -> Result<Option<Row>> {
        loop {
            if let Some(synth) = self.next_synthetic_row(env, outer, rt)? {
                return Ok(Some(synth));
            }
            if let Some(real) = self.emit_pending_real() {
                return Ok(Some(real));
            }
            if self.input_eof {
                return Ok(None);
            }
            match pull_input(rt)? {
                Some(row) => self.on_real_row(row)?,
                None => {
                    self.input_eof = true;
                    self.on_eof()?;
                }
            }
        }
    }
}

// ============================================================================
// Native BlockCursor (ADR 0003) & RowCursor fallback
// ============================================================================

/** Native block-oriented cursor for `ORDER BY ... WITH FILL [INTERPOLATE ...]`. */
struct BlockFillCursor<'e> {
    node: &'e Fill,
    env: Env<'e>,
    schema: Arc<BlockSchema>,
    input: Box<dyn BlockCursor + 'e>,
    cur_block: Option<Block>,
    cur_row: usize,
    machine: Option<FillMachine<'e>>,
    done: bool,
}

impl BlockCursor for BlockFillCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.schema))
    }

    fn sorted_by(&self, keys: &[SortKey]) -> bool {
        self.input.sorted_by(keys)
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        if self.done {
            return Ok(None);
        }
        rt.check_deadline()?;
        if self.machine.is_none() {
            self.machine = Some(FillMachine::new(self.node, &[], self.env, rt)?);
        }
        let col_count = self.schema.types().len();
        let mut builders: Vec<ColumnBuffer> =
            self.schema.types().iter().map(ColumnBuffer::new).collect();
        let mut out_rows = 0usize;

        let machine = self.machine.as_mut().expect("machine initialized");
        let input = &mut self.input;
        let cur_block = &mut self.cur_block;
        let cur_row = &mut self.cur_row;

        while out_rows < FILL_BLOCK_ROWS {
            rt.check_deadline()?;
            let row = machine.next_row(self.env, &[], rt, |rt| {
                loop {
                    if let Some(block) = cur_block.as_ref() {
                        if *cur_row < block.rows() {
                            let r = block.row(*cur_row)?;
                            *cur_row += 1;
                            return Ok(Some(r));
                        }
                        *cur_block = None;
                    }
                    match input.next_block(rt)? {
                        Some(block) if block.rows() > 0 => {
                            *cur_block = Some(block);
                            *cur_row = 0;
                        }
                        Some(_) => continue,
                        None => return Ok(None),
                    }
                }
            })?;
            let Some(row) = row else {
                self.done = true;
                break;
            };
            for (builder, val) in builders.iter_mut().zip(row) {
                builder.push(val)?;
            }
            out_rows += 1;
        }

        if out_rows == 0 {
            return Ok(None);
        }
        let mut held = Reservation::new(rt.memory());
        let mut columns = Vec::with_capacity(col_count);
        for mut b in builders {
            b.find_string_cycle();
            held.grow(b.allocated_bytes())?;
            columns.push(Some(Column::new(Arc::new(b))));
        }
        Ok(Some(
            Block::new(Arc::clone(&self.schema), columns, out_rows)?.with_reservation(held),
        ))
    }
}

/** Row-cursor fallback for [`Fill`] (used inside correlated subqueries). */
struct FillRowCursor<'e> {
    node: &'e Fill,
    env: Env<'e>,
    outer: &'e [Value],
    input: Box<dyn RowCursor + 'e>,
    machine: Option<FillMachine<'e>>,
    done: bool,
}

impl RowCursor for FillRowCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        if self.done {
            return Ok(None);
        }
        rt.check_deadline()?;
        if self.machine.is_none() {
            self.machine = Some(FillMachine::new(self.node, self.outer, self.env, rt)?);
        }
        let machine = self.machine.as_mut().expect("machine initialized");
        let input = &mut self.input;
        let row = machine.next_row(self.env, self.outer, rt, |rt| input.next_row(rt))?;
        if row.is_none() {
            self.done = true;
        }
        Ok(row)
    }
}
