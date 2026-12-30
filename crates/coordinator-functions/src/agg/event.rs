/*!
 * Event-sequence and funnel analysis aggregate functions:
 * - `retention(c1, c2, ...)` — cohort retention bitmask array (`Array(UInt8)`)
 * - `window_funnel(window[, mode...])(ts, c1, c2, ...)` — maximum funnel step reached within `window` (`UInt32`)
 * - `sequence_match(pattern)(ts, c1, c2, ...)` — whether an event sequence matches `pattern` (`UInt8`)
 * - `sequence_count(pattern)(ts, c1, c2, ...)` — non-overlapping count of `pattern` matches (`UInt64`)
 * - `sequence_next_node(direction, base)(ts, event[, c1, c2, ...])` — event following a matched chain (`Nullable(T)`)
 *
 * All five aggregates support mergeable binary states (`write_state`/`merge_state`),
 * in-memory parallel merges (`merge_accumulator`), and all aggregate combinators
 * (`-If`, `-Distinct`, `-State`, `-Merge`, `-MergeState`).
 */

use std::any::Any;
use std::collections::HashSet;
use std::mem::size_of;
use std::sync::Arc;

use coordinator_expr::{
    AggregateAccumulator, AggregateFunction, AggregateKernel, BoundAggregate, FnContext,
};
use coordinator_types::time::SECONDS_PER_DAY;
use coordinator_types::{
    AggregateParam, Collation, DataType, Error, ErrorCode, Result, Value, value_bytes,
};

use super::state::{in_state, read_array, read_var_uint, write_var_uint};
use crate::registry::{Arity, FunctionRegistry};

/** Maximum number of boolean condition arguments supported in one event aggregate call. */
const MAX_CONDITIONS: usize = 32;

/** Register all event-analysis aggregates into `reg`. */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_aggregate(
        "retention",
        Arity::Range(1, MAX_CONDITIONS),
        Arc::new(RetentionAgg),
    );
    reg.add_aggregate(
        "window_funnel",
        Arity::Range(2, MAX_CONDITIONS + 1),
        Arc::new(WindowFunnelAgg),
    );
    reg.add_aggregate(
        "sequence_match",
        Arity::Range(2, MAX_CONDITIONS + 1),
        Arc::new(SequenceAgg { count: false }),
    );
    reg.add_aggregate(
        "sequence_count",
        Arity::Range(2, MAX_CONDITIONS + 1),
        Arc::new(SequenceAgg { count: true }),
    );
    reg.add_aggregate(
        "sequence_next_node",
        Arity::Range(2, MAX_CONDITIONS + 2),
        Arc::new(SequenceNextNodeAgg),
    );
}

/** Validate that an argument type is usable as a boolean event condition (Bool or integer, optionally Nullable/LowCardinality). */
fn check_condition_type(name: &str, idx: usize, ty: &DataType) -> Result<()> {
    let base = ty
        .storage_type()
        .remove_low_cardinality_recursive()
        .remove_nullable()
        .clone();
    if base == DataType::Nothing || matches!(base, DataType::Bool) || base.is_integer() {
        return Ok(());
    }
    Err(Error::new(
        ErrorCode::IllegalTypeOfArgument,
        format!(
            "argument {} of aggregate function {name} must be boolean or integer, got {ty}",
            idx + 1
        ),
    ))
}

/** Validate that an argument type is usable as an event timestamp (Date/Date32/DateTime/DateTime64 or integer, optionally Nullable/LowCardinality). */
fn check_timestamp_type(name: &str, ty: &DataType) -> Result<DataType> {
    let base = ty
        .storage_type()
        .remove_low_cardinality_recursive()
        .remove_nullable()
        .clone();
    let supported_int = matches!(
        base,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Int128
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
    );
    if base == DataType::Nothing || base.is_date_or_date_time() || supported_int {
        return Ok(base);
    }
    Err(Error::new(
        ErrorCode::IllegalTypeOfArgument,
        format!(
            "first argument (timestamp) of aggregate function {name} must be date, datetime, or <= 128-bit signed / <= 64-bit unsigned integer, got {ty}"
        ),
    ))
}

/** Extract a row's boolean condition truth value (`NULL` is treated as `false`). */
#[inline]
fn cond_true(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::UInt64(n) => *n != 0,
        Value::Int64(n) => *n != 0,
        Value::UInt128(_) => v.as_u128().is_some_and(|n| n != 0),
        Value::Int128(_) => v.as_i128().is_some_and(|n| n != 0),
        Value::UInt256(n) => !n.is_zero(),
        Value::Int256(n) => !n.is_zero(),
        _ => false,
    }
}

/** Pack a slice of condition `Value`s into a 32-bit bitmask (`bit i = c_{i+1}`). */
#[inline]
fn pack_conditions(conds: &[Value]) -> u32 {
    let mut mask = 0u32;
    for (i, val) in conds.iter().enumerate() {
        if cond_true(val) {
            mask |= 1u32 << i;
        }
    }
    mask
}

/** Extract a timestamp value as `i128` (`None` when `NULL`). */
#[inline]
fn extract_ts(v: &Value) -> Option<i128> {
    match v {
        Value::Null => None,
        Value::UInt64(n) => Some(i128::from(*n)),
        Value::Int64(n) => Some(i128::from(*n)),
        Value::UInt128(_) => v.as_u128().map(|n| n as i128),
        Value::Int128(_) => v.as_i128(),
        _ => None,
    }
}

/** Read a little-endian `i128` from an aggregate state buffer. */
fn read_i128(input: &mut &[u8]) -> Result<i128> {
    read_array::<16>(input).map(i128::from_le_bytes)
}

/** Read a little-endian `u32` from an aggregate state buffer. */
fn read_u32(input: &mut &[u8]) -> Result<u32> {
    read_array::<4>(input).map(u32::from_le_bytes)
}

// ============================================================================
// 1. retention(c1, c2, ...)
// ============================================================================

#[derive(Debug)]
struct RetentionAgg;

impl AggregateFunction for RetentionAgg {
    fn bind(&self, name: &str, args: &[DataType], collation: Collation) -> Result<BoundAggregate> {
        self.bind_with_params(name, &[], args, collation)
    }

    fn bind_with_params(
        &self,
        name: &str,
        params: &[AggregateParam],
        args: &[DataType],
        _collation: Collation,
    ) -> Result<BoundAggregate> {
        if !params.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("aggregate function {name} does not take parameters"),
            ));
        }
        for (i, ty) in args.iter().enumerate() {
            check_condition_type(name, i, ty)?;
        }
        Ok(BoundAggregate {
            return_type: DataType::Array(Box::new(DataType::UInt8).into()),
            kernel: Arc::new(RetentionKernel { count: args.len() }),
        })
    }

    fn merges_in_any_order(&self, _args: &[DataType], _collation: Collation) -> bool {
        true
    }
}

#[derive(Debug)]
struct RetentionKernel {
    count: usize,
}

impl AggregateKernel for RetentionKernel {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(RetentionAcc {
            count: self.count,
            mask: 0,
        })
    }
}

struct RetentionAcc {
    count: usize,
    mask: u32,
}

impl AggregateAccumulator for RetentionAcc {
    fn merge_local(&mut self, other: &mut dyn AggregateAccumulator) -> bool {
        let Some(other) = (other as &mut dyn Any).downcast_mut::<Self>() else {
            return false;
        };
        self.mask |= other.mask;
        true
    }

    fn step(&mut self, args: &[Value], _ctx: &mut dyn FnContext) -> Result<()> {
        self.mask |= pack_conditions(args);
        Ok(())
    }

    fn finalize(&mut self, _ctx: &mut dyn FnContext) -> Result<Value> {
        let base_seen = (self.mask & 1) != 0;
        let mut out = Vec::with_capacity(self.count);
        for i in 0..self.count {
            let hit = base_seen && ((self.mask & (1u32 << i)) != 0);
            out.push(Value::UInt64(u64::from(hit)));
        }
        Ok(Value::Array(out.into_boxed_slice()))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(&self.mask.to_le_bytes());
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        self.mask |= read_u32(input)?;
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        0
    }
}

// ============================================================================
// 2. window_funnel(window[, mode...])(ts, c1, c2, ...)
// ============================================================================

#[derive(Debug, Clone, Copy, Default)]
struct FunnelModes {
    strict_deduplication: bool,
    strict_order: bool,
    strict_increase: bool,
    strict_once: bool,
}

#[derive(Debug)]
struct WindowFunnelAgg;

impl AggregateFunction for WindowFunnelAgg {
    fn bind(&self, name: &str, args: &[DataType], collation: Collation) -> Result<BoundAggregate> {
        self.bind_with_params(name, &[], args, collation)
    }

    fn bind_with_params(
        &self,
        name: &str,
        params: &[AggregateParam],
        args: &[DataType],
        _collation: Collation,
    ) -> Result<BoundAggregate> {
        if params.is_empty() {
            return Err(Error::new(
                ErrorCode::WrongArgumentCount,
                format!("aggregate function {name} requires at least 1 parameter (window)"),
            ));
        }
        let ts_base = check_timestamp_type(name, &args[0])?;
        let (ts_mult, threshold_exp) = time_scale_for_type(&ts_base);
        let threshold_mult = 10_i128.pow(threshold_exp);
        let window: i128 = match &params[0] {
            AggregateParam::UInt(n) => i128::from(*n).saturating_mul(threshold_mult),
            AggregateParam::Int(n) if *n >= 0 => i128::from(*n).saturating_mul(threshold_mult),
            AggregateParam::Float(n) if n.is_finite() && *n >= 0.0 => {
                // `ts_diff * ts_mult` is always an integer, so `delta <= f * 10^p` is exact via `floor`.
                ((*n) * (threshold_mult as f64)).floor() as i128
            }
            AggregateParam::Bool(b) => i128::from(u8::from(*b)).saturating_mul(threshold_mult),
            _ => {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("{name} window parameter must be a non-negative number"),
                ));
            }
        };
        let mut modes = FunnelModes::default();
        for param in &params[1..] {
            let AggregateParam::String(mode) = param else {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("{name} mode parameters must be strings"),
                ));
            };
            match mode.to_ascii_lowercase().as_str() {
                "strict_deduplication" => modes.strict_deduplication = true,
                "strict_order" => modes.strict_order = true,
                "strict_increase" => modes.strict_increase = true,
                "strict_once" => modes.strict_once = true,
                other => {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        format!(
                            "{name} unknown mode '{other}' (expected 'strict_deduplication', 'strict_order', 'strict_increase', or 'strict_once')"
                        ),
                    ));
                }
            }
        }
        for (i, ty) in args[1..].iter().enumerate() {
            check_condition_type(name, i + 1, ty)?;
        }
        Ok(BoundAggregate {
            return_type: DataType::UInt32,
            kernel: Arc::new(WindowFunnelKernel {
                window,
                ts_mult,
                modes,
                num_conds: args.len() - 1,
            }),
        })
    }
}

#[derive(Debug)]
struct WindowFunnelKernel {
    window: i128,
    ts_mult: i128,
    modes: FunnelModes,
    num_conds: usize,
}

impl AggregateKernel for WindowFunnelKernel {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(WindowFunnelAcc {
            window: self.window,
            ts_mult: self.ts_mult,
            modes: self.modes,
            num_conds: self.num_conds,
            events: Vec::new(),
            sorted: true,
        })
    }
}

struct WindowFunnelAcc {
    window: i128,
    ts_mult: i128,
    modes: FunnelModes,
    num_conds: usize,
    /** Rows where at least one condition held: `(timestamp, condition_bitmask)`. */
    events: Vec<(i128, u32)>,
    sorted: bool,
}

impl WindowFunnelAcc {
    fn ensure_sorted(&mut self) {
        if !self.sorted {
            self.events.sort_by_key(|&(ts, _)| ts);
            self.sorted = true;
        }
    }

    /** Compute the maximum funnel step `0..=num_conds` reached within `self.window`. */
    fn compute_level(&mut self) -> u32 {
        if self.events.is_empty() || self.num_conds == 0 {
            return 0;
        }
        self.ensure_sorted();

        let k = self.num_conds;
        let window = self.window;
        let ts_mult = self.ts_mult;
        let modes = self.modes;

        // `reached[i]` holds `(chain_start_ts, step_ts)` for the latest active chain
        // that has matched conditions `0..=i`.
        let mut reached: Vec<Option<(i128, i128)>> = vec![None; k];
        let mut max_level: usize = 0;

        // Iterating steps in reverse order prevents a single row from advancing more than
        // one step (needed for `strict_once` and `strict_increase` when multiple bits are set
        // on the same row).
        let reverse_steps = modes.strict_once || modes.strict_increase;

        'outer: for &(ts, mask) in &self.events {
            // Expire any stale prefix entries outside `window` before checking strict flags.
            for slot in &mut reached {
                if let Some((start, _)) = *slot
                    && ts.saturating_sub(start).saturating_mul(ts_mult) > window
                {
                    *slot = None;
                }
            }

            if reverse_steps {
                for step in (0..k).rev() {
                    if (mask & (1u32 << step)) == 0 {
                        continue;
                    }
                    if !Self::apply_funnel_step(
                        ts,
                        step,
                        window,
                        ts_mult,
                        modes,
                        &mut reached,
                        &mut max_level,
                    ) {
                        break 'outer;
                    }
                }
            } else {
                for step in 0..k {
                    if (mask & (1u32 << step)) == 0 {
                        continue;
                    }
                    if !Self::apply_funnel_step(
                        ts,
                        step,
                        window,
                        ts_mult,
                        modes,
                        &mut reached,
                        &mut max_level,
                    ) {
                        break 'outer;
                    }
                }
            }
            if max_level == k {
                break;
            }
        }
        max_level as u32
    }

    /**
     * Process a single `(ts, step)` event against `reached`. Returns `false` when a
     * strict mode (`strict_deduplication` / `strict_order`) halts further funnel progress.
     */
    fn apply_funnel_step(
        ts: i128,
        step: usize,
        window: i128,
        ts_mult: i128,
        modes: FunnelModes,
        reached: &mut [Option<(i128, i128)>],
        max_level: &mut usize,
    ) -> bool {
        if step == 0 {
            if modes.strict_deduplication && reached[0].is_some() {
                return false;
            }
            reached[0] = Some((ts, ts));
            if *max_level < 1 {
                *max_level = 1;
            }
            return true;
        }
        if modes.strict_deduplication && reached[step].is_some() {
            return false;
        }
        if let Some((start, prev_ts)) = reached[step - 1] {
            if ts.saturating_sub(start).saturating_mul(ts_mult) <= window
                && (!modes.strict_increase || ts > prev_ts)
            {
                reached[step] = Some((start, ts));
                if *max_level < step + 1 {
                    *max_level = step + 1;
                }
                return true;
            }
        } else if modes.strict_order && reached[0].is_some() {
            // A higher condition fired while an active funnel chain had not reached `step - 1`.
            return false;
        }
        true
    }
}

impl AggregateAccumulator for WindowFunnelAcc {
    fn merge_local(&mut self, other: &mut dyn AggregateAccumulator) -> bool {
        let Some(other) = (other as &mut dyn Any).downcast_mut::<Self>() else {
            return false;
        };
        if !other.events.is_empty() {
            if !other.sorted
                || self
                    .events
                    .last()
                    .is_some_and(|&(last, _)| other.events[0].0 < last)
            {
                self.sorted = false;
            }
            self.events.extend_from_slice(&other.events);
        }
        true
    }

    fn step(&mut self, args: &[Value], _ctx: &mut dyn FnContext) -> Result<()> {
        let Some(ts) = extract_ts(&args[0]) else {
            return Ok(());
        };
        let mask = pack_conditions(&args[1..]);
        if mask == 0 {
            return Ok(());
        }
        if let Some(&(last_ts, _)) = self.events.last()
            && ts < last_ts
        {
            self.sorted = false;
        }
        self.events.push((ts, mask));
        Ok(())
    }

    fn finalize(&mut self, _ctx: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::UInt64(u64::from(self.compute_level())))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        write_var_uint(self.events.len() as u64, out);
        for &(ts, mask) in &self.events {
            out.extend_from_slice(&ts.to_le_bytes());
            out.extend_from_slice(&mask.to_le_bytes());
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let count = usize::try_from(read_var_uint(input)?)
            .ok()
            .filter(|&n| n <= input.len() / 20)
            .ok_or_else(|| super::state::corrupt("event count exceeds remaining state bytes"))?;
        self.events.reserve(count);
        for _ in 0..count {
            let ts = read_i128(input)?;
            let mask = read_u32(input)?;
            if let Some(&(last_ts, _)) = self.events.last()
                && ts < last_ts
            {
                self.sorted = false;
            }
            self.events.push((ts, mask));
        }
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        self.events.capacity() * size_of::<(i128, u32)>()
    }
}

// ============================================================================
// 3 & 4. sequence_match(pattern)(ts, c1, ...) & sequence_count(pattern)(ts, c1, ...)
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TimeCmp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl TimeCmp {
    #[inline]
    fn check_ordering(self, ord: std::cmp::Ordering) -> bool {
        use std::cmp::Ordering;
        match self {
            TimeCmp::Eq => ord == Ordering::Equal,
            TimeCmp::Ne => ord != Ordering::Equal,
            TimeCmp::Lt => ord == Ordering::Less,
            TimeCmp::Le => matches!(ord, Ordering::Less | Ordering::Equal),
            TimeCmp::Gt => ord == Ordering::Greater,
            TimeCmp::Ge => matches!(ord, Ordering::Greater | Ordering::Equal),
        }
    }
}

/** Exact rational time-delta check: compares `delta * denom` against `target`. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TimeCheck {
    cmp: TimeCmp,
    target: i128,
    denom: i128,
}

impl TimeCheck {
    #[inline]
    fn matches(self, base_delta: i128) -> bool {
        use std::cmp::Ordering;
        let ord = match base_delta.checked_mul(self.denom) {
            Some(lhs) => lhs.cmp(&self.target),
            None => {
                if base_delta > 0 {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
        };
        self.cmp.check_ordering(ord)
    }
}

/** One compiled event-matching step in a `sequence_match` / `sequence_count` pattern. */
#[derive(Debug, Clone)]
struct PatternStep {
    /** Whether `.*` preceded this step (allowing 0 or more arbitrary skipped events). */
    wildcard_before: bool,
    /** Time-delta constraints relative to the immediately preceding matched step. */
    time_checks: Vec<TimeCheck>,
    /** `Some(idx)` for 0-based condition `(?N)`, or `None` for `.` (any single event). */
    cond: Option<u8>,
}

/**
 * Scaling pair `(ts_multiplier, threshold_pow10)` converting a second-based threshold into
 * the physical timestamp unit of `ts_type`. Integer timestamps are unscaled (`(1, 0)`).
 */
fn time_scale_for_type(ts_type: &DataType) -> (i128, u32) {
    // - Date/Date32: `ts` is days -> multiply `ts` by 86_400 to compare in seconds.
    // - DateTime: both in seconds -> `(1, 0)`.
    // - DateTime64(p): `ts` is 10^-p seconds -> multiply threshold seconds by 10^p.
    // - Integer: raw units -> `(1, 0)`.
    match ts_type {
        DataType::Date | DataType::Date32 => (i128::from(SECONDS_PER_DAY), 0),
        DataType::DateTime64(p, _) => (1, u32::from(*p)),
        _ => (1, 0),
    }
}

/** Parse a non-negative decimal time literal into an exact rational `target / denom` at `10^threshold_exp`. */
fn parse_time_check(
    name: &str,
    cmp: TimeCmp,
    num_text: &str,
    threshold_exp: u32,
) -> Result<TimeCheck> {
    let invalid = || {
        Error::new(
            ErrorCode::InvalidArgument,
            format!("{name}: invalid time value '{num_text}' in pattern"),
        )
    };
    let (int_str, frac_str) = match num_text.split_once('.') {
        Some((i, f)) => {
            if f.contains('.') || (i.is_empty() && f.is_empty()) {
                return Err(invalid());
            }
            (i, f.trim_end_matches('0'))
        }
        None => (num_text, ""),
    };
    let int_val: i128 = if int_str.is_empty() {
        0
    } else {
        int_str.parse().map_err(|_| invalid())?
    };
    let frac_val: i128 = if frac_str.is_empty() {
        0
    } else {
        frac_str.parse().map_err(|_| invalid())?
    };
    let frac_len = frac_str.len() as u32;
    let (target, denom) = if frac_len <= threshold_exp {
        let pow_int = 10_i128.checked_pow(threshold_exp).ok_or_else(invalid)?;
        let pow_frac = 10_i128
            .checked_pow(threshold_exp - frac_len)
            .ok_or_else(invalid)?;
        let target = int_val
            .checked_mul(pow_int)
            .and_then(|v| {
                frac_val
                    .checked_mul(pow_frac)
                    .and_then(|f| v.checked_add(f))
            })
            .ok_or_else(invalid)?;
        (target, 1)
    } else {
        let extra = frac_len - threshold_exp;
        let denom = 10_i128.checked_pow(extra).ok_or_else(invalid)?;
        let pow_total = 10_i128.checked_pow(frac_len).ok_or_else(invalid)?;
        let target = int_val
            .checked_mul(pow_total)
            .and_then(|v| v.checked_add(frac_val))
            .ok_or_else(invalid)?;
        (target, denom)
    };
    Ok(TimeCheck { cmp, target, denom })
}

/**
 * Compile a `sequence_match` / `sequence_count` pattern string into a validated list of
 * [`PatternStep`]s.
 *
 * Supported tokens:
 * - `(?N)` — condition `N` (`1..=num_conds`)
 * - `(?t==X)`, `(?t!=X)`, `(?t<X)`, `(?t<=X)`, `(?t>X)`, `(?t>=X)` — time delta check
 * - `.` — any single event
 * - `.*` — zero or more arbitrary events
 *
 * # Errors
 *
 * Returns `INVALID_ARGUMENT` for syntax errors, out-of-range condition numbers, or
 * dangling `(?t...)` constraints with no preceding/following event.
 */
fn compile_pattern(
    name: &str,
    pattern: &str,
    num_conds: usize,
    threshold_exp: u32,
) -> Result<Vec<PatternStep>> {
    let bytes = pattern.as_bytes();
    let mut pos = 0usize;
    let mut steps: Vec<PatternStep> = Vec::new();
    let mut pending_wildcard = false;
    let mut pending_times: Vec<TimeCheck> = Vec::new();

    while pos < bytes.len() {
        match bytes[pos] {
            b'.' => {
                if pos + 1 < bytes.len() && bytes[pos + 1] == b'*' {
                    pending_wildcard = true;
                    pos += 2;
                } else {
                    steps.push(PatternStep {
                        wildcard_before: pending_wildcard,
                        time_checks: std::mem::take(&mut pending_times),
                        cond: None,
                    });
                    pending_wildcard = false;
                    pos += 1;
                }
            }
            b'(' => {
                if pos + 2 >= bytes.len() || bytes[pos + 1] != b'?' {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        format!("{name}: expected '(?' at byte {pos} in pattern '{pattern}'"),
                    ));
                }
                pos += 2;
                if bytes[pos] == b't' {
                    if steps.is_empty() {
                        return Err(Error::new(
                            ErrorCode::InvalidArgument,
                            format!(
                                "{name}: time constraint '(?t...)' cannot appear before the first event in pattern '{pattern}'"
                            ),
                        ));
                    }
                    pos += 1;
                    let (cmp, adv) = if bytes[pos..].starts_with(b"==") {
                        (TimeCmp::Eq, 2)
                    } else if bytes[pos..].starts_with(b"!=") {
                        (TimeCmp::Ne, 2)
                    } else if bytes[pos..].starts_with(b"<=") {
                        (TimeCmp::Le, 2)
                    } else if bytes[pos..].starts_with(b">=") {
                        (TimeCmp::Ge, 2)
                    } else if bytes[pos..].starts_with(b"<") {
                        (TimeCmp::Lt, 1)
                    } else if bytes[pos..].starts_with(b">") {
                        (TimeCmp::Gt, 1)
                    } else {
                        return Err(Error::new(
                            ErrorCode::InvalidArgument,
                            format!(
                                "{name}: expected comparison operator after '(?t' at byte {pos} in pattern '{pattern}'"
                            ),
                        ));
                    };
                    pos += adv;
                    let num_start = pos;
                    while pos < bytes.len() && (bytes[pos].is_ascii_digit() || bytes[pos] == b'.') {
                        pos += 1;
                    }
                    if pos == num_start || pos >= bytes.len() || bytes[pos] != b')' {
                        return Err(Error::new(
                            ErrorCode::InvalidArgument,
                            format!(
                                "{name}: invalid time constraint at byte {num_start} in pattern '{pattern}'"
                            ),
                        ));
                    }
                    let num_text = &pattern[num_start..pos];
                    let check = parse_time_check(name, cmp, num_text, threshold_exp)?;
                    pos += 1; // skip ')'
                    pending_times.push(check);
                } else if bytes[pos].is_ascii_digit() {
                    let num_start = pos;
                    while pos < bytes.len() && bytes[pos].is_ascii_digit() {
                        pos += 1;
                    }
                    if pos >= bytes.len() || bytes[pos] != b')' {
                        return Err(Error::new(
                            ErrorCode::InvalidArgument,
                            format!(
                                "{name}: expected ')' after condition number at byte {pos} in pattern '{pattern}'"
                            ),
                        ));
                    }
                    let cond_num: usize = pattern[num_start..pos].parse().map_err(|_| {
                        Error::new(
                            ErrorCode::InvalidArgument,
                            format!("{name}: invalid condition index in pattern '{pattern}'"),
                        )
                    })?;
                    if cond_num == 0 || cond_num > num_conds {
                        return Err(Error::new(
                            ErrorCode::InvalidArgument,
                            format!(
                                "{name}: condition (?{cond_num}) out of range 1..={num_conds} in pattern '{pattern}'"
                            ),
                        ));
                    }
                    pos += 1; // skip ')'
                    steps.push(PatternStep {
                        wildcard_before: pending_wildcard,
                        time_checks: std::mem::take(&mut pending_times),
                        cond: Some((cond_num - 1) as u8),
                    });
                    pending_wildcard = false;
                } else {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        format!(
                            "{name}: unexpected token after '(?' at byte {pos} in pattern '{pattern}'"
                        ),
                    ));
                }
            }
            _ => {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!(
                        "{name}: unexpected character '{}' at byte {pos} in pattern '{pattern}'",
                        bytes[pos] as char
                    ),
                ));
            }
        }
    }

    if !pending_times.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "{name}: time constraint '(?t...)' cannot appear at the end of pattern '{pattern}'"
            ),
        ));
    }
    if steps.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("{name}: pattern must contain at least one event matcher"),
        ));
    }
    Ok(steps)
}

/**
 * Find the earliest end index `end_idx >= start` of a match of `steps` starting at
 * event index `start`, or `None` if no match begins at `start`.
 *
 * Uses memoization of failed `(step_idx, prev_event_idx)` states so patterns with
 * multiple `.*` wildcards remain polynomial even on adversarial inputs.
 */
fn match_from(
    events: &[(i128, u32)],
    steps: &[PatternStep],
    start: usize,
    ts_mult: i128,
) -> Option<usize> {
    if !step_matches_cond(&steps[0], events[start].1) {
        return None;
    }
    if steps.len() == 1 {
        return Some(start);
    }
    // Explicit-stack DFS avoids thread stack overflow on long patterns while keeping
    // the exact same earliest-match semantics and `(step_idx, prev_idx)` memoization.
    struct Frame {
        step_idx: usize,
        prev_idx: usize,
        next_candidate: usize,
    }
    let mut failed: HashSet<(usize, usize)> = HashSet::new();
    let mut stack = vec![Frame {
        step_idx: 1,
        prev_idx: start,
        next_candidate: start + 1,
    }];
    while let Some(frame) = stack.last_mut() {
        let step_idx = frame.step_idx;
        let prev_idx = frame.prev_idx;
        if failed.contains(&(step_idx, prev_idx)) {
            stack.pop();
            continue;
        }
        let step = &steps[step_idx];
        let limit = if step.wildcard_before {
            events.len()
        } else {
            (prev_idx + 2).min(events.len())
        };
        let prev_ts = events[prev_idx].0;
        let mut matched: Option<usize> = None;
        while frame.next_candidate < limit {
            let idx = frame.next_candidate;
            frame.next_candidate += 1;
            if step_matches_cond(step, events[idx].1)
                && step_matches_time(step, prev_ts, events[idx].0, ts_mult)
            {
                matched = Some(idx);
                break;
            }
        }
        match matched {
            Some(idx) if step_idx + 1 == steps.len() => return Some(idx),
            Some(idx) => {
                stack.push(Frame {
                    step_idx: step_idx + 1,
                    prev_idx: idx,
                    next_candidate: idx + 1,
                });
            }
            None => {
                failed.insert((step_idx, prev_idx));
                stack.pop();
            }
        }
    }
    None
}

#[inline]
fn step_matches_cond(step: &PatternStep, mask: u32) -> bool {
    match step.cond {
        Some(idx) => (mask & (1u32 << idx)) != 0,
        None => true,
    }
}

#[inline]
fn step_matches_time(step: &PatternStep, prev_ts: i128, cur_ts: i128, ts_mult: i128) -> bool {
    if step.time_checks.is_empty() {
        return true;
    }
    let delta = cur_ts.saturating_sub(prev_ts).saturating_mul(ts_mult);
    step.time_checks.iter().all(|check| check.matches(delta))
}

#[derive(Debug)]
struct SequenceAgg {
    count: bool,
}

impl AggregateFunction for SequenceAgg {
    fn bind(&self, name: &str, args: &[DataType], collation: Collation) -> Result<BoundAggregate> {
        self.bind_with_params(name, &[], args, collation)
    }

    fn bind_with_params(
        &self,
        name: &str,
        params: &[AggregateParam],
        args: &[DataType],
        _collation: Collation,
    ) -> Result<BoundAggregate> {
        if params.len() != 1 {
            return Err(Error::new(
                ErrorCode::WrongArgumentCount,
                format!("aggregate function {name} requires exactly 1 pattern parameter"),
            ));
        }
        let AggregateParam::String(pattern) = &params[0] else {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("aggregate function {name} pattern parameter must be a string"),
            ));
        };
        let ts_base = check_timestamp_type(name, &args[0])?;
        let num_conds = args.len() - 1;
        for (i, ty) in args[1..].iter().enumerate() {
            check_condition_type(name, i + 1, ty)?;
        }
        let (ts_mult, threshold_exp) = time_scale_for_type(&ts_base);
        let steps = Arc::new(compile_pattern(name, pattern, num_conds, threshold_exp)?);
        let return_type = if self.count {
            DataType::UInt64
        } else {
            DataType::UInt8
        };
        Ok(BoundAggregate {
            return_type,
            kernel: Arc::new(SequenceKernel {
                count: self.count,
                steps,
                ts_mult,
            }),
        })
    }
}

#[derive(Debug)]
struct SequenceKernel {
    count: bool,
    steps: Arc<Vec<PatternStep>>,
    ts_mult: i128,
}

impl AggregateKernel for SequenceKernel {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(SequenceAcc {
            count: self.count,
            steps: Arc::clone(&self.steps),
            ts_mult: self.ts_mult,
            events: Vec::new(),
            sorted: true,
        })
    }
}

struct SequenceAcc {
    count: bool,
    steps: Arc<Vec<PatternStep>>,
    ts_mult: i128,
    /** All rows with a non-NULL timestamp (preserving intervening non-matching events for `.` and adjacency). */
    events: Vec<(i128, u32)>,
    sorted: bool,
}

impl SequenceAcc {
    fn ensure_sorted(&mut self) {
        if !self.sorted {
            self.events.sort_by_key(|&(ts, _)| ts);
            self.sorted = true;
        }
    }
}

impl AggregateAccumulator for SequenceAcc {
    fn merge_local(&mut self, other: &mut dyn AggregateAccumulator) -> bool {
        let Some(other) = (other as &mut dyn Any).downcast_mut::<Self>() else {
            return false;
        };
        if !other.events.is_empty() {
            if !other.sorted
                || self
                    .events
                    .last()
                    .is_some_and(|&(last, _)| other.events[0].0 < last)
            {
                self.sorted = false;
            }
            self.events.extend_from_slice(&other.events);
        }
        true
    }

    fn step(&mut self, args: &[Value], _ctx: &mut dyn FnContext) -> Result<()> {
        let Some(ts) = extract_ts(&args[0]) else {
            return Ok(());
        };
        let mask = pack_conditions(&args[1..]);
        if let Some(&(last_ts, _)) = self.events.last()
            && ts < last_ts
        {
            self.sorted = false;
        }
        self.events.push((ts, mask));
        Ok(())
    }

    fn finalize(&mut self, _ctx: &mut dyn FnContext) -> Result<Value> {
        if self.events.is_empty() {
            return Ok(Value::UInt64(0));
        }
        self.ensure_sorted();

        if !self.count {
            for start in 0..self.events.len() {
                if match_from(&self.events, &self.steps, start, self.ts_mult).is_some() {
                    return Ok(Value::UInt64(1));
                }
            }
            return Ok(Value::UInt64(0));
        }

        let mut matches = 0u64;
        let mut pos = 0usize;
        while pos < self.events.len() {
            if let Some(end_idx) = match_from(&self.events, &self.steps, pos, self.ts_mult) {
                matches += 1;
                pos = end_idx + 1;
            } else {
                pos += 1;
            }
        }
        Ok(Value::UInt64(matches))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        write_var_uint(self.events.len() as u64, out);
        for &(ts, mask) in &self.events {
            out.extend_from_slice(&ts.to_le_bytes());
            out.extend_from_slice(&mask.to_le_bytes());
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let count = usize::try_from(read_var_uint(input)?)
            .ok()
            .filter(|&n| n <= input.len() / 20)
            .ok_or_else(|| super::state::corrupt("event count exceeds remaining state bytes"))?;
        self.events.reserve(count);
        for _ in 0..count {
            let ts = read_i128(input)?;
            let mask = read_u32(input)?;
            if let Some(&(last_ts, _)) = self.events.last()
                && ts < last_ts
            {
                self.sorted = false;
            }
            self.events.push((ts, mask));
        }
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        self.events.capacity() * size_of::<(i128, u32)>()
    }
}

// ============================================================================
// 5. sequence_next_node(direction, base)(ts, event[, c1, c2, ...])
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NextNodeDirection {
    Forward,
    Backward,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NextNodeBase {
    Head,
    Tail,
    FirstMatch,
    LastMatch,
}

#[derive(Debug)]
struct SequenceNextNodeAgg;

impl AggregateFunction for SequenceNextNodeAgg {
    fn bind(&self, name: &str, args: &[DataType], collation: Collation) -> Result<BoundAggregate> {
        self.bind_with_params(name, &[], args, collation)
    }

    fn bind_with_params(
        &self,
        name: &str,
        params: &[AggregateParam],
        args: &[DataType],
        _collation: Collation,
    ) -> Result<BoundAggregate> {
        if params.len() != 2 {
            return Err(Error::new(
                ErrorCode::WrongArgumentCount,
                format!(
                    "aggregate function {name} requires exactly 2 parameters (direction, base)"
                ),
            ));
        }
        let AggregateParam::String(dir_str) = &params[0] else {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("{name}: direction parameter must be a string ('forward' or 'backward')"),
            ));
        };
        let direction = match dir_str.to_ascii_lowercase().as_str() {
            "forward" => NextNodeDirection::Forward,
            "backward" => NextNodeDirection::Backward,
            other => {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!(
                        "{name}: invalid direction '{other}' (expected 'forward' or 'backward')"
                    ),
                ));
            }
        };
        let AggregateParam::String(base_str) = &params[1] else {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "{name}: base parameter must be a string ('head', 'tail', 'first_match', or 'last_match')"
                ),
            ));
        };
        let base = match base_str.to_ascii_lowercase().as_str() {
            "head" => NextNodeBase::Head,
            "tail" => NextNodeBase::Tail,
            "first_match" => NextNodeBase::FirstMatch,
            "last_match" => NextNodeBase::LastMatch,
            other => {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!(
                        "{name}: invalid base '{other}' (expected 'head', 'tail', 'first_match', or 'last_match')"
                    ),
                ));
            }
        };
        if direction == NextNodeDirection::Forward && base == NextNodeBase::Tail {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("{name}: base 'tail' requires direction 'backward'"),
            ));
        }
        if direction == NextNodeDirection::Backward && base == NextNodeBase::Head {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("{name}: base 'head' requires direction 'forward'"),
            ));
        }

        let _ts_base = check_timestamp_type(name, &args[0])?;
        let event_ty = args[1].storage_type().remove_low_cardinality_recursive();
        for (i, ty) in args[2..].iter().enumerate() {
            check_condition_type(name, i + 2, ty)?;
        }
        let return_type = event_ty.make_nullable();
        let num_conds = args.len() - 2;
        Ok(BoundAggregate {
            return_type: return_type.clone(),
            kernel: Arc::new(SequenceNextNodeKernel {
                direction,
                base,
                num_conds,
                event_ty,
                return_type,
            }),
        })
    }
}

#[derive(Debug)]
struct SequenceNextNodeKernel {
    direction: NextNodeDirection,
    base: NextNodeBase,
    num_conds: usize,
    event_ty: DataType,
    return_type: DataType,
}

impl AggregateKernel for SequenceNextNodeKernel {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(SequenceNextNodeAcc {
            direction: self.direction,
            base: self.base,
            num_conds: self.num_conds,
            event_ty: self.event_ty.clone(),
            return_type: self.return_type.clone(),
            events: Vec::new(),
            sorted: true,
        })
    }
}

struct SequenceNextNodeAcc {
    direction: NextNodeDirection,
    base: NextNodeBase,
    num_conds: usize,
    event_ty: DataType,
    return_type: DataType,
    events: Vec<(i128, u32, Value)>,
    sorted: bool,
}

impl SequenceNextNodeAcc {
    fn ensure_sorted(&mut self) {
        if !self.sorted {
            self.events.sort_by_key(|(ts, _, _)| *ts);
            self.sorted = true;
        }
    }

    /** Return whether `chain_len` consecutive events starting at `pos` in scan order match `c1..cK`. */
    fn matches_at(&self, pos: usize, reverse: bool) -> bool {
        let n = self.events.len();
        let k = self.num_conds;
        if pos + k > n {
            return false;
        }
        for step in 0..k {
            let idx = if reverse {
                n - 1 - (pos + step)
            } else {
                pos + step
            };
            if (self.events[idx].1 & (1u32 << step)) == 0 {
                return false;
            }
        }
        true
    }

    /** Retrieve the event value at logical scan position `pos` (reversed when `reverse` is true). */
    fn event_at(&self, pos: usize, reverse: bool) -> Option<Value> {
        let n = self.events.len();
        if pos >= n {
            return None;
        }
        let idx = if reverse { n - 1 - pos } else { pos };
        Some(self.events[idx].2.clone())
    }
}

impl AggregateAccumulator for SequenceNextNodeAcc {
    fn merge_local(&mut self, other: &mut dyn AggregateAccumulator) -> bool {
        let Some(other) = (other as &mut dyn Any).downcast_mut::<Self>() else {
            return false;
        };
        if self.event_ty != other.event_ty {
            return false;
        }
        if !other.events.is_empty() {
            if !other.sorted
                || self
                    .events
                    .last()
                    .is_some_and(|(last, _, _)| other.events[0].0 < *last)
            {
                self.sorted = false;
            }
            self.events.extend(other.events.iter().cloned());
        }
        true
    }

    fn step(&mut self, args: &[Value], _ctx: &mut dyn FnContext) -> Result<()> {
        let Some(ts) = extract_ts(&args[0]) else {
            return Ok(());
        };
        let mask = pack_conditions(&args[2..]);
        if let Some((last_ts, _, _)) = self.events.last()
            && ts < *last_ts
        {
            self.sorted = false;
        }
        self.events.push((ts, mask, args[1].clone()));
        Ok(())
    }

    fn finalize(&mut self, _ctx: &mut dyn FnContext) -> Result<Value> {
        let empty = |ty: &DataType| {
            if ty.holds_null() {
                Value::Null
            } else {
                ty.default_value()
            }
        };
        if self.events.is_empty() {
            return Ok(empty(&self.return_type));
        }
        self.ensure_sorted();

        let reverse = self.direction == NextNodeDirection::Backward;
        let n = self.events.len();
        let k = self.num_conds;

        let matched_start = match self.base {
            NextNodeBase::Head | NextNodeBase::Tail => {
                if self.matches_at(0, reverse) {
                    Some(0)
                } else {
                    None
                }
            }
            NextNodeBase::FirstMatch => {
                if k == 0 {
                    Some(0)
                } else {
                    (0..=n.saturating_sub(k)).find(|&pos| self.matches_at(pos, reverse))
                }
            }
            NextNodeBase::LastMatch => {
                if k == 0 {
                    n.checked_sub(1)
                } else {
                    (0..=n.saturating_sub(k))
                        .rev()
                        .find(|&pos| self.matches_at(pos, reverse))
                }
            }
        };

        let Some(start) = matched_start else {
            return Ok(empty(&self.return_type));
        };
        match self.event_at(start + k, reverse) {
            Some(v) => Ok(v),
            None => Ok(empty(&self.return_type)),
        }
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        write_var_uint(self.events.len() as u64, out);
        for (ts, mask, ev) in &self.events {
            out.extend_from_slice(&ts.to_le_bytes());
            out.extend_from_slice(&mask.to_le_bytes());
            coordinator_fileformat::value_codec::write_value(&self.event_ty, ev, out)
                .map_err(in_state)?;
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let count = usize::try_from(read_var_uint(input)?)
            .ok()
            .filter(|&n| n <= input.len() / 20)
            .ok_or_else(|| super::state::corrupt("event count exceeds remaining state bytes"))?;
        self.events.reserve(count);
        for _ in 0..count {
            let ts = read_i128(input)?;
            let mask = read_u32(input)?;
            let ev = coordinator_fileformat::value_codec::read_value(&self.event_ty, input)
                .map_err(in_state)?;
            if let Some((last_ts, _, _)) = self.events.last()
                && ts < *last_ts
            {
                self.sorted = false;
            }
            self.events.push((ts, mask, ev));
        }
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        self.events.capacity() * size_of::<(i128, u32, Value)>()
            + self
                .events
                .iter()
                .map(|(_, _, v)| value_bytes(v))
                .sum::<usize>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::Ctx;

    fn run_funnel(params: &[AggregateParam], ts_type: DataType, rows: &[(Value, &[bool])]) -> u64 {
        let num_conds = rows.first().map_or(1, |(_, c)| c.len());
        let mut arg_types = vec![ts_type];
        arg_types.extend(std::iter::repeat_n(DataType::Bool, num_conds));
        let bound = WindowFunnelAgg
            .bind_with_params("window_funnel", params, &arg_types, Collation::Binary)
            .unwrap();
        let mut acc = bound.kernel.new_accumulator();
        let mut ctx = Ctx::default();
        for (ts, conds) in rows {
            let mut args = Vec::with_capacity(1 + conds.len());
            args.push(ts.clone());
            args.extend(conds.iter().map(|&b| Value::UInt64(u64::from(b))));
            acc.step(&args, &mut ctx).unwrap();
        }
        acc.finalize(&mut ctx).unwrap().as_u64().unwrap()
    }

    fn run_seq_match(pattern: &str, ts_type: DataType, rows: &[(Value, &[bool])]) -> u64 {
        let num_conds = rows.first().map_or(1, |(_, c)| c.len());
        let mut arg_types = vec![ts_type];
        arg_types.extend(std::iter::repeat_n(DataType::Bool, num_conds));
        let bound = SequenceAgg { count: false }
            .bind_with_params(
                "sequence_match",
                &[AggregateParam::String(pattern.into())],
                &arg_types,
                Collation::Binary,
            )
            .unwrap();
        let mut acc = bound.kernel.new_accumulator();
        let mut ctx = Ctx::default();
        for (ts, conds) in rows {
            let mut args = Vec::with_capacity(1 + conds.len());
            args.push(ts.clone());
            args.extend(conds.iter().map(|&b| Value::UInt64(u64::from(b))));
            acc.step(&args, &mut ctx).unwrap();
        }
        acc.finalize(&mut ctx).unwrap().as_u64().unwrap()
    }

    #[test]
    fn window_funnel_scales_window_for_datetime64_and_date() {
        let dt64_ms = DataType::DateTime64(3, None);
        // 30-second window over millisecond DateTime64(3): 0ms -> 10_000ms -> 25_000ms fits.
        assert_eq!(
            run_funnel(
                &[AggregateParam::UInt(30)],
                dt64_ms.clone(),
                &[
                    (Value::Int64(0), &[true, false, false]),
                    (Value::Int64(10_000), &[false, true, false]),
                    (Value::Int64(25_000), &[false, false, true]),
                ],
            ),
            3
        );
        // 35_000ms exceeds 30s window.
        assert_eq!(
            run_funnel(
                &[AggregateParam::UInt(30)],
                dt64_ms.clone(),
                &[
                    (Value::Int64(0), &[true, false, false]),
                    (Value::Int64(10_000), &[false, true, false]),
                    (Value::Int64(35_000), &[false, false, true]),
                ],
            ),
            2
        );
        // Fractional 0.5-second window over DateTime64(3) = 500ms.
        assert_eq!(
            run_funnel(
                &[AggregateParam::Float(0.5)],
                dt64_ms.clone(),
                &[
                    (Value::Int64(0), &[true, false]),
                    (Value::Int64(400), &[false, true]),
                ],
            ),
            2
        );
        assert_eq!(
            run_funnel(
                &[AggregateParam::Float(0.5)],
                dt64_ms,
                &[
                    (Value::Int64(0), &[true, false]),
                    (Value::Int64(600), &[false, true]),
                ],
            ),
            1
        );
        // Date timestamps are in days: 86_400 seconds covers 1 day, not 2 days.
        assert_eq!(
            run_funnel(
                &[AggregateParam::UInt(86_400)],
                DataType::Date,
                &[
                    (Value::UInt64(100), &[true, false, false]),
                    (Value::UInt64(101), &[false, true, false]),
                    (Value::UInt64(102), &[false, false, true]),
                ],
            ),
            2
        );
    }

    #[test]
    fn sequence_match_fractional_time_constraints_are_exact() {
        let dt = DataType::DateTime(None);
        let delta_1: &[(Value, &[bool])] = &[
            (Value::UInt64(10), &[true, false]),
            (Value::UInt64(11), &[false, true]),
        ];
        let delta_2: &[(Value, &[bool])] = &[
            (Value::UInt64(10), &[true, false]),
            (Value::UInt64(12), &[false, true]),
        ];
        assert_eq!(run_seq_match("(?1)(?t==1.5)(?2)", dt.clone(), delta_2), 0);
        assert_eq!(run_seq_match("(?1)(?t<=1.5)(?2)", dt.clone(), delta_1), 1);
        assert_eq!(run_seq_match("(?1)(?t<=1.5)(?2)", dt.clone(), delta_2), 0);
        assert_eq!(run_seq_match("(?1)(?t>1.5)(?2)", dt.clone(), delta_1), 0);
        assert_eq!(run_seq_match("(?1)(?t>1.5)(?2)", dt.clone(), delta_2), 1);
        assert_eq!(run_seq_match("(?1)(?t>=1.2)(?2)", dt.clone(), delta_1), 0);
        assert_eq!(run_seq_match("(?1)(?t>=1.2)(?2)", dt, delta_2), 1);

        let dt64_ms = DataType::DateTime64(3, None);
        assert_eq!(
            run_seq_match(
                "(?1)(?t==1.0004)(?2)",
                dt64_ms.clone(),
                &[
                    (Value::Int64(0), &[true, false]),
                    (Value::Int64(1_000), &[false, true]),
                ],
            ),
            0
        );
        assert_eq!(
            run_seq_match(
                "(?1)(?t==1.5)(?2)",
                dt64_ms,
                &[
                    (Value::Int64(0), &[true, false]),
                    (Value::Int64(1_500), &[false, true]),
                ],
            ),
            1
        );
    }
}
