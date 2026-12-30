use coordinator_expr::SortKey;
use coordinator_plan::FrameExclude;
use coordinator_types::Value;

use super::partition::Partition;
use crate::keys::BlockKey;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FrameUnits {
    /** Count individual rows relative to the current row. */
    Rows,
    /** Frame by the band of `ORDER BY` values around the current row's value. */
    Range,
    /** Count peer groups relative to the current group. */
    Groups,
}

/**
 * A resolved frame boundary: `PRECEDING`/`FOLLOWING` carry the offset already evaluated
 * to a non-negative numeric [`Value`] (integer for `ROWS`/`GROUPS`, integer or real for
 * `RANGE`). Validation happens in the shell; this engine assumes a valid value.
 */
#[derive(Debug, Clone)]
pub(crate) enum ResolvedBound {
    /** `UNBOUNDED PRECEDING`: the partition's first row. */
    UnboundedPreceding,
    /** `<offset> PRECEDING`: the validated offset, measured per [`FrameUnits`]. */
    Preceding(Value),
    /** `CURRENT ROW`: the current row (`ROWS`) or its peer group's edge (`RANGE`/`GROUPS`). */
    CurrentRow,
    /** `<offset> FOLLOWING`: the validated offset, measured per [`FrameUnits`]. */
    Following(Value),
    /** `UNBOUNDED FOLLOWING`: the partition's last row. */
    UnboundedFollowing,
}

/**
 * A frame with its bound expressions already resolved. Built by the shell from the
 * plan's `WindowFrame`; consumed by [`frame_positions`].
 */
#[derive(Debug, Clone)]
pub(crate) struct ResolvedFrame {
    /** How the boundary offsets are measured. */
    pub(crate) units: FrameUnits,
    /** The frame's start boundary. */
    pub(crate) start: ResolvedBound,
    /** The frame's end boundary. */
    pub(crate) end: ResolvedBound,
    /** Frame exclusion mode (`NO OTHERS` by default). */
    pub(crate) exclude: FrameExclude,
}

impl ResolvedFrame {
    /** Any ROWS frame with both endpoints relative to the current row (`EXCLUDE NO OTHERS`). */
    pub(crate) fn bounded_rows(&self) -> Option<(i64, i64)> {
        fn offset(bound: &ResolvedBound) -> Option<i64> {
            match bound {
                ResolvedBound::Preceding(value) => Some(signed_rows(value, false)),
                ResolvedBound::CurrentRow => Some(0),
                ResolvedBound::Following(value) => Some(signed_rows(value, true)),
                _ => None,
            }
        }
        if self.units != FrameUnits::Rows || self.exclude != FrameExclude::NoOthers {
            return None;
        }
        let start = offset(&self.start)?;
        let end = offset(&self.end)?;
        Some((start, end))
    }

    /** A short ROWS frame with both endpoints relative to the current row. */
    pub(crate) fn short_rows(&self) -> Option<(i64, i64)> {
        let (start, end) = self.bounded_rows()?;
        (end.saturating_sub(start) < 32).then_some((start, end))
    }

    pub(crate) fn is_default(&self) -> bool {
        self.units == FrameUnits::Range
            && matches!(self.start, ResolvedBound::UnboundedPreceding)
            && matches!(self.end, ResolvedBound::CurrentRow)
            && self.exclude == FrameExclude::NoOthers
    }
}

pub(crate) struct Frame {
    /** Up to three disjoint sorted inclusive `[lo, hi]` ranges of ordered positions. */
    segments: [(usize, usize); 3],
    /** Number of active segments in `segments` (`0..=3`). */
    count: u8,
}

impl Frame {
    fn empty() -> Self {
        Self {
            segments: [(0, 0); 3],
            count: 0,
        }
    }

    fn push(&mut self, lo: usize, hi: usize) {
        if lo > hi {
            return;
        }
        let n = self.count as usize;
        if n > 0 && self.segments[n - 1].1.saturating_add(1) == lo {
            self.segments[n - 1].1 = hi;
            return;
        }
        debug_assert!(n < 3, "frame exclusion produces at most three segments");
        self.segments[n] = (lo, hi);
        self.count += 1;
    }

    pub(crate) fn segments(&self) -> &[(usize, usize)] {
        &self.segments[..self.count as usize]
    }

    /** Single contiguous inclusive range, or `None` when empty or split by `EXCLUDE`. */
    pub(crate) fn range(&self) -> Option<(usize, usize)> {
        (self.count == 1).then_some(self.segments[0])
    }

    /** Total number of rows in the frame across all segments. */
    pub(crate) fn len(&self) -> usize {
        self.segments().iter().map(|&(lo, hi)| hi - lo + 1).sum()
    }

    pub(crate) fn positions(&self) -> impl DoubleEndedIterator<Item = usize> + '_ {
        self.segments().iter().flat_map(|&(lo, hi)| lo..=hi)
    }

    // `first`/`last`/`nth` are the O(1) navigation primitives the
    // `first_value`/`last_value`/`nth_value` kinds read via `super::navigation::value_fn`;
    // each reads `segments()` (at most three flanks) rather than walking `positions()`.

    pub(crate) fn first(&self) -> Option<usize> {
        self.segments().first().map(|&(lo, _)| lo)
    }

    pub(crate) fn last(&self) -> Option<usize> {
        self.segments().last().map(|&(_, hi)| hi)
    }

    pub(crate) fn nth(&self, mut n: usize) -> Option<usize> {
        for &(lo, hi) in self.segments() {
            let seg_len = hi - lo + 1;
            if n < seg_len {
                return Some(lo + n);
            }
            n -= seg_len;
        }
        None
    }

    /** Whether an ordered partition position belongs to this frame, in O(1). */
    pub(crate) fn contains(&self, position: usize) -> bool {
        self.segments()
            .iter()
            .any(|&(lo, hi)| (lo..=hi).contains(&position))
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.count == 0
    }
}

/**
 * Whether a bound is an `<expr> PRECEDING`/`FOLLOWING` offset (as opposed to
 * `UNBOUNDED …`/`CURRENT ROW`). Used to scope the RANGE single-ORDER-BY-term assertion.
 */
fn has_offset_bound(b: &ResolvedBound) -> bool {
    matches!(b, ResolvedBound::Preceding(_) | ResolvedBound::Following(_))
}

pub(crate) fn frame_positions(
    part: &Partition,
    c: usize,
    frame: &ResolvedFrame,
    order_by: &[SortKey],
) -> Frame {
    let len = part.len();
    if len == 0 {
        return Frame::empty();
    }

    let desc = order_by.first().map(|k| k.desc).unwrap_or(false);

    // A RANGE frame with an `<expr>` offset bound (`PRECEDING`/`FOLLOWING`) requires
    // EXACTLY one ORDER BY term (spec §2.2.2 — the band is measured against that single
    // value); the planner enforces this. Assert in debug so a planner regression surfaces
    // at its cause here, not as a subtly-wrong bound far downstream. (RANGE with only
    // UNBOUNDED/CURRENT ROW bounds uses peer semantics and needs no such restriction.)
    debug_assert!(
        frame.units != FrameUnits::Range
            || !(has_offset_bound(&frame.start) || has_offset_bound(&frame.end))
            || order_by.len() == 1,
        "RANGE offset frame requires exactly one ORDER BY term, got {}",
        order_by.len(),
    );

    let start = resolve_start(part, c, frame, desc);
    let end = resolve_end(part, c, frame, desc);

    let range = match (start, end) {
        (Some(s), Some(e)) => {
            // Intersect the raw signed boundaries with [0, len-1]; empty if disjoint.
            let lo = s.max(0);
            let hi = e.min(len as i64 - 1);
            if lo > hi {
                None
            } else {
                Some((lo as usize, hi as usize))
            }
        }
        _ => None,
    };

    let mut out = Frame::empty();
    let Some((lo, hi)) = range else {
        return out;
    };
    match frame.exclude {
        FrameExclude::NoOthers => out.push(lo, hi),
        FrameExclude::CurrentRow => {
            if c < lo || c > hi {
                out.push(lo, hi);
            } else {
                if c > lo {
                    out.push(lo, c - 1);
                }
                if c < hi {
                    out.push(c + 1, hi);
                }
            }
        }
        FrameExclude::Group => {
            let (g_lo, g_hi) = part.peer_bounds(c);
            if g_lo > lo {
                out.push(lo, (g_lo - 1).min(hi));
            }
            if g_hi <= hi {
                out.push(g_hi.max(lo), hi);
            }
        }
        FrameExclude::Ties => {
            let (g_lo, g_hi) = part.peer_bounds(c);
            if g_lo > lo {
                out.push(lo, (g_lo - 1).min(hi));
            }
            if c >= lo && c <= hi {
                out.push(c, c);
            }
            if g_hi <= hi {
                out.push(g_hi.max(lo), hi);
            }
        }
    }
    out
}

/**
 * The raw signed ordered position of the START boundary, or `None` when the boundary
 * reports "no such row" (an empty frame from this side).
 */
fn resolve_start(part: &Partition, c: usize, frame: &ResolvedFrame, desc: bool) -> Option<i64> {
    match &frame.start {
        ResolvedBound::UnboundedPreceding => Some(0),
        // Degenerate (the planner forbids it as a start bound); treat as the last row.
        ResolvedBound::UnboundedFollowing => Some(part.len() as i64 - 1),
        ResolvedBound::CurrentRow => Some(match frame.units {
            FrameUnits::Rows => c as i64,
            FrameUnits::Range | FrameUnits::Groups => part.peer_bounds(c).0 as i64,
        }),
        ResolvedBound::Preceding(e) => start_offset(part, c, frame.units, e, false, desc),
        ResolvedBound::Following(e) => start_offset(part, c, frame.units, e, true, desc),
    }
}

/** The raw signed ordered position of the END boundary, or `None` for an empty frame. */
fn resolve_end(part: &Partition, c: usize, frame: &ResolvedFrame, desc: bool) -> Option<i64> {
    match &frame.end {
        ResolvedBound::UnboundedFollowing => Some(part.len() as i64 - 1),
        // Degenerate (the planner forbids it as an end bound); treat as the first row.
        ResolvedBound::UnboundedPreceding => Some(0),
        ResolvedBound::CurrentRow => Some(match frame.units {
            FrameUnits::Rows => c as i64,
            FrameUnits::Range | FrameUnits::Groups => part.peer_bounds(c).1 as i64 - 1,
        }),
        ResolvedBound::Preceding(e) => end_offset(part, c, frame.units, e, false, desc),
        ResolvedBound::Following(e) => end_offset(part, c, frame.units, e, true, desc),
    }
}

/**
 * A START `<expr> PRECEDING`/`FOLLOWING` boundary. `following` selects the sign of the
 * offset (`FOLLOWING` = +, `PRECEDING` = -).
 *
 * # Returns
 *
 * The raw signed start position (it may fall outside `[0, len)`), or `None` for an
 * empty frame: a `GROUPS` start past the last peer group, or a `RANGE` band with no
 * in-band row.
 */
fn start_offset(
    part: &Partition,
    c: usize,
    units: FrameUnits,
    e: &Value,
    following: bool,
    desc: bool,
) -> Option<i64> {
    match units {
        FrameUnits::Rows => {
            let off = signed_rows(e, following);
            // Saturating: a huge FOLLOWING (or PRECEDING) offset must clamp at the frame's
            // [0, len-1] intersection, never overflow (panics under overflow-checks).
            Some((c as i64).saturating_add(off))
        }
        FrameUnits::Groups => {
            let off = signed_rows(e, following);
            let g = (part.group_index(c) as i64).saturating_add(off);
            // Start past the last group ⇒ empty. Underflow ⇒ first group (clamp low).
            if g > part.num_groups() as i64 - 1 {
                return None;
            }
            let g = g.max(0) as usize;
            Some(part.group_bounds(g).0 as i64)
        }
        FrameUnits::Range => range_bound(part, c, e, following, desc, /* is_start */ true),
    }
}

/**
 * An END `<expr> PRECEDING`/`FOLLOWING` boundary; the mirror of [`start_offset`].
 *
 * # Returns
 *
 * The raw signed end position, or `None` for an empty frame: a `GROUPS` end before the
 * first peer group, or a `RANGE` band with no in-band row.
 */
fn end_offset(
    part: &Partition,
    c: usize,
    units: FrameUnits,
    e: &Value,
    following: bool,
    desc: bool,
) -> Option<i64> {
    match units {
        FrameUnits::Rows => {
            let off = signed_rows(e, following);
            // Saturating: see `start_offset` — clamp a huge offset, never overflow.
            Some((c as i64).saturating_add(off))
        }
        FrameUnits::Groups => {
            let off = signed_rows(e, following);
            let g = (part.group_index(c) as i64).saturating_add(off);
            // End before the first group ⇒ empty. Overflow ⇒ last group (clamp high).
            if g < 0 {
                return None;
            }
            let g = g.min(part.num_groups() as i64 - 1) as usize;
            Some(part.group_bounds(g).1 as i64 - 1)
        }
        FrameUnits::Range => range_bound(part, c, e, following, desc, /* is_start */ false),
    }
}

/** Exact numeric value of the first `ORDER BY` key for `RANGE` frame bounds. */
#[derive(Debug, Clone, Copy)]
pub(super) enum RangeValue {
    Int(i128),
    Float(f64),
}

/** Precomputed threshold test for one side of a `RANGE` offset band. */
#[derive(Debug, Clone, Copy)]
enum RangeBand {
    Int { bound: i128, want_ge: bool },
    Float { bound: f64, want_ge: bool },
    All(bool),
}

impl RangeBand {
    fn new(xc: RangeValue, e: &Value, following: bool, desc: bool, is_start: bool) -> Self {
        // Exact IEEE-754 power of two: 2^127. Every finite `f < TWO_POW_127` satisfies
        // `f.ceil() <= 2^127 - 2^74 < i128::MAX`, so casting to `i128` never saturates.
        const TWO_POW_127: f64 = f64::from_bits(0x47E0_0000_0000_0000);
        let want_ge = desc != is_start;
        let add = desc != following;
        match xc {
            RangeValue::Int(xc_int) => {
                let delta = match e {
                    Value::Int64(i) if *i >= 0 => Some(i128::from(*i)),
                    Value::UInt64(u) => Some(i128::from(*u)),
                    Value::Float64(f) if f.is_finite() && *f >= 0.0 => {
                        let rounded = if add == want_ge { f.ceil() } else { f.floor() };
                        (rounded < TWO_POW_127).then_some(rounded as i128)
                    }
                    _ => Some(0),
                };
                match delta.and_then(|d| {
                    if add {
                        xc_int.checked_add(d)
                    } else {
                        xc_int.checked_sub(d)
                    }
                }) {
                    Some(bound) => Self::Int { bound, want_ge },
                    // Overflow past +∞ allows only `<=`; underflow past -∞ allows only `>=`.
                    None => Self::All(add != want_ge),
                }
            }
            RangeValue::Float(xc_f) => {
                let delta = numeric_f64(e).unwrap_or(0.0);
                let bound = if add { xc_f + delta } else { xc_f - delta };
                Self::Float { bound, want_ge }
            }
        }
    }

    #[inline]
    fn contains(self, xi: RangeValue) -> bool {
        match (self, xi) {
            (Self::All(v), _) => v,
            (Self::Int { bound, want_ge }, RangeValue::Int(x)) => {
                if want_ge {
                    x >= bound
                } else {
                    x <= bound
                }
            }
            (Self::Float { bound, want_ge }, RangeValue::Float(x)) => {
                if want_ge {
                    x >= bound
                } else {
                    x <= bound
                }
            }
            (Self::Int { bound, want_ge }, RangeValue::Float(x)) => {
                let bound = bound as f64;
                if want_ge { x >= bound } else { x <= bound }
            }
            (Self::Float { bound, want_ge }, RangeValue::Int(x)) => {
                let x = x as f64;
                if want_ge { x >= bound } else { x <= bound }
            }
        }
    }
}

/**
 * Exact non-negative `i128` floor of a `RANGE <offset> PRECEDING AND CURRENT ROW` offset
 * for integer ordering keys (`lower >= value - floor(offset)` / `lower <= value + floor(offset)`).
 */
pub(super) fn preceding_offset_i128(offset: &Value) -> Option<i128> {
    const TWO_POW_127: f64 = f64::from_bits(0x47E0_0000_0000_0000);
    match offset {
        Value::Int64(n) if *n >= 0 => Some(i128::from(*n)),
        Value::UInt64(u) => Some(i128::from(*u)),
        Value::Float64(f) if f.is_finite() && *f >= 0.0 => {
            let floored = f.floor();
            (floored < TWO_POW_127).then_some(floored as i128)
        }
        _ => None,
    }
}

fn range_bound(
    part: &Partition,
    c: usize,
    e: &Value,
    following: bool,
    desc: bool,
    is_start: bool,
) -> Option<i64> {
    let xc = match range_at(part, c) {
        Some(x) => x,
        // Non-numeric (or absent) current value ⇒ peer semantics.
        None => {
            let (lo, hi) = part.peer_bounds(c);
            return Some(if is_start { lo as i64 } else { hi as i64 - 1 });
        }
    };
    let band = RangeBand::new(xc, e, following, desc, is_start);

    // Locate the contiguous numeric run `[num_lo, num_hi)` that contains `c`. "Is numeric"
    // is a true-suffix over `[0, c]` (so its first true is `num_lo`) and a true-prefix over
    // `[c, len)` (so its first false is `num_hi`); both hold because the numeric values are
    // one contiguous block and `c` itself is numeric ⇒ `num_lo <= c < num_hi` (never empty).
    let len = part.len();
    let num_lo = first_true(0, c + 1, |p| range_at(part, p).is_some());
    let num_hi = first_true(c, len, |p| range_at(part, p).is_none());

    // The search is load-bearing on numerics being EXACTLY the contiguous run
    // `[num_lo, num_hi)` — a property established UPSTREAM by `Partition::new`'s sort under
    // the key type's order (NULL and NaN at the ends), not here. Assert it in debug so a
    // future break in that cross-module invariant (a sort-comparator change, a key type
    // with values of no numeric reading inside its order) fails loudly at its cause instead
    // of silently producing a wrong frame. O(n), compiled out of release.
    debug_assert!(
        (0..len).all(|p| range_at(part, p).is_some() == (num_lo..num_hi).contains(&p)),
        "range_bound: numeric ORDER BY values must form the single contiguous run \
         [{num_lo}, {num_hi})",
    );

    // `band.contains` over `[num_lo, num_hi)` is partitioned (SUFFIX for START, PREFIX for END).
    // A non-numeric position is never in-band — matching the linear reference and keeping
    // this total even if the run somehow held one (it never does for a sorted partition).
    let in_band_at = |p: usize| range_at(part, p).is_some_and(|xi| band.contains(xi));
    if is_start {
        // First in-band position; `num_hi` (none in-band) ⇒ empty from this side.
        let p = first_true(num_lo, num_hi, in_band_at);
        (p < num_hi).then_some(p as i64)
    } else {
        // Last in-band position = one before the first non-in-band; `num_lo` ⇒ none in-band.
        let q = first_true(num_lo, num_hi, |p| !in_band_at(p));
        (q > num_lo).then_some(q as i64 - 1)
    }
}

/**
 * The numeric value of the FIRST `ORDER BY` key at ordered position `p`, or `None` when
 * it has none (NULL or NaN, see [`range_value`]). The RANGE band is measured against this.
 */
fn range_at(part: &Partition, p: usize) -> Option<RangeValue> {
    part.range_order(p)
}

pub(super) fn range_key(value: &BlockKey) -> Option<RangeValue> {
    match value {
        BlockKey::Signed(value) => Some(RangeValue::Int(i128::from(*value))),
        BlockKey::Unsigned(value) => Some(RangeValue::Int(i128::from(*value))),
        BlockKey::Float(bits) => {
            let value = f64::from_bits(*bits);
            (!value.is_nan()).then_some(RangeValue::Float(value))
        }
        BlockKey::Value(value) => range_value(value),
        BlockKey::Null | BlockKey::String(_) | BlockKey::SortKey(_) => None,
    }
}

fn range_value(v: &Value) -> Option<RangeValue> {
    match v {
        Value::Int64(i) => Some(RangeValue::Int(i128::from(*i))),
        Value::UInt64(u) => Some(RangeValue::Int(i128::from(*u))),
        Value::Int128(_) => v.as_i128().map(RangeValue::Int),
        Value::UInt128(_) => v.as_u128().map(|u| {
            i128::try_from(u).map_or_else(|_| RangeValue::Float(u as f64), RangeValue::Int)
        }),
        Value::Float64(r) if !r.is_nan() => Some(RangeValue::Float(*r)),
        _ => None,
    }
}

/**
 * The first index in `[lo, hi)` for which `pred` is true, or `hi` if none is — the
 * standard binary "partition point" over an index range whose predicate is monotonic
 * (all-false then all-true). O(ln(hi − lo)) probes; `lo == hi` returns `lo`.
 */
fn first_true(lo: usize, hi: usize, pred: impl Fn(usize) -> bool) -> usize {
    let (mut lo, mut hi) = (lo, hi);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if pred(mid) {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    lo
}

/**
 * The LINEAR reference for [`range_bound`] — an O(n) full-partition scan of the same band
 * rule, kept ONLY as the equivalence oracle. The
 * `range_bound_binary_search_matches_linear_scan` test asserts the shipping binary-search
 * [`range_bound`] returns byte-identical `Option<i64>` to this over an exhaustive matrix,
 * so any divergence fails the build. Not compiled outside tests.
 */
#[cfg(test)]
fn range_bound_linear(
    part: &Partition,
    c: usize,
    e: &Value,
    following: bool,
    desc: bool,
    is_start: bool,
) -> Option<i64> {
    let xc = match part.range_order(c) {
        Some(x) => x,
        None => {
            let (lo, hi) = part.peer_bounds(c);
            return Some(if is_start { lo as i64 } else { hi as i64 - 1 });
        }
    };
    let band = RangeBand::new(xc, e, following, desc, is_start);

    if is_start {
        for p in 0..part.len() {
            if let Some(xi) = part.range_order(p)
                && band.contains(xi)
            {
                return Some(p as i64);
            }
        }
        None
    } else {
        let mut found = None;
        for p in 0..part.len() {
            if let Some(xi) = part.range_order(p)
                && band.contains(xi)
            {
                found = Some(p as i64);
            }
        }
        found
    }
}

/**
 * A `ROWS`/`GROUPS` offset as a signed count (`FOLLOWING` positive). The value has been
 * validated a non-negative `Int64` by the shell; this reads it back defensively. A float
 * is converted with `as i64`, which truncates toward zero WITHIN range and SATURATES to the
 * i64 extreme for a huge magnitude (so `1e19` reads as `i64::MAX`); a non-numeric value
 * reads as 0. The negation SATURATES so a `PRECEDING` offset near `i64::MAX` cannot
 * overflow — every caller feeds the result into `saturating_add`, and an offset past the
 * partition length then clamps at the frame's `[0, len-1]` intersection.
 */
fn signed_rows(e: &Value, following: bool) -> i64 {
    let n = match e {
        Value::Int64(i) => *i,
        Value::UInt64(u) => i64::try_from(*u).unwrap_or(i64::MAX),
        Value::Float64(r) => *r as i64,
        _ => 0,
    };
    if following { n } else { n.saturating_neg() }
}

/**
 * The numeric value of `v` as `f64` for a `RANGE` band: a 64-bit integer or a float,
 * else `None` (NULL, NaN, a string, ...). NaN has no place on the number line — no band
 * holds it — and it sorts after (or before) every number, so reading it as non-numeric
 * keeps the numeric run contiguous and NaN rows frame by peer group.
 */
fn numeric_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Int64(i) => Some(*i as f64),
        Value::UInt64(u) => Some(*u as f64),
        Value::Float64(r) if !r.is_nan() => Some(*r),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_types::Collation;

    /** A single BINARY `Nullable(Int64)` `ORDER BY` key (asc or desc); the `expr` is a placeholder. */
    fn key(desc: bool) -> SortKey {
        typed_key(coordinator_types::DataType::Int64, desc)
    }

    /** A single BINARY `Nullable(ty)` `ORDER BY` key (asc or desc). */
    fn typed_key(ty: coordinator_types::DataType, desc: bool) -> SortKey {
        SortKey {
            expr: coordinator_expr::EvalExpr::Column(0),
            ty: ty.make_nullable(),
            desc,
            nulls_first: None,
            collation: Collation::Binary,
        }
    }

    /**
     * Build a partition whose ordered rows carry the given single INTEGER order key
     * each (already in window order). Input index == ordered position for simplicity.
     */
    fn part_int(keys: &[i64]) -> Partition {
        let rows: Vec<(usize, Vec<Value>)> = keys
            .iter()
            .enumerate()
            .map(|(i, &k)| (i, vec![Value::Int64(k)]))
            .collect();
        Partition::new(rows, std::slice::from_ref(&key(false)))
    }

    /** Build a partition with a single TEXT order key each, matching sorted window order. */
    fn part_text(keys: &[&str]) -> Partition {
        let rows: Vec<(usize, Vec<Value>)> = keys
            .iter()
            .enumerate()
            .map(|(i, k)| (i, vec![Value::string(k)]))
            .collect();
        let text_key = SortKey {
            ty: coordinator_types::DataType::String,
            ..key(false)
        };
        Partition::new(rows, std::slice::from_ref(&text_key))
    }

    /**
     * Build a partition from arbitrary single order-key values under one `Nullable(Int64)`
     * key (asc/desc). `Partition::new` sorts them into window order exactly as the operator
     * would, so the numeric values land in the contiguous run `range_bound` relies on — the
     * realistic shape the equivalence test must cover.
     */
    fn part_vals(vals: &[Value], desc: bool) -> Partition {
        part_typed(vals, coordinator_types::DataType::Int64, desc)
    }

    /** [`part_vals`] under a `Nullable(ty)` key. */
    fn part_typed(vals: &[Value], ty: coordinator_types::DataType, desc: bool) -> Partition {
        let rows: Vec<(usize, Vec<Value>)> = vals
            .iter()
            .cloned()
            .enumerate()
            .map(|(i, v)| (i, vec![v]))
            .collect();
        Partition::new(rows, std::slice::from_ref(&typed_key(ty, desc)))
    }

    /** Shorthand constructor for a [`ResolvedFrame`]. */
    fn f(units: FrameUnits, start: ResolvedBound, end: ResolvedBound) -> ResolvedFrame {
        ResolvedFrame {
            units,
            start,
            end,
            exclude: FrameExclude::NoOthers,
        }
    }

    /**
     * Every row's frame under `frame`, as position lists in window order (one per row) —
     * the shape most tests assert against.
     */
    fn frames(p: &Partition, frame: &ResolvedFrame, keys: &[SortKey]) -> Vec<Vec<usize>> {
        (0..p.len())
            .map(|c| frame_positions(p, c, frame, keys).positions().collect())
            .collect()
    }

    /** Concatenate the frame's positions (as labels) with '.', like `group_concat`. */
    fn gc(labels: &[&str], part: &Partition, c: usize, frame: &ResolvedFrame) -> String {
        frame_positions(part, c, frame, std::slice::from_ref(&key(false)))
            .positions()
            .map(|p| labels[part.input_index(p)])
            .collect::<Vec<_>>()
            .join(".")
    }

    // t1 ORDER BY c ⇒ ordered labels A,D,G (c='one'), C,F ('three'), B,E ('two').
    // Model c as the group key: one=0, three=1, two=2 (their sorted order).
    /** The spec's `t1` ordered by `c`: the partition plus each row's label. */
    fn t1_by_c() -> (Partition, Vec<&'static str>) {
        (
            part_int(&[0, 0, 0, 1, 1, 2, 2]),
            vec!["A", "D", "G", "C", "F", "B", "E"],
        )
    }

    #[test]
    fn rows_current_to_unbounded_following_matches_spec() {
        let (p, l) = t1_by_c(); // ordered labels A,D,G,C,F,B,E
        let frame = f(
            FrameUnits::Rows,
            ResolvedBound::CurrentRow,
            ResolvedBound::UnboundedFollowing,
        );
        let got: Vec<String> = (0..p.len()).map(|c| gc(&l, &p, c, &frame)).collect();
        assert_eq!(
            got,
            vec![
                "A.D.G.C.F.B.E",
                "D.G.C.F.B.E",
                "G.C.F.B.E",
                "C.F.B.E",
                "F.B.E",
                "B.E",
                "E"
            ]
        );
    }

    #[test]
    fn rows_sliding_one_preceding_one_following_matches_spec() {
        let p = part_int(&[1, 2, 3, 4, 5, 6, 7]); // unique keys ⇒ each row its own peer group
        let l = vec!["A", "B", "C", "D", "E", "F", "G"];
        let frame = f(
            FrameUnits::Rows,
            ResolvedBound::Preceding(Value::Int64(1)),
            ResolvedBound::Following(Value::Int64(1)),
        );
        let got: Vec<String> = (0..p.len()).map(|c| gc(&l, &p, c, &frame)).collect();
        assert_eq!(
            got,
            vec!["A.B", "A.B.C", "B.C.D", "C.D.E", "D.E.F", "E.F.G", "F.G"]
        );
    }

    #[test]
    fn rows_following_only_is_empty_past_partition_end() {
        let p = part_int(&[0, 1, 2, 3, 4]);
        let frame = f(
            FrameUnits::Rows,
            ResolvedBound::Following(Value::Int64(1)),
            ResolvedBound::Following(Value::Int64(2)),
        );
        let got = frames(&p, &frame, &[key(false)]);
        assert_eq!(
            got,
            vec![
                vec![1, 2],
                vec![2, 3],
                vec![3, 4],
                vec![4],
                Vec::<usize>::new()
            ]
        );
    }

    #[test]
    fn rows_preceding_only_is_empty_before_partition_start() {
        let p = part_int(&[0, 1, 2, 3, 4]);
        let frame = f(
            FrameUnits::Rows,
            ResolvedBound::Preceding(Value::Int64(2)),
            ResolvedBound::Preceding(Value::Int64(1)),
        );
        let got = frames(&p, &frame, &[key(false)]);
        // c=0: end=-1 ⇒ empty. c=1: [.. 0]. c=2:[0,1]. c=3:[1,2]. c=4:[2,3].
        assert_eq!(
            got,
            vec![
                Vec::<usize>::new(),
                vec![0],
                vec![0, 1],
                vec![1, 2],
                vec![2, 3]
            ]
        );
    }

    // ---- RANGE ----
    #[test]
    fn range_default_current_row_includes_peers() {
        // keys 5,10,20,20,30 asc; RANGE UNBOUNDED PRECEDING .. CURRENT ROW.
        let p = part_int(&[5, 10, 20, 20, 30]);
        let frame = f(
            FrameUnits::Range,
            ResolvedBound::UnboundedPreceding,
            ResolvedBound::CurrentRow,
        );
        let got = frames(&p, &frame, &[key(false)]);
        assert_eq!(
            got,
            vec![
                vec![0],
                vec![0, 1],
                vec![0, 1, 2, 3],
                vec![0, 1, 2, 3],
                vec![0, 1, 2, 3, 4]
            ]
        );
    }

    #[test]
    fn range_numeric_band_one_preceding_one_following() {
        let p = part_int(&[1, 2, 3, 10]);
        let frame = f(
            FrameUnits::Range,
            ResolvedBound::Preceding(Value::Int64(1)),
            ResolvedBound::Following(Value::Int64(1)),
        );
        let got = frames(&p, &frame, &[key(false)]);
        assert_eq!(got, vec![vec![0, 1], vec![0, 1, 2], vec![1, 2], vec![3]]);
    }

    #[test]
    fn range_desc_band() {
        // DESC: keys descend in window order. 30,20,20,10,5. RANGE 1 PRECEDING .. 1 FOLLOWING.
        let rows: Vec<(usize, Vec<Value>)> = [30, 20, 20, 10, 5]
            .iter()
            .enumerate()
            .map(|(i, &k)| (i, vec![Value::Int64(k)]))
            .collect();
        let p = Partition::new(rows, &[key(true)]);
        let frame = f(
            FrameUnits::Range,
            ResolvedBound::Preceding(Value::Int64(1)),
            ResolvedBound::Following(Value::Int64(1)),
        );
        // c at v=20 (pos1,2): band [19,21] ⇒ the two 20s. c at v=30 (pos0): band[29,31] ⇒ pos0.
        let got = frames(&p, &frame, &[key(true)]);
        assert_eq!(got, vec![vec![0], vec![1, 2], vec![1, 2], vec![3], vec![4]]);
    }

    #[test]
    fn range_non_numeric_current_value_uses_peers() {
        // TEXT order values ⇒ non-numeric ⇒ RANGE offset behaves as CURRENT ROW (peers).
        let p = part_text(&["a", "b", "b", "c"]);
        let frame = f(
            FrameUnits::Range,
            ResolvedBound::UnboundedPreceding,
            ResolvedBound::Following(Value::Int64(1)),
        );
        // end bound Following(1) with non-numeric Xc ⇒ last peer. For the two 'b' (pos1,2): end=2.
        let got = frames(&p, &frame, &[key(false)]);
        assert_eq!(
            got,
            vec![vec![0], vec![0, 1, 2], vec![0, 1, 2], vec![0, 1, 2, 3]]
        );
    }

    #[test]
    fn range_bound_binary_search_matches_linear_scan() {
        // The binary-search `range_bound` MUST return byte-identical `Option<i64>` to the
        // linear reference `range_bound_linear` over an exhaustive matrix of shapes ×
        // ASC/DESC × is_start × following × offsets. This IS the proof the O(log n) rewrite
        // is correctness-preserving — perturb the search and it goes red. Mirrors
        // `navigation_helpers_match_positions`.
        //
        // Each partition is built through `Partition::new`, so its numeric values form the
        // contiguous run the search relies on; the shapes cover all-numeric ascending &
        // descending (with duplicates/peers), NULL and NaN bracketing the run (and mixed with
        // numbers before sorting), a non-numeric current value (peer path), and empty &
        // single-row partitions, over an integer and a float key. The offsets make the band
        // threshold land before / inside / after the numeric run.
        use Value::{Float64 as F, Int64 as Int, Null};
        use coordinator_types::DataType;
        let cases: Vec<(DataType, Vec<Value>, bool)> = vec![
            (DataType::Int64, vec![], false),       // empty: no c to test
            (DataType::Int64, vec![Int(7)], false), // single numeric
            (DataType::Int64, vec![Null], false),   // single non-numeric (peer)
            (DataType::Int64, vec![Null], true),    // single non-numeric, desc
            (
                DataType::Int64,
                vec![Int(1), Int(2), Int(3), Int(10)],
                false,
            ), // strictly ascending
            (
                DataType::Int64,
                vec![Int(1), Int(1), Int(2), Int(2), Int(2), Int(3), Int(5)],
                false,
            ), // dups/peers
            (
                DataType::Int64,
                vec![Int(30), Int(20), Int(20), Int(10), Int(5)],
                true,
            ), // descending peers
            (
                DataType::Int64,
                vec![Null, Int(1), Int(2), Int(3), Null],
                false,
            ), // NULLs after the run
            (
                DataType::Int64,
                vec![Int(0), Null, Int(9), Int(0), Null],
                false,
            ), // NULLs mixed in pre-sort
            (DataType::Int64, vec![Int(5), Int(6), Null], true), // desc: NULL last
            (DataType::Int64, vec![Null, Null], false), // all non-numeric
            (
                DataType::Int64,
                vec![Int(9007199254740993), Int(9007199254740994)],
                false,
            ), // 2^53+1,+2 (a tie)
            (
                DataType::Int64,
                vec![Int(9007199254740995), Int(9007199254740996)],
                false,
            ), // 2^53+3,+4 (a tie)
            (
                DataType::Int64,
                vec![Int(i64::MAX - 1), Int(i64::MAX)],
                false,
            ), // extreme magnitude
            (
                DataType::Int64,
                vec![Int(9007199254740996), Int(9007199254740993)],
                true,
            ), // desc past 2^53
            (
                DataType::Float64,
                vec![F(1.5), F(2.0), F(2.5), F(3.0)],
                false,
            ), // fractional values
            (DataType::Float64, vec![F(2.5), F(1.5), F(1.5), Null], true), // desc peers, NULL last
            // `9007199254740992.5` is not f64-representable and stores as `2^53`, so the run
            // is `[2^53, 2^53 + 2]`: still monotonic, the partition-point premise holds.
            (
                DataType::Float64,
                vec![F(9007199254740992.5), F(9007199254740994.0)],
                false,
            ),
            (
                DataType::Float64,
                vec![F(f64::NAN), F(1.0), Null, F(0.5)],
                false,
            ), // NaN beside the run
            (
                DataType::Float64,
                vec![F(f64::NAN), F(1.0), Null, F(0.5)],
                true,
            ),
            (DataType::Float64, vec![F(f64::NAN), F(f64::NAN)], false), // NaN peers
        ];
        // Non-negative offsets (as the shell validates them): 0 lands the threshold on `Xc`;
        // the 2^53 offset drives the band arithmetic through the lossy regime too.
        let offsets = [
            Int(0),
            Int(1),
            Int(2),
            Int(100),
            F(1.5),
            Int(9007199254740992),
        ];
        for (ty, vals, desc) in &cases {
            let part = part_typed(vals, ty.clone(), *desc);
            for c in 0..part.len() {
                for off in &offsets {
                    for following in [false, true] {
                        for is_start in [false, true] {
                            let got = range_bound(&part, c, off, following, *desc, is_start);
                            let want =
                                range_bound_linear(&part, c, off, following, *desc, is_start);
                            assert_eq!(
                                got, want,
                                "vals={vals:?} desc={desc} c={c} off={off:?} \
                                 following={following} is_start={is_start}",
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn range_bound_correct_at_scale() {
        // A few-thousand-row single ascending partition exercised through `range_bound` for a
        // `1 PRECEDING .. 1 FOLLOWING` band. This checks CORRECTNESS at scale — the bounds
        // stay exact (against the closed form for unique keys) and agree with the linear
        // oracle on a large run, not just toys. It does NOT assert timing/complexity, so it
        // would stay green under an O(n) regression; the sub-quadratic guarantee rests on the
        // binary-search code + the exhaustive equivalence oracle above, not this test.
        let n = 4000usize;
        let vals: Vec<Value> = (0..n as i64).map(Value::Int64).collect();
        let part = part_vals(&vals, false);
        let one = Value::Int64(1);
        for &c in &[0usize, 1, 2, 1000, n / 2, n - 2, n - 1] {
            // START = 1 PRECEDING (threshold Xc−1): first xi ≥ c−1 ⇒ position max(c−1, 0).
            let start = range_bound(
                &part, c, &one, /* following */ false, false, /* is_start */ true,
            );
            assert_eq!(start, Some(c.saturating_sub(1) as i64), "start c={c}");
            assert_eq!(
                start,
                range_bound_linear(&part, c, &one, false, false, true)
            );
            // END = 1 FOLLOWING (threshold Xc+1): last xi ≤ c+1 ⇒ position min(c+1, n−1).
            let end = range_bound(
                &part, c, &one, /* following */ true, false, /* is_start */ false,
            );
            assert_eq!(end, Some((c + 1).min(n - 1) as i64), "end c={c}");
            assert_eq!(end, range_bound_linear(&part, c, &one, true, false, false));
        }
    }

    // ---- GROUPS offset ----
    #[test]
    fn groups_preceding_following_counts_peer_groups() {
        // keys grouped: [0,0,1,2,2] ⇒ groups (0,2)(2,3)(3,5).
        let p = part_int(&[0, 0, 1, 2, 2]);
        let frame = f(
            FrameUnits::Groups,
            ResolvedBound::Preceding(Value::Int64(1)),
            ResolvedBound::Following(Value::Int64(1)),
        );
        let got = frames(&p, &frame, &[key(false)]);
        // c in group0(pos0,1): groups 0..1 ⇒ [0,2]. c in group1(pos2): groups 0..2 ⇒ [0,4].
        // c in group2(pos3,4): groups 1..2 ⇒ [2,4].
        assert_eq!(
            got,
            vec![
                vec![0, 1, 2],
                vec![0, 1, 2],
                vec![0, 1, 2, 3, 4],
                vec![2, 3, 4],
                vec![2, 3, 4]
            ]
        );
    }

    // ---- overflow safety: a huge offset must clamp, never overflow `c + off` ----
    // Under the default dev/test profile overflow-checks are on, so an unchecked add would
    // PANIC; in release it would wrap to a negative and silently widen the frame. These pin
    // the saturating boundary arithmetic at both the ROWS and GROUPS sites.

    #[test]
    fn rows_huge_following_offset_saturates_not_panics() {
        // ROWS BETWEEN CURRENT ROW AND i64::MAX FOLLOWING: clamps to the partition end.
        // c=1 exercises `1 + i64::MAX`, which overflows without saturation.
        let p = part_int(&[1, 2]);
        let frame = f(
            FrameUnits::Rows,
            ResolvedBound::CurrentRow,
            ResolvedBound::Following(Value::Int64(i64::MAX)),
        );
        let got = frames(&p, &frame, &[key(false)]);
        assert_eq!(got, vec![vec![0, 1], vec![1]]);
    }

    #[test]
    fn groups_huge_following_offset_saturates_not_panics() {
        // GROUPS variant: `group_index(c) + i64::MAX` must saturate then clamp to the last
        // group. Unique keys ⇒ each row is its own peer group.
        let p = part_int(&[1, 2]);
        let frame = f(
            FrameUnits::Groups,
            ResolvedBound::CurrentRow,
            ResolvedBound::Following(Value::Int64(i64::MAX)),
        );
        let got = frames(&p, &frame, &[key(false)]);
        assert_eq!(got, vec![vec![0, 1], vec![1]]);
    }

    #[test]
    fn rows_huge_following_start_bound_saturates_not_panics() {
        // START-bound twin of `rows_huge_following_offset_saturates_not_panics`: a huge
        // FOLLOWING as the START bound routes through `start_offset`'s Rows arm, NOT
        // `end_offset`. At c=1 the start is `1 + i64::MAX`, which panics without saturation;
        // with it the start saturates to i64::MAX and the `[0, len-1]` intersection makes

        // is the guard the end-bound tests miss (they exercise only `end_offset`).
        let p = part_int(&[1, 2]);
        let frame = f(
            FrameUnits::Rows,
            ResolvedBound::Following(Value::Int64(i64::MAX)),
            ResolvedBound::UnboundedFollowing,
        );
        let got = frames(&p, &frame, &[key(false)]);
        assert_eq!(got, vec![Vec::<usize>::new(), Vec::<usize>::new()]);
    }

    #[test]
    fn groups_huge_following_start_bound_saturates_not_panics() {
        // GROUPS twin at the START bound: `group_index(c) + i64::MAX` saturates in
        // `start_offset`'s Groups arm; the saturated group is past the last group, so the
        // boundary reports "no such row" (None) and the frame is empty. At c=1 the
        // unsaturated add panics — the start_offset Groups guard the end-bound tests miss.
        let p = part_int(&[1, 2]);
        let frame = f(
            FrameUnits::Groups,
            ResolvedBound::Following(Value::Int64(i64::MAX)),
            ResolvedBound::UnboundedFollowing,
        );
        let got = frames(&p, &frame, &[key(false)]);
        assert_eq!(got, vec![Vec::<usize>::new(), Vec::<usize>::new()]);
    }

    #[test]
    fn rows_huge_preceding_offset_saturates_not_panics() {
        // i64::MAX PRECEDING clamps the start to the partition front (a running total). This
        // pins the clamp *direction* to [0, c], not saturation itself: for a validated
        // non-negative offset `signed_rows` yields `-i64::MAX` and `c + (-i64::MAX)` stay in
        // range, so it can't overflow either way — the FOLLOWING-start tests above guard the
        // saturating arithmetic; this one guards that PRECEDING clamps low rather than empty.
        let p = part_int(&[1, 2, 3]);
        let frame = f(
            FrameUnits::Rows,
            ResolvedBound::Preceding(Value::Int64(i64::MAX)),
            ResolvedBound::CurrentRow,
        );
        let got = frames(&p, &frame, &[key(false)]);
        assert_eq!(got, vec![vec![0], vec![0, 1], vec![0, 1, 2]]);
    }

    // ---- navigation helpers ----
    #[test]
    fn navigation_first_last_nth() {
        let p = part_int(&[10, 20, 30, 40, 50]);
        let frame = f(
            FrameUnits::Rows,
            ResolvedBound::UnboundedPreceding,
            ResolvedBound::CurrentRow,
        );
        let fr = frame_positions(&p, 3, &frame, &[key(false)]); // frame [0,3]
        assert_eq!(fr.first(), Some(0));
        assert_eq!(fr.positions().last(), Some(3));
        assert_eq!(fr.nth(2), Some(2)); // 0-based 3rd position
        assert_eq!(fr.nth(9), None);
        assert!(!fr.is_empty());
    }

    #[test]
    fn empty_frame_navigation_is_none() {
        let p = part_int(&[1, 2, 3]);
        let frame = f(
            FrameUnits::Rows,
            ResolvedBound::Following(Value::Int64(5)),
            ResolvedBound::Following(Value::Int64(9)),
        );
        let fr = frame_positions(&p, 0, &frame, &[key(false)]);
        assert!(fr.is_empty());
        assert_eq!(fr.first(), None);
        assert_eq!(fr.positions().last(), None);
        assert_eq!(fr.nth(0), None);
    }

    #[test]
    fn is_default_detects_default_frame_only() {
        use FrameUnits::{Range, Rows};
        use ResolvedBound::{CurrentRow, UnboundedFollowing, UnboundedPreceding};
        assert!(f(Range, UnboundedPreceding, CurrentRow).is_default());
        assert!(!f(Rows, UnboundedPreceding, CurrentRow).is_default());
        assert!(!f(Range, UnboundedPreceding, UnboundedFollowing).is_default());
    }

    #[test]
    fn range_int64_above_2_pow_53_and_nanosecond_timestamps_stay_exact() {
        // Keys above 2^53 (9_007_199_254_740_992) lose precision in f64; exact i128 bounds
        // keep distinct adjacent integers and nanosecond timestamps separate.
        let p = part_int(&[
            9_007_199_254_740_992,
            9_007_199_254_740_993,
            9_007_199_254_740_994,
        ]);
        let zero = f(
            FrameUnits::Range,
            ResolvedBound::Preceding(Value::Int64(0)),
            ResolvedBound::Following(Value::Int64(0)),
        );
        assert_eq!(
            frames(&p, &zero, &[key(false)]),
            vec![vec![0], vec![1], vec![2]]
        );

        let prec1 = f(
            FrameUnits::Range,
            ResolvedBound::Preceding(Value::Int64(1)),
            ResolvedBound::CurrentRow,
        );
        assert_eq!(
            frames(&p, &prec1, &[key(false)]),
            vec![vec![0], vec![0, 1], vec![1, 2]]
        );

        let sym1 = f(
            FrameUnits::Range,
            ResolvedBound::Preceding(Value::Int64(1)),
            ResolvedBound::Following(Value::Int64(1)),
        );
        assert_eq!(
            frames(&p, &sym1, &[key(false)]),
            vec![vec![0, 1], vec![0, 1, 2], vec![1, 2]]
        );

        // DateTime64(9)-scale timestamps (~1.7e18): 100 ns window must not collapse into f64 ULP.
        let ns = part_int(&[
            1_700_000_000_000_000_000,
            1_700_000_000_000_000_050,
            1_700_000_000_000_000_150,
        ]);
        let ns100 = f(
            FrameUnits::Range,
            ResolvedBound::Preceding(Value::Int64(100)),
            ResolvedBound::CurrentRow,
        );
        assert_eq!(
            frames(&ns, &ns100, &[key(false)]),
            vec![vec![0], vec![0, 1], vec![1, 2]]
        );

        // Fractional float offset over integer keys uses floor/ceil per bound direction.
        let ints = part_int(&[10, 11, 12, 13]);
        let frac = f(
            FrameUnits::Range,
            ResolvedBound::Following(Value::Float64(1.5)),
            ResolvedBound::Following(Value::Float64(2.5)),
        );
        assert_eq!(
            frames(&ints, &frac, &[key(false)]),
            vec![vec![2], vec![3], Vec::new(), Vec::new()]
        );
    }
}
