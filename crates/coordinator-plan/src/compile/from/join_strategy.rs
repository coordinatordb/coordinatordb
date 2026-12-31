/*!
 * Join strategy selection (Hash / ASOF / NestedLoop), equi-join and ASOF inequality key
 * extraction, join-side classification, and column register rebasing.
 */

use std::sync::Arc;

use coordinator_expr::EvalExpr;
use coordinator_types::{
    CastMode, Caster, Collation, ComparisonOp, DataType, Error, ErrorCode, Result, SupertypeMode,
    least_supertype,
};

use crate::plan::{JoinStrategy, JoinType};

use super::pushdown::uncorrelated_pushable_subquery;

pub(super) struct JoinRanges {
    pub(super) left: std::ops::Range<usize>,

    pub(super) right: std::ops::Range<usize>,
}

impl JoinRanges {
    /** The two windows for a join whose combined row starts at `base_offset`. */
    pub(super) fn new(base_offset: usize, left_width: usize, right_width: usize) -> Self {
        let left = base_offset..base_offset + left_width;
        let right = left.end..left.end + right_width;
        JoinRanges { left, right }
    }
}

/**
 * Which side of the join an `on` operand reads. Only a single-sided operand can be a
 * hash key: `LeftOnly` is probed against the standalone left row, `RightOnly` (after
 * rebasing) against the standalone right row.
 */
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum KeySide {
    /** ≥1 column, ALL within the left range (and nothing else). */
    LeftOnly,
    /** ≥1 column, ALL within the right range (and nothing else). */
    RightOnly,
    /**
     * A constant (no columns), a mix of both sides, an out-of-range/outer reference,
     * or any subquery — none of which is a usable single-sided hash key.
     */
    Neither,
}

pub(super) fn choose_join_strategy_for(
    join_type: &JoinType,
    on: Option<EvalExpr>,
    base_offset: usize,
    left_width: usize,
    right_width: usize,
) -> Result<(JoinStrategy, Option<EvalExpr>)> {
    if matches!(join_type, JoinType::Asof | JoinType::AsofLeft) {
        return choose_asof_strategy(on, base_offset, left_width, right_width);
    }
    Ok(choose_join_strategy(
        on,
        base_offset,
        left_width,
        right_width,
    ))
}

fn choose_asof_strategy(
    on: Option<EvalExpr>,
    base_offset: usize,
    left_width: usize,
    right_width: usize,
) -> Result<(JoinStrategy, Option<EvalExpr>)> {
    let Some(on) = on else {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "ASOF JOIN requires an ON or USING clause with an inequality condition",
        ));
    };
    let ranges = JoinRanges::new(base_offset, left_width, right_width);
    let right_shift = base_offset + left_width;

    let mut conjuncts = Vec::new();
    flatten_conjuncts(&on, &mut conjuncts);
    let mut left_eq_keys = Vec::new();
    let mut right_eq_keys = Vec::new();
    let mut eq_key_types = Vec::new();
    let mut eq_key_collations = Vec::new();
    let mut ineq: Option<AsofIneqKey> = None;
    let mut residual: Vec<&EvalExpr> = Vec::new();

    for c in conjuncts {
        if let Some(key) = equijoin_key(c, &ranges, right_shift) {
            left_eq_keys.push(key.left);
            right_eq_keys.push(key.right);
            eq_key_types.push(key.ty);
            eq_key_collations.push(key.collation);
        } else if let Some(key) = asof_ineq_key(c, &ranges, right_shift) {
            if ineq.is_some() {
                return Err(Error::new(
                    ErrorCode::InvalidDefinition,
                    "ASOF JOIN supports exactly one inequality condition (<, <=, >, >=) between the left and right tables",
                ));
            }
            ineq = Some(key);
        } else {
            residual.push(c);
        }
    }

    let Some(ineq) = ineq else {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "ASOF JOIN requires an inequality condition (<, <=, >, >=) between the left and right tables",
        ));
    };

    let residual = rebuild_conjunction(residual.into_iter().cloned().collect());
    Ok((
        JoinStrategy::Asof {
            left_eq_keys,
            right_eq_keys,
            eq_key_types,
            eq_key_collations,
            left_ineq_key: ineq.left,
            right_ineq_key: ineq.right,
            ineq_op: ineq.op,
            ineq_type: ineq.ty,
            ineq_collation: ineq.collation,
        },
        residual,
    ))
}

pub(crate) fn choose_join_strategy(
    on: Option<EvalExpr>,
    base_offset: usize,
    left_width: usize,
    right_width: usize,
) -> (JoinStrategy, Option<EvalExpr>) {
    let Some(on) = on else {
        return (JoinStrategy::NestedLoop, None);
    };
    let ranges = JoinRanges::new(base_offset, left_width, right_width);

    // The right side is built with no outer prefix. Rebase its keys from the combined
    // [outer ++ left ++ right] registers to its standalone row beginning at zero.
    let right_shift = base_offset + left_width;

    // Partition the conjuncts: hash keys vs residual. The residual is captured as borrows
    // and cloned ONLY in the Hash branch, so the common NestedLoop path returns the full
    // `on` by move with no clone.
    let mut conjuncts = Vec::new();
    flatten_conjuncts(&on, &mut conjuncts);
    let mut left_keys = Vec::new();
    let mut right_keys = Vec::new();
    let mut key_types = Vec::new();
    let mut key_collations = Vec::new();
    let mut residual: Vec<&EvalExpr> = Vec::new();
    for c in conjuncts {
        match equijoin_key(c, &ranges, right_shift) {
            Some(key) => {
                left_keys.push(key.left);
                right_keys.push(key.right);
                key_types.push(key.ty);
                key_collations.push(key.collation);
            }
            None => residual.push(c),
        }
    }

    if left_keys.is_empty() {
        // No conjunct was a hash key → nothing safe to strip; keep the full `on`.
        return (JoinStrategy::NestedLoop, Some(on));
    }
    // ≥1 equi-key consumed → store ONLY the residual (re-`AND`ed; `None` if empty). The
    // residual conjuncts are cloned from the ORIGINAL combined-space expressions — NOT the
    // rebased right-key copies `equijoin_key` builds — because `on_keeps` evaluates the
    // stored `on` against the combined `outer ++ left ++ right` row, so the residual must
    // keep those same column indices.
    let residual = rebuild_conjunction(residual.into_iter().cloned().collect());
    (
        JoinStrategy::Hash {
            left_keys,
            right_keys,
            key_types,
            key_collations,
        },
        residual,
    )
}

pub(super) fn rebuild_conjunction(conjuncts: Vec<EvalExpr>) -> Option<EvalExpr> {
    let mut it = conjuncts.into_iter();
    let first = it.next()?;
    Some(it.fold(first, |acc, c| EvalExpr::And(Box::new(acc), Box::new(c))))
}

/**
 * Flatten the top-level conjunction of `e` into its leaf conjuncts (a non-`AND` node is
 * one conjunct). Borrows, so the original `on` is left intact to retain on the node.
 */
pub(super) fn flatten_conjuncts<'e>(e: &'e EvalExpr, out: &mut Vec<&'e EvalExpr>) {
    match e {
        EvalExpr::And(a, b) => {
            flatten_conjuncts(a, out);
            flatten_conjuncts(b, out);
        }
        other => out.push(other),
    }
}

/** One equijoin key of a hash join (see [`equijoin_key`]). */
struct EquiKey {
    /** The key over the standalone left row. */
    left: EvalExpr,
    /** The key over the standalone right row. */
    right: EvalExpr,
    /** The type both keys' values have, without `Nullable` (a NULL key matches nothing). */
    ty: DataType,
    /** The collation the keys' strings compare under. */
    collation: Collation,
}

fn equijoin_key(c: &EvalExpr, ranges: &JoinRanges, right_shift: usize) -> Option<EquiKey> {
    let EvalExpr::Compare {
        op: ComparisonOp::Equals,
        null_safe: false,
        call,
        left,
        right,
    } = c
    else {
        return None;
    };
    // A hash key hashes under one collation: row values whose elements compare under
    // different ones stay a residual comparison.
    let collation = &call.source().collation;
    if collation.elements.is_some() {
        return None;
    }
    let types = call.arg_types();
    let ((left_op, left_ty), (right_op, right_ty)) =
        match (operand_side(left, ranges), operand_side(right, ranges)) {
            (KeySide::LeftOnly, KeySide::RightOnly) => {
                ((left.as_ref(), &types[0]), (right.as_ref(), &types[1]))
            }
            (KeySide::RightOnly, KeySide::LeftOnly) => {
                ((right.as_ref(), &types[1]), (left.as_ref(), &types[0]))
            }
            _ => return None,
        };
    let ty = hash_key_type(left_ty, right_ty)?;
    let left_key = hash_key(left_op.clone(), left_ty, &ty)?;
    let mut right_key = hash_key(right_op.clone(), right_ty, &ty)?;
    rebase_columns(&mut right_key, right_shift);
    Some(EquiKey {
        left: left_key,
        right: right_key,
        ty,
        collation: collation.whole,
    })
}

struct AsofIneqKey {
    left: EvalExpr,
    right: EvalExpr,
    op: ComparisonOp,
    ty: DataType,
    collation: Collation,
}

fn asof_ineq_key(c: &EvalExpr, ranges: &JoinRanges, right_shift: usize) -> Option<AsofIneqKey> {
    let EvalExpr::Compare {
        op,
        null_safe: false,
        call,
        left,
        right,
    } = c
    else {
        return None;
    };
    if !matches!(
        op,
        ComparisonOp::Less
            | ComparisonOp::LessOrEquals
            | ComparisonOp::Greater
            | ComparisonOp::GreaterOrEquals
    ) {
        return None;
    }
    let collation = &call.source().collation;
    if collation.elements.is_some() {
        return None;
    }
    let types = call.arg_types();
    let (norm_op, (left_op, left_ty), (right_op, right_ty)) =
        match (operand_side(left, ranges), operand_side(right, ranges)) {
            (KeySide::LeftOnly, KeySide::RightOnly) => {
                (*op, (left.as_ref(), &types[0]), (right.as_ref(), &types[1]))
            }
            (KeySide::RightOnly, KeySide::LeftOnly) => {
                let flipped = match op {
                    ComparisonOp::Less => ComparisonOp::Greater,
                    ComparisonOp::LessOrEquals => ComparisonOp::GreaterOrEquals,
                    ComparisonOp::Greater => ComparisonOp::Less,
                    ComparisonOp::GreaterOrEquals => ComparisonOp::LessOrEquals,
                    _ => unreachable!(),
                };
                (
                    flipped,
                    (right.as_ref(), &types[1]),
                    (left.as_ref(), &types[0]),
                )
            }
            _ => return None,
        };
    let ty = hash_key_type(left_ty, right_ty).or_else(|| {
        least_supertype(
            &[left_ty.base().clone(), right_ty.base().clone()],
            SupertypeMode::Strict,
        )
        .ok()
        .map(|t| t.base().clone())
    })?;
    let left_key = hash_key(left_op.clone(), left_ty, &ty)?;
    let mut right_key = hash_key(right_op.clone(), right_ty, &ty)?;
    rebase_columns(&mut right_key, right_shift);
    Some(AsofIneqKey {
        left: left_key,
        right: right_key,
        op: norm_op,
        ty,
        collation: collation.whole,
    })
}

/**
 * The type the hash keys of a `left = right` equijoin take: the operands' common base
 * type, when they have one, or the least supertype of two numbers (which compare by
 * their exact values). `None` for any other pair (a `Decimal` with an integer, a date
 * with a number): their comparison is not a plain value equality in one type, so the
 * conjunct is no hash key.
 */
fn hash_key_type(left: &DataType, right: &DataType) -> Option<DataType> {
    let (l, r) = (left.base(), right.base());
    if l == r {
        return Some(l.clone());
    }
    if !(l.is_number() && r.is_number()) {
        return None;
    }
    least_supertype(&[l.clone(), r.clone()], SupertypeMode::Strict)
        .ok()
        .map(|t| t.base().clone())
}

/**
 * The key `operand` of type `from` as a value of the key type `ty`: itself when it
 * already is one, else converted exactly — NULL where the value is no value of `ty`, as
 * it then equals no value of the other operand, which `ty` holds exactly.
 */
fn hash_key(operand: EvalExpr, from: &DataType, ty: &DataType) -> Option<EvalExpr> {
    if from.base() == ty {
        return Some(operand);
    }
    let caster = Caster::new(from, ty, CastMode::AccurateOrNull).ok()?;
    if caster.is_identity() {
        return Some(operand);
    }
    Some(EvalExpr::Cast {
        caster: Arc::new(caster),
        operand: Box::new(operand),
    })
}

/**
 * Classify a comparison operand by which side of the join every `Column` it reads falls
 * on. `LeftOnly`/`RightOnly` require at least one column and that EVERY column lies
 * wholly within that side's range; a constant, a mix of sides, a reference outside both
 * ranges (an outer column), or any subquery is `Neither`.
 */
pub(super) fn operand_side(e: &EvalExpr, ranges: &JoinRanges) -> KeySide {
    let mut saw_left = false;
    let mut saw_right = false;
    let mut saw_other = false;
    mark_sides(
        e,
        ranges,
        None,
        &mut saw_left,
        &mut saw_right,
        &mut saw_other,
    );
    match (saw_left, saw_right, saw_other) {
        (true, false, false) => KeySide::LeftOnly,
        (false, true, false) => KeySide::RightOnly,
        _ => KeySide::Neither,
    }
}

/**
 * Walk `e`, setting `saw_left`/`saw_right` for each `Column` in the left/right range and
 * `saw_other` for one outside both — or for any subquery not proven uncorrelated and
 * deterministic via `subqueries` (a correlated subquery's refs live in a separate subplan
 * this walk cannot see or rebase; passing `None` rejects all subqueries, e.g. for join hash
 * keys). The match is exhaustive so a new [`EvalExpr`] variant is a compile error here
 * rather than a silently-misclassified operand.
 */
pub(super) fn mark_sides(
    e: &EvalExpr,
    ranges: &JoinRanges,
    subqueries: Option<&[crate::SubPlan]>,
    saw_left: &mut bool,
    saw_right: &mut bool,
    saw_other: &mut bool,
) {
    match e {
        EvalExpr::Column(i) => {
            if ranges.left.contains(i) {
                *saw_left = true;
            } else if ranges.right.contains(i) {
                *saw_right = true;
            } else {
                *saw_other = true;
            }
        }
        EvalExpr::Literal(_) | EvalExpr::Now(_) => {}
        EvalExpr::ScalarSubquery(id) => {
            if !subqueries.is_some_and(|subs| uncorrelated_pushable_subquery(subs, *id, false)) {
                *saw_other = true;
            }
        }
        EvalExpr::Exists { id, .. } => {
            if !subqueries.is_some_and(|subs| uncorrelated_pushable_subquery(subs, *id, false)) {
                *saw_other = true;
            }
        }
        EvalExpr::InSubquery { subject, id, .. } => {
            if !subqueries.is_some_and(|subs| uncorrelated_pushable_subquery(subs, *id, true)) {
                *saw_other = true;
            }
            mark_sides(subject, ranges, subqueries, saw_left, saw_right, saw_other);
        }
        EvalExpr::InSubqueryRow { subjects, id, .. } => {
            if !subqueries.is_some_and(|subs| uncorrelated_pushable_subquery(subs, *id, true)) {
                *saw_other = true;
            }
            for s in subjects {
                mark_sides(s, ranges, subqueries, saw_left, saw_right, saw_other);
            }
        }
        EvalExpr::Unary { operand, .. } => {
            mark_sides(operand, ranges, subqueries, saw_left, saw_right, saw_other)
        }
        EvalExpr::Arith { left, right, .. }
        | EvalExpr::Concat { left, right }
        | EvalExpr::Compare { left, right, .. } => {
            mark_sides(left, ranges, subqueries, saw_left, saw_right, saw_other);
            mark_sides(right, ranges, subqueries, saw_left, saw_right, saw_other);
        }
        EvalExpr::Logic { args: items, .. } | EvalExpr::Array(items) | EvalExpr::Tuple(items) => {
            for it in items {
                mark_sides(it, ranges, subqueries, saw_left, saw_right, saw_other);
            }
        }
        EvalExpr::Map(pairs) => {
            for (k, v) in pairs {
                mark_sides(k, ranges, subqueries, saw_left, saw_right, saw_other);
                mark_sides(v, ranges, subqueries, saw_left, saw_right, saw_other);
            }
        }
        EvalExpr::And(a, b) | EvalExpr::Or(a, b) => {
            mark_sides(a, ranges, subqueries, saw_left, saw_right, saw_other);
            mark_sides(b, ranges, subqueries, saw_left, saw_right, saw_other);
        }
        EvalExpr::IsNull(x) | EvalExpr::NotNull(x) => {
            mark_sides(x, ranges, subqueries, saw_left, saw_right, saw_other)
        }
        EvalExpr::Between {
            subject, low, high, ..
        } => {
            mark_sides(subject, ranges, subqueries, saw_left, saw_right, saw_other);
            mark_sides(low, ranges, subqueries, saw_left, saw_right, saw_other);
            mark_sides(high, ranges, subqueries, saw_left, saw_right, saw_other);
        }
        EvalExpr::InList { subject, items, .. } => {
            mark_sides(subject, ranges, subqueries, saw_left, saw_right, saw_other);
            for it in items {
                mark_sides(it, ranges, subqueries, saw_left, saw_right, saw_other);
            }
        }
        EvalExpr::Coalesce(items) => {
            for it in items {
                mark_sides(it, ranges, subqueries, saw_left, saw_right, saw_other);
            }
        }
        EvalExpr::NullIf { left, right, .. } => {
            mark_sides(left, ranges, subqueries, saw_left, saw_right, saw_other);
            mark_sides(right, ranges, subqueries, saw_left, saw_right, saw_other);
        }
        EvalExpr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            if let Some(o) = operand {
                mark_sides(o, ranges, subqueries, saw_left, saw_right, saw_other);
            }
            for w in whens {
                mark_sides(&w.when, ranges, subqueries, saw_left, saw_right, saw_other);
                mark_sides(&w.then, ranges, subqueries, saw_left, saw_right, saw_other);
            }
            if let Some(e) = else_expr {
                mark_sides(e, ranges, subqueries, saw_left, saw_right, saw_other);
            }
        }
        EvalExpr::Cast { operand, .. } | EvalExpr::Subcolumn { operand, .. } => {
            mark_sides(operand, ranges, subqueries, saw_left, saw_right, saw_other)
        }
        EvalExpr::Like {
            subject,
            pattern,
            escape,
            ..
        } => {
            mark_sides(subject, ranges, subqueries, saw_left, saw_right, saw_other);
            mark_sides(pattern, ranges, subqueries, saw_left, saw_right, saw_other);
            if let Some(e) = escape {
                mark_sides(e, ranges, subqueries, saw_left, saw_right, saw_other);
            }
        }
        EvalExpr::Func { args, .. } => {
            for a in args {
                mark_sides(a, ranges, subqueries, saw_left, saw_right, saw_other);
            }
        }
        EvalExpr::HigherOrderFunc { args, lambdas, .. } => {
            for arg in args {
                mark_sides(arg, ranges, subqueries, saw_left, saw_right, saw_other);
            }
            for lambda in lambdas {
                // Non-capturing lambdas reference only their own parameters; capturing
                // lambdas bind `parameter_base` to the full combined row width and must
                // not be pushed or rebased onto a narrower standalone side.
                if lambda.captures {
                    *saw_other = true;
                }
            }
        }
    }
}

/**
 * Shift every `Column(i)` in `e` down by `shift` (= `base_offset + left_width`), in
 * place. Applied only to a `RightOnly` key operand to rebase it from the combined
 * `outer ++ left ++ right` register space into the standalone right row (whose columns
 * begin `shift` registers earlier — the outer prefix plus the left width). A `RightOnly`
 * operand's columns are all `>= base_offset + left_width == shift`, so the subtraction
 * never underflows (guarded). The match is exhaustive so a new [`EvalExpr`] variant is a
 * compile error here; the subquery arms are unreachable for a `RightOnly` operand (see
 * [`operand_side`]) but handled to keep the rewrite total.
 */
pub(super) fn rebase_columns(e: &mut EvalExpr, shift: usize) {
    match e {
        EvalExpr::Column(i) => {
            debug_assert!(
                *i >= shift,
                "a RightOnly key column is always >= base_offset + left_width"
            );
            *i -= shift;
        }
        EvalExpr::Literal(_) | EvalExpr::Now(_) => {}
        EvalExpr::ScalarSubquery(_) | EvalExpr::Exists { .. } => {}
        EvalExpr::InSubquery { subject, .. } => rebase_columns(subject, shift),
        EvalExpr::InSubqueryRow { subjects, .. } => {
            for s in subjects {
                rebase_columns(s, shift);
            }
        }
        EvalExpr::Unary { operand, .. } => rebase_columns(operand, shift),
        EvalExpr::Arith { left, right, .. }
        | EvalExpr::Concat { left, right }
        | EvalExpr::Compare { left, right, .. } => {
            rebase_columns(left, shift);
            rebase_columns(right, shift);
        }
        EvalExpr::Logic { args: items, .. } | EvalExpr::Array(items) | EvalExpr::Tuple(items) => {
            for it in items {
                rebase_columns(it, shift);
            }
        }
        EvalExpr::Map(pairs) => {
            for (k, v) in pairs {
                rebase_columns(k, shift);
                rebase_columns(v, shift);
            }
        }
        EvalExpr::And(a, b) | EvalExpr::Or(a, b) => {
            rebase_columns(a, shift);
            rebase_columns(b, shift);
        }
        EvalExpr::IsNull(x) | EvalExpr::NotNull(x) => rebase_columns(x, shift),
        EvalExpr::Between {
            subject, low, high, ..
        } => {
            rebase_columns(subject, shift);
            rebase_columns(low, shift);
            rebase_columns(high, shift);
        }
        EvalExpr::InList { subject, items, .. } => {
            rebase_columns(subject, shift);
            for it in items {
                rebase_columns(it, shift);
            }
        }
        EvalExpr::Coalesce(items) => {
            for it in items {
                rebase_columns(it, shift);
            }
        }
        EvalExpr::NullIf { left, right, .. } => {
            rebase_columns(left, shift);
            rebase_columns(right, shift);
        }
        EvalExpr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            if let Some(o) = operand {
                rebase_columns(o, shift);
            }
            for w in whens {
                rebase_columns(&mut w.when, shift);
                rebase_columns(&mut w.then, shift);
            }
            if let Some(e) = else_expr {
                rebase_columns(e, shift);
            }
        }
        EvalExpr::Cast { operand, .. } | EvalExpr::Subcolumn { operand, .. } => {
            rebase_columns(operand, shift)
        }
        EvalExpr::Like {
            subject,
            pattern,
            escape,
            ..
        } => {
            rebase_columns(subject, shift);
            rebase_columns(pattern, shift);
            if let Some(e) = escape {
                rebase_columns(e, shift);
            }
        }
        EvalExpr::Func { args, .. } => {
            for a in args {
                rebase_columns(a, shift);
            }
        }
        EvalExpr::HigherOrderFunc { args, lambdas, .. } => {
            for arg in args {
                rebase_columns(arg, shift);
            }
            for lambda in lambdas {
                // Non-capturing lambdas have no outer-row column references; capturing
                // lambdas are excluded by `mark_sides`.
                if lambda.captures {
                    rebase_columns(&mut lambda.body, shift);
                }
            }
        }
    }
}
