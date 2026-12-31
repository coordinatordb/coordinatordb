/*!
 * `WHERE`-clause predicate pushdown into inner/comma and outer join spines, including
 * sorting-key range refinement on base scan leaves.
 */

use coordinator_expr::EvalExpr;
use coordinator_types::{ComparisonOp, Result, Value};

use crate::access::SortingKeyScan;
use crate::access_path::{add_system_keys, expand_betweens, sorting_key_terms};
use crate::bind::Source;
use crate::plan::{JoinStrategy, JoinType, PlanNode};
use crate::plan_ctx::PlanCtx;

use super::join_strategy::{
    JoinRanges, choose_join_strategy, mark_sides, rebase_columns, rebuild_conjunction,
};
use super::leaf::inline_derived_filter;

// ---------------------------------------------------------------------------
// WHERE-clause predicate pushdown into an inner/comma join tree.
//
// A comma join `FROM a, b, c WHERE a.x = b.y AND c.z = 5` compiles to a left-deep tree
// of CROSS joins. Leaving WHERE above the whole tree would materialize the cartesian
// product before filtering. This pass distributes each conjunct to the lowest join
// node that already produces every column the conjunct reads, folding it into that node's
// `on`. A conjunct spanning two sides becomes a join predicate there (and, via
// `choose_join_strategy`, an O(n) hash key); a single-side conjunct filters at the
// earliest level so the next table multiplies against far fewer surviving rows.
//
// The output rows are unchanged: for INNER / CROSS joins the result is the cartesian
// product filtered by (all ON conjuncts AND the WHERE), and AND is associative and
// commutative under three-valued logic, so evaluating a conjunct at any node that
// provides its inputs keeps exactly the rows where it is TRUE.
//
// SAFETY GUARD: applied ONLY to a left-deep tree of INNER/CROSS joins whose right
// operands are plain leaves (the shape a comma join builds). Any outer join
// (LEFT/RIGHT/FULL) or a parenthesized sub-join right operand disqualifies the WHOLE tree
// and the entire WHERE stays as the single top `Filter`: pushing a
// predicate below an outer join's null-extended side would change results, and a sub-join
// right operand lives in its own local register space this absolute-space walk must not
// touch. A conjunct containing a subquery is likewise never pushed (its correlated refs
// live in a separate subplan that `mark_sides` reports as out-of-range), so it stays in
// the residual.

/**
 * Distribute the conjuncts of `bound_where` into the join tree `node`, folding each into
 * the `on` of the lowest node that can evaluate it, and return the leftover residual for
 * the caller to apply as a top `Filter`. Returns `bound_where` unchanged (as the whole
 * residual) unless `node` is the eligible left-deep inner/cross shape (see the note
 * above), so it is a safe no-op for every other plan. `sources` are the FROM sources the
 * tree reads, where a sorting-key leaf finds its table (see [`add_key_terms`]).
 */
pub(super) fn push_where_into_join(
    ctx: &mut PlanCtx,
    node: &mut PlanNode,
    base_offset: usize,
    bound_where: Option<EvalExpr>,
    sources: &[Source],
) -> Result<Option<EvalExpr>> {
    let Some(where_expr) = bound_where else {
        return Ok(None);
    };
    if !eligible_for_pushdown(node) {
        return push_where_into_outer_join(ctx, node, base_offset, where_expr, sources);
    }
    let mut conjuncts = Vec::new();
    flatten_conjuncts_owned(where_expr, &mut conjuncts);
    let mut pending: Vec<(EvalExpr, bool)> = conjuncts.into_iter().map(|e| (e, false)).collect();
    distribute_into_spine(ctx, node, base_offset, &mut pending, sources)?;
    let leftover: Vec<EvalExpr> = pending
        .into_iter()
        .filter(|(_, placed)| !placed)
        .map(|(e, _)| e)
        .collect();
    Ok(rebuild_conjunction(leftover))
}

/**
 * Whether a single-side `WHERE` conjunct is safe to evaluate before a join (cannot introduce
 * errors or volatile side effects on rows that another conjunct might discard).
 */
fn is_pushable_join_side_pred(ctx: &PlanCtx, expr: &EvalExpr) -> bool {
    if crate::safe_to_defer(expr) {
        return true;
    }
    match expr {
        EvalExpr::Compare { left, right, .. } => matches!(
            (left.as_ref(), right.as_ref()),
            (EvalExpr::Column(_), EvalExpr::Literal(_))
                | (EvalExpr::Literal(_), EvalExpr::Column(_))
                | (EvalExpr::Column(_), EvalExpr::ScalarSubquery(_))
                | (EvalExpr::ScalarSubquery(_), EvalExpr::Column(_))
        ),
        EvalExpr::InSubquery { subject, id, .. } => {
            matches!(subject.as_ref(), EvalExpr::Column(_))
                && uncorrelated_pushable_subquery(&ctx.subqueries, *id, true)
        }
        EvalExpr::InSubqueryRow { subjects, id, .. } => {
            subjects
                .iter()
                .all(|expr| matches!(expr, EvalExpr::Column(_)))
                && uncorrelated_pushable_subquery(&ctx.subqueries, *id, true)
        }
        _ => false,
    }
}

/**
 * Push `WHERE` conjuncts that reference only the preserved side of a `LEFT JOIN` (`j.left`)
 * or `RIGHT JOIN` (`j.right`) down into that preserved input (unlocking sorting-key pruning
 * and `PREWHERE` on the probe table). Predicates touching the null-extended side stay above
 * the outer join unchanged.
 */
fn push_where_into_outer_join(
    ctx: &mut PlanCtx,
    node: &mut PlanNode,
    base_offset: usize,
    where_expr: EvalExpr,
    sources: &[Source],
) -> Result<Option<EvalExpr>> {
    if base_offset != 0 {
        return Ok(Some(where_expr));
    }
    let PlanNode::Join(j) = node else {
        return Ok(Some(where_expr));
    };
    let is_left = match j.join_type {
        JoinType::Left => true,
        JoinType::Right => false,
        _ => return Ok(Some(where_expr)),
    };
    let mut conjuncts = Vec::new();
    flatten_conjuncts_owned(where_expr, &mut conjuncts);
    if !conjuncts
        .iter()
        .all(|expr| crate::safe_to_defer(expr) || is_pushable_join_side_pred(ctx, expr))
    {
        return Ok(rebuild_conjunction(conjuncts));
    }
    let (lo, hi) = if is_left {
        (0, j.left_width)
    } else {
        (j.left_width, j.left_width + j.right_width)
    };
    let mut side_preds = Vec::new();
    let mut outer_preds = Vec::new();
    for mut expr in conjuncts {
        if refs_only_within(&expr, lo, hi, Some(&ctx.subqueries))
            && is_pushable_join_side_pred(ctx, &expr)
        {
            if lo > 0 {
                rebase_columns(&mut expr, lo);
            }
            side_preds.push(expr);
        } else {
            outer_preds.push(expr);
        }
    }
    if side_preds.is_empty() {
        return Ok(rebuild_conjunction(outer_preds));
    }
    let target = if is_left { &mut j.left } else { &mut j.right };
    match target.as_mut() {
        PlanNode::SortingKeyScan(scan) => {
            add_key_terms(ctx, scan, &side_preds, 0, sources)?;
            if let Some(predicate) = rebuild_conjunction(side_preds) {
                let input = std::mem::replace(target, Box::new(PlanNode::SingleRow));
                **target = inline_derived_filter(ctx, *input, predicate)?;
            }
        }
        PlanNode::SeqScan(_) | PlanNode::SystemTableScan(_) => {
            if let PlanNode::SystemTableScan(scan) = target.as_mut() {
                add_system_keys(scan, &side_preds, 0);
            }
            if let Some(predicate) = rebuild_conjunction(side_preds) {
                let input = std::mem::replace(target, Box::new(PlanNode::SingleRow));
                **target = inline_derived_filter(ctx, *input, predicate)?;
            }
        }
        PlanNode::Join(_) => {
            let nested = rebuild_conjunction(side_preds);
            if let Some(rem) = push_where_into_join(ctx, target, 0, nested, sources)? {
                let input = std::mem::replace(target, Box::new(PlanNode::SingleRow));
                **target = inline_derived_filter(ctx, *input, rem)?;
            }
        }
        _ => {
            if lo > 0 {
                for expr in &mut side_preds {
                    let refs = coordinator_expr::column_refs(expr);
                    coordinator_expr::shift_columns(expr, &refs, lo);
                }
            }
            outer_preds.extend(side_preds);
        }
    }
    Ok(rebuild_conjunction(outer_preds))
}

/**
 * True iff `node` is a left-deep tree of INNER/CROSS joins whose every right operand is a
 * plain leaf (not a nested `Join`) -- the only shape WHERE pushdown is proven safe for
 * here. Any other shape keeps the single top `Filter`.
 */
fn eligible_for_pushdown(node: &PlanNode) -> bool {
    match node {
        PlanNode::Join(j) => {
            matches!(j.join_type, JoinType::Inner | JoinType::Cross)
                && !matches!(*j.right, PlanNode::Join(_))
                && eligible_for_pushdown(&j.left)
        }
        // A leaf (base scan, cte scan, ...) is a valid left-spine end.
        _ => true,
    }
}

/**
 * Owned counterpart of [`flatten_conjuncts`]: consume `e`, splitting its top-level `AND`
 * chain into owned leaf conjuncts.
 */
fn flatten_conjuncts_owned(e: EvalExpr, out: &mut Vec<EvalExpr>) {
    match e {
        EvalExpr::And(a, b) => {
            flatten_conjuncts_owned(*a, out);
            flatten_conjuncts_owned(*b, out);
        }
        other => out.push(other),
    }
}

/**
 * Walk the left-deep spine, recursing into the left child FIRST so the DEEPEST node gets
 * first claim, then place each still-unplaced conjunct at THIS node in the best position:
 *
 *  1. A conjunct referencing ONLY this node's right leaf (a single-table filter on the
 *     table just joined in) is pushed INTO that leaf's scan, as a [`PlanNode::Filter`]
 *     over the `SeqScan`. This is the critical anti-blowup step: the right table is then
 *     pre-filtered to its surviving rows BEFORE the nested loop multiplies the (possibly
 *     large) left side against it -- without it, an unfiltered right table is scanned in
 *     full for every left row (millions of allocating pair-concats). The predicate is
 *     rebased into the standalone right row's 0-based space (the executor builds a right
 *     leaf with an empty outer -- see `coordinator-exec`'s `ops::join`), exactly the
 *     `right_shift` [`equijoin_key`] applies to a right hash key.
 *  2. Any other conjunct this node covers (a cross-side join predicate, or a filter on
 *     the left spine) is `AND`ed into the node's `on`; a NestedLoop node is then re-run
 *     through [`choose_join_strategy`] so a cross-side equijoin becomes an O(n) hash key.
 *     A node already Hash / IndexNestedLoop keeps its strategy and just gains the conjunct
 *     as an extra residual filter (correct -- the executor re-checks the residual per pair).
 */
fn distribute_into_spine(
    ctx: &mut PlanCtx,
    node: &mut PlanNode,
    base_offset: usize,
    pending: &mut [(EvalExpr, bool)],
    sources: &[Source],
) -> Result<()> {
    let PlanNode::Join(j) = node else {
        // The bottom of the spine, the leftmost leaf at `base_offset`. Its filters are
        // folded into the first join's `on` below, but a sorting-key leaf takes its key
        // terms from them here: every conjunct holds for every row the inner joins keep,
        // and a term reads only the leaf's own registers.
        match node {
            PlanNode::SortingKeyScan(scan) => {
                add_key_terms(
                    ctx,
                    scan,
                    pending.iter().filter(|(_, placed)| !placed).map(|(e, _)| e),
                    base_offset,
                    sources,
                )?;
            }
            PlanNode::SystemTableScan(scan) => {
                add_system_keys(
                    scan,
                    pending.iter().filter(|(_, placed)| !placed).map(|(e, _)| e),
                    base_offset,
                );
            }
            _ => {}
        }
        return Ok(());
    };
    distribute_into_spine(ctx, &mut j.left, base_offset, &mut *pending, sources)?;
    let rbase = base_offset + j.left_width; // absolute base of the right leaf's columns
    let hi = rbase + j.right_width;
    // Push predicates that read only the standalone right leaf into its scan. Rebase
    // their registers and let sorting-key or system scans extract narrowing terms.
    if matches!(
        j.right.as_ref(),
        PlanNode::SeqScan(_) | PlanNode::SortingKeyScan(_) | PlanNode::SystemTableScan(_)
    ) {
        let mut leaf_preds: Vec<EvalExpr> = Vec::new();
        for (expr, placed) in pending.iter_mut() {
            if *placed {
                continue;
            }
            if refs_only_within(expr, rbase, hi, Some(&ctx.subqueries))
                && is_pushable_join_side_pred(ctx, expr)
            {
                *placed = true;
                let mut rebased = expr.clone();
                rebase_columns(&mut rebased, rbase);
                leaf_preds.push(rebased);
            }
        }
        match j.right.as_mut() {
            PlanNode::SortingKeyScan(scan) => add_key_terms(ctx, scan, &leaf_preds, 0, sources)?,
            PlanNode::SystemTableScan(scan) => add_system_keys(scan, &leaf_preds, 0),
            _ => {}
        }
        if let Some(pred) = rebuild_conjunction(leaf_preds) {
            let inner = std::mem::replace(j.right.as_mut(), PlanNode::SingleRow);
            *j.right = inline_derived_filter(ctx, inner, pred)?;
        }
    }

    // A literal, safe single-side filter (e.g. `Compare`, `InList`, `Between`), or
    // uncorrelated subquery restriction can run before either side of a plain inner
    // equijoin. Keep potentially failing or volatile expressions in order.
    let pushable_left_pred = |expr: &EvalExpr| -> bool {
        if crate::safe_to_defer(expr) {
            return true;
        }
        match expr {
            EvalExpr::Compare { left, right, .. } => matches!(
                (left.as_ref(), right.as_ref()),
                (EvalExpr::Column(_), EvalExpr::Literal(_))
                    | (EvalExpr::Literal(_), EvalExpr::Column(_))
                    | (EvalExpr::Column(_), EvalExpr::ScalarSubquery(_))
                    | (EvalExpr::ScalarSubquery(_), EvalExpr::Column(_))
            ),
            EvalExpr::InSubquery { subject, id, .. } => {
                matches!(subject.as_ref(), EvalExpr::Column(_))
                    && uncorrelated_pushable_subquery(&ctx.subqueries, *id, true)
            }
            EvalExpr::InSubqueryRow { subjects, id, .. } => {
                subjects
                    .iter()
                    .all(|expr| matches!(expr, EvalExpr::Column(_)))
                    && uncorrelated_pushable_subquery(&ctx.subqueries, *id, true)
            }
            _ => false,
        }
    };
    // Pushing a `WHERE` filter into `j.left` skips filtered rows before the join key runs.
    // Restricting this to total/infallible join keys preserves exact error semantics when an
    // `ON` expression could throw on a row later excluded by `WHERE`.
    fn infallible_join_key(expr: &EvalExpr) -> bool {
        if matches!(expr, EvalExpr::Column(_) | EvalExpr::Literal(_)) || crate::safe_to_defer(expr)
        {
            return true;
        }
        match expr {
            EvalExpr::Concat { left, right } => {
                infallible_join_key(left) && infallible_join_key(right)
            }
            EvalExpr::Func { kernel, args, .. } => {
                matches!(
                    kernel.signature(),
                    Some((
                        "concat"
                            | "to_string"
                            | "lower"
                            | "upper"
                            | "length"
                            | "char_length"
                            | "to_date"
                            | "day_of_week"
                            | "hour"
                            | "minute"
                            | "second",
                        _,
                        _,
                    ))
                ) && args.iter().all(infallible_join_key)
            }
            _ => false,
        }
    }
    if base_offset == 0
        && matches!(j.join_type, JoinType::Inner)
        && j.on.is_none()
        && pending
            .iter()
            .filter(|(_, placed)| !placed)
            .all(|(expr, _)| crate::safe_to_defer(expr) || pushable_left_pred(expr))
        && let JoinStrategy::Hash {
            left_keys,
            right_keys,
            key_types,
            ..
        } = &j.strategy
        && left_keys.iter().chain(right_keys).all(infallible_join_key)
    {
        for ((left, right), ty) in left_keys.iter().zip(right_keys).zip(key_types) {
            if let (EvalExpr::Column(left), EvalExpr::Column(right)) = (left, right)
                && ty.is_integer()
            {
                limit_join_scan(
                    &mut j.right,
                    [*left, rbase + right],
                    *right,
                    pending,
                    sources,
                );
                limit_join_scan(&mut j.left, [*left, rbase + right], *left, pending, sources);
            }
        }
        if matches!(*j.left, PlanNode::SortingKeyScan(_) | PlanNode::SeqScan(_)) {
            let mut predicates = Vec::new();
            for (expr, placed) in pending.iter_mut() {
                if !*placed
                    && refs_only_within(expr, 0, rbase, Some(&ctx.subqueries))
                    && pushable_left_pred(expr)
                {
                    predicates.push(expr.clone());
                    *placed = true;
                }
            }
            if let Some(predicate) = rebuild_conjunction(predicates) {
                let input = std::mem::replace(&mut j.left, Box::new(PlanNode::SingleRow));
                *j.left = inline_derived_filter(ctx, *input, predicate)?;
            }
        }
    }

    // Step 2: fold the remaining covered conjuncts (cross-side joins, left-spine filters)
    // into this node's `on`.
    let mut claimed: Vec<EvalExpr> = Vec::new();
    for (expr, placed) in pending.iter_mut() {
        if *placed {
            continue;
        }
        if covered_below(expr, hi) {
            *placed = true;
            claimed.push(expr.clone());
        }
    }
    if claimed.is_empty() {
        return Ok(());
    }
    let fold_in = |mut on: Option<EvalExpr>, claimed: Vec<EvalExpr>| -> Option<EvalExpr> {
        for c in claimed {
            on = Some(match on {
                Some(prev) => EvalExpr::And(Box::new(prev), Box::new(c)),
                None => c,
            });
        }
        on
    };
    match j.strategy {
        // A NestedLoop node stores the FULL `on`, so fold the claimed conjuncts in and
        // re-choose the strategy: a cross-side equijoin among them upgrades the node to a
        // hash join (O(n) instead of O(n^2)); anything else stays a nested loop with the
        // conjuncts as its `on`.
        JoinStrategy::NestedLoop => {
            let combined = fold_in(j.on.take(), claimed);
            let (strategy, on) =
                choose_join_strategy(combined, base_offset, j.left_width, j.right_width);
            j.strategy = strategy;
            j.on = on;
        }
        // Hash already chose keys from its structural ON; just AND the
        // claimed conjuncts into the stored `on` as extra per-pair filters (no re-keying).
        _ => {
            j.on = fold_in(j.on.take(), claimed);
        }
    }
    Ok(())
}

/** Matching integer keys share literal bounds in an inner equality join.
 * Narrow the opposite storage scan while keeping the original predicate. */
fn limit_join_scan(
    node: &mut PlanNode,
    registers: [usize; 2],
    target: usize,
    pending: &[(EvalExpr, bool)],
    sources: &[Source],
) {
    let PlanNode::SortingKeyScan(scan) = node else {
        return;
    };
    let Some(table) = sources.iter().find_map(|s| match s {
        Source::BaseTable { table, used, .. } if Some(used.id()) == scan.source => Some(*table),
        _ => None,
    }) else {
        return;
    };
    let Some(key) = &table.storage.sorting_key else {
        return;
    };
    if key.primary().first() != Some(&target) {
        return;
    }
    let target_type = &table.columns[target].data_type;
    let mut predicates = Vec::new();
    for (expr, _) in pending {
        let from = |e: &EvalExpr| matches!(e, EvalExpr::Column(i) if registers.contains(i));
        let literal =
            |e: &EvalExpr| matches!(e, EvalExpr::Literal(Value::UInt64(_) | Value::Int64(_)));
        let bounded = match expr {
            EvalExpr::Compare {
                op: ComparisonOp::Equals,
                left,
                right,
                call,
                null_safe: false,
            } => {
                (from(left) && literal(right) && &call.arg_types()[0] == target_type)
                    || (from(right) && literal(left) && &call.arg_types()[1] == target_type)
            }
            EvalExpr::Between {
                subject,
                low,
                high,
                negated: false,
                ge,
                le,
            } => {
                from(subject)
                    && literal(low)
                    && literal(high)
                    && &ge.arg_types()[0] == target_type
                    && &le.arg_types()[0] == target_type
            }
            _ => false,
        };
        if bounded {
            let mut local = expr.clone();
            coordinator_expr::replace_columns(&mut local, &mut |_| Some(EvalExpr::Column(target)));
            predicates.push(local);
        }
    }
    if predicates.is_empty() {
        return;
    }
    if scan.key.is_empty() {
        scan.key = sorting_key_terms(table, &expand_betweens(predicates.clone()), 0);
    }
    if let Some(predicate) = rebuild_conjunction(predicates) {
        // The sparse primary index selects entire granules. Only matching rows
        // should enter the hash table or probe it.
        let input = Box::new(std::mem::replace(node, PlanNode::SingleRow));
        *node = PlanNode::Filter { input, predicate };
    }
}

/**
 * Give a sorting-key leaf that has no key terms yet the terms `conjuncts` give
 * ([`sorting_key_terms`]), with the leaf's columns at register `base`. The conjuncts must
 * all hold for every row the leaf's rows are kept for (a filter placed over the leaf, or
 * a conjunct of an inner join's `WHERE`). The table is the one among `sources` the leaf
 * names ([`SortingKeyScan::source`]); a leaf with terms, or naming none of them, keeps its
 * terms.
 */
fn add_key_terms<'e>(
    ctx: &mut PlanCtx,
    scan: &mut SortingKeyScan,
    conjuncts: impl IntoIterator<Item = &'e EvalExpr, IntoIter: Clone>,
    base: usize,
    sources: &[Source],
) -> Result<()> {
    let Some(td) = sources.iter().find_map(|s| match s {
        Source::BaseTable { table, used, .. } if Some(used.id()) == scan.source => Some(*table),
        _ => None,
    }) else {
        return Ok(());
    };
    let conjuncts = conjuncts.into_iter();
    if !scan.final_merge && scan.indexes.is_empty() {
        scan.indexes = crate::compile::skipping::filters(ctx, td, base, conjuncts.clone())?;
    }
    if scan.partition_filter.is_empty() {
        scan.partition_filter =
            crate::compile::partition::filters(ctx, td, base, scan.final_merge, conjuncts.clone())?;
    }
    if !scan.key.is_empty() {
        return Ok(());
    }
    let mut flat = Vec::new();
    for c in conjuncts {
        if matches!(
            c,
            EvalExpr::Compare { .. } | EvalExpr::InList { .. } | EvalExpr::Between { .. }
        ) {
            flat.push(c.clone());
        }
    }
    scan.key = sorting_key_terms(td, &expand_betweens(flat), base);
    Ok(())
}

/**
 * True iff every `EvalExpr::Column(i)` in `e` has `i < hi` and `e` contains no subquery /
 * RAISE. Reuses the exhaustive, tested [`mark_sides`] with a single window `[0, hi)`:
 * `saw_other` is set for any column at or above `hi` OR any subquery, so `!saw_other` is
 * exactly "fully evaluable from registers below `hi`, with nothing that must not be
 * pushed." (Outer/correlated columns sit below `base_offset <= hi`, so they count as
 * available, which is correct -- the outer prefix is present in every combined row.)
 */
fn covered_below(e: &EvalExpr, hi: usize) -> bool {
    let ranges = JoinRanges {
        left: 0..hi,
        right: 0..0,
    };
    let (mut saw_left, mut saw_right, mut saw_other) = (false, false, false);
    mark_sides(
        e,
        &ranges,
        None,
        &mut saw_left,
        &mut saw_right,
        &mut saw_other,
    );
    !saw_other
}

/**
 * True iff `subqueries[id]` is an uncorrelated, deterministic, non-working-table subquery
 * that may safely be pushed to a single side of an `INNER`/`CROSS` join. When `require_in_key`
 * is true, also requires a valid `in_key` (for `IN`/`NOT IN` subqueries).
 */
pub(super) fn uncorrelated_pushable_subquery(
    subqueries: &[crate::SubPlan],
    id: usize,
    require_in_key: bool,
) -> bool {
    subqueries.get(id).is_some_and(|sub| {
        !sub.correlated
            && !sub.reads_working_table
            && sub.deterministic
            && (!require_in_key || sub.in_key.is_some())
    })
}

/**
 * True iff `e` references at least one column, EVERY column lies in `[lo, hi)`, and `e`
 * contains no correlated/nondeterministic subquery. When `subqueries` is `Some`,
 * uncorrelated deterministic `IN`/`NOT IN` and scalar subqueries are permitted so single-side
 * anti/semi/scalar filters push down onto their join input instead of blocking direct join
 * execution.
 */
fn refs_only_within(
    e: &EvalExpr,
    lo: usize,
    hi: usize,
    subqueries: Option<&[crate::SubPlan]>,
) -> bool {
    let ranges = JoinRanges {
        left: lo..hi,
        right: 0..0,
    };
    let (mut saw_left, mut saw_right, mut saw_other) = (false, false, false);
    mark_sides(
        e,
        &ranges,
        subqueries,
        &mut saw_left,
        &mut saw_right,
        &mut saw_other,
    );
    saw_left && !saw_other
}
