/*!
 * Greedy equijoin-connected leaf reordering for pure comma-join `FROM` clauses.
 */

use coordinator_catalog::Catalog;
use coordinator_sql::{BinaryOp, Expr, JoinKind, JoinOperator, JoinTree, TableOrSubquery};

use crate::bind::Source;

use super::resolve::{CorrelationOut, resolve_tree};

// ---------------------------------------------------------------------------
// Join reordering for a pure comma-join FROM.
//
// `FROM a, b, c, ...` is fully commutative and associative (every join is CROSS/inner),
// so ANY leaf order yields the same result SET. The order only decides how large the
// intermediate joins grow: joining along equijoin edges (each newly added table shares a
// `WHERE t.x = u.y` with an already-joined table) keeps every step bounded, while the
// textual order can force an enormous cartesian intermediate before a connecting table
// appears -- some generated queries join up to dozens of tables in random textual order, for
// which an unreordered plan is astronomically large.
//
// The leaves are reordered greedily into a connected order BEFORE the FROM is resolved,
// so the normal resolve/bind/build pipeline then runs unchanged in the better order
// (registers, scope, WHERE, and projection all bind fresh against the new order -- no
// register remapping needed). Only pure comma joins of plain tables are reordered;
// explicit joins, derived/parenthesized leaves and outer joins keep their written order.
// Correctness never depends on the chosen order -- commutativity guarantees the same rows
// -- so an imperfect graph analysis can only pick a slower order, never a wrong one.

/**
 * If `from` is a pure comma join of >= 3 plain table leaves, return a leaf-reordered
 * copy whose order joins along `where_ast` equijoin edges (greedy connected order); else
 * `None` (use the FROM as written). Reordering never changes the result set.
 */
pub(crate) fn reorder_comma_join(
    catalog: &dyn Catalog,
    from: &JoinTree,
    where_ast: &Expr,
    base_offset: usize,
) -> Option<JoinTree> {
    let leaves = comma_join_table_leaves(from)?;
    let n = leaves.len();
    // A 2-way comma join has only the identity/reverse order and no cartesian to defeat.
    if n < 3 {
        return None;
    }
    // Same ctx-free schema resolve the real pipeline runs, only to map a column reference
    // to the leaf that owns it. A shape mismatch (e.g. a coalesced source) bails safely.
    let mut sources: Vec<Source> = Vec::new();
    let mut coalesced = Vec::new();
    resolve_tree(
        catalog,
        &mut None,
        from,
        base_offset,
        None,
        CorrelationOut::default(),
        &mut sources,
        &mut coalesced,
    )
    .ok()?;
    if sources.len() != n || !coalesced.is_empty() {
        return None;
    }

    // Build the equijoin graph + per-leaf single-table filter counts from the WHERE.
    let mut conjuncts: Vec<&Expr> = Vec::new();
    flatten_and_ast(where_ast, &mut conjuncts);
    let mut adjacency: Vec<Vec<usize>> = vec![Vec::new(); n];
    let mut filter_score: Vec<u32> = vec![0; n];
    for c in conjuncts {
        if let Some((i, j)) = equijoin_leaves(c, &sources) {
            adjacency[i].push(j);
            adjacency[j].push(i);
            continue;
        }
        let mut refs = Vec::new();
        collect_column_leaves(c, &sources, &mut refs);
        refs.sort_unstable();
        refs.dedup();
        if refs.len() == 1 {
            filter_score[refs[0]] += 1;
        }
    }

    let order = greedy_join_order(n, &adjacency, &filter_score);
    // Identity order: nothing to gain, skip the rebuild.
    if order.iter().enumerate().all(|(k, &s)| k == s) {
        return None;
    }
    Some(rebuild_comma_join(&leaves, &order))
}

fn comma_join_table_leaves(from: &JoinTree) -> Option<Vec<&TableOrSubquery>> {
    let mut leaves = Vec::new();
    /** Push each comma-join table leaf of `t` onto `out`; `None` on any other shape. */
    fn walk<'a>(t: &'a JoinTree, out: &mut Vec<&'a TableOrSubquery>) -> Option<()> {
        match t {
            JoinTree::Table(tos) => {
                if matches!(tos, TableOrSubquery::Table { .. }) {
                    out.push(tos);
                    Some(())
                } else {
                    None
                }
            }
            JoinTree::Join {
                left,
                op,
                right,
                constraint,
            } => {
                if op.natural || op.kind != JoinKind::Comma || constraint.is_some() {
                    return None;
                }
                walk(left, out)?;
                if matches!(right, TableOrSubquery::Table { .. }) {
                    out.push(right);
                    Some(())
                } else {
                    None
                }
            }
        }
    }
    walk(from, &mut leaves)?;
    Some(leaves)
}

/** Rebuild a left-deep pure comma-join tree from `leaves` taken in `order`. */
fn rebuild_comma_join(leaves: &[&TableOrSubquery], order: &[usize]) -> JoinTree {
    let mut tree = JoinTree::Table(leaves[order[0]].clone());
    for &idx in &order[1..] {
        tree = JoinTree::Join {
            left: Box::new(tree),
            op: JoinOperator {
                natural: false,
                kind: JoinKind::Comma,
            },
            right: leaves[idx].clone(),
            constraint: None,
        };
    }
    tree
}

/** Split a raw WHERE expression's top-level `AND` chain into its leaf conjuncts. */
fn flatten_and_ast<'a>(e: &'a Expr, out: &mut Vec<&'a Expr>) {
    if let Expr::Binary {
        op: BinaryOp::And,
        left,
        right,
    } = e
    {
        flatten_and_ast(left, out);
        flatten_and_ast(right, out);
    } else {
        out.push(e);
    }
}

/**
 * If `c` is a plain `col = col` between two DIFFERENT comma-join leaves, return their
 * leaf indices (an equijoin edge). Only a bare `Column = Column` counts -- a coerced or
 * expression equality is not treated as a graph edge (it still runs, just does not steer
 * the order).
 */
fn equijoin_leaves(c: &Expr, sources: &[Source]) -> Option<(usize, usize)> {
    let Expr::Binary {
        op: BinaryOp::Eq,
        left,
        right,
    } = c
    else {
        return None;
    };
    let (
        Expr::Column {
            table: lt,
            name: ln,
            ..
        },
        Expr::Column {
            table: rt,
            name: rn,
            ..
        },
    ) = (left.as_ref(), right.as_ref())
    else {
        return None;
    };
    let li = column_leaf(lt, ln, sources)?;
    let ri = column_leaf(rt, rn, sources)?;
    (li != ri).then_some((li, ri))
}

/**
 * Resolve a raw column reference to the index of the comma-join leaf that owns it: a
 * qualified `t.col` matches the source whose exposed name is `t`; a bare `col` matches
 * the unique source that declares a column of that name (`None` if none or if ambiguous
 * -- an ambiguous or unresolved column simply does not steer the order).
 */
fn column_leaf(table: &Option<String>, name: &str, sources: &[Source]) -> Option<usize> {
    match table {
        Some(t) => sources
            .iter()
            .position(|s| s.exposed_name().eq_ignore_ascii_case(t)),
        None => {
            let mut found = None;
            for (i, s) in sources.iter().enumerate() {
                if s.column_names()
                    .iter()
                    .any(|c| c.eq_ignore_ascii_case(name))
                {
                    if found.is_some() {
                        return None; // ambiguous bare name -- do not attribute it
                    }
                    found = Some(i);
                }
            }
            found
        }
    }
}

/**
 * Best-effort collect of the leaf indices a conjunct references (for spotting a
 * single-table filter). Walks the common WHERE shapes and resolves each column; it does
 * NOT descend into a subquery (a different scope) and treats unhandled shapes as
 * contributing nothing. Under-collecting only weakens the ordering heuristic; it can
 * never make a wrong order (commutativity).
 */
fn collect_column_leaves(e: &Expr, sources: &[Source], out: &mut Vec<usize>) {
    match e {
        Expr::Column { table, name, .. } => {
            if let Some(i) = column_leaf(table, name, sources) {
                out.push(i);
            }
        }
        Expr::Unary { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::IsNull(expr)
        | Expr::NotNull(expr) => collect_column_leaves(expr, sources, out),
        Expr::Binary { left, right, .. } => {
            collect_column_leaves(left, sources, out);
            collect_column_leaves(right, sources, out);
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            collect_column_leaves(expr, sources, out);
            collect_column_leaves(low, sources, out);
            collect_column_leaves(high, sources, out);
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            collect_column_leaves(lhs, sources, out);
            collect_column_leaves(rhs, sources, out);
            if let Some(esc) = escape {
                collect_column_leaves(esc, sources, out);
            }
        }
        // The IN subject participates; the RHS (a value list or subquery) is left alone.
        Expr::In { expr, .. } => collect_column_leaves(expr, sources, out),
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            if let Some(o) = operand {
                collect_column_leaves(o, sources, out);
            }
            for (w, t) in whens {
                collect_column_leaves(w, sources, out);
                collect_column_leaves(t, sources, out);
            }
            if let Some(el) = else_expr {
                collect_column_leaves(el, sources, out);
            }
        }
        Expr::Parenthesized(items) => {
            for it in items {
                collect_column_leaves(it, sources, out);
            }
        }
        // Literal / BindParam / Raise carry no column; Subquery / Exists / Function are not
        // walked (a subquery is a separate scope; a function's args rarely steer ordering).
        _ => {}
    }
}

/**
 * Greedy connected join order over `n` leaves: repeatedly pick the not-yet-placed leaf
 * with the most equijoin edges to the already-placed set (ties broken by more single-
 * table filters, then higher degree, then lowest index). The first pick has no placed
 * neighbours, so it falls to the most-filtered / highest-degree leaf; a disconnected
 * component likewise restarts from its best leaf. Maximizing edges-to-placed keeps each
 * join a keyed (hash) join against the running result instead of a cartesian product.
 */
fn greedy_join_order(n: usize, adjacency: &[Vec<usize>], filter_score: &[u32]) -> Vec<usize> {
    let mut placed = Vec::with_capacity(n);
    let mut in_placed = vec![false; n];
    while placed.len() < n {
        let mut best: Option<(usize, (u32, u32, u32))> = None;
        for j in 0..n {
            if in_placed[j] {
                continue;
            }
            let conn = adjacency[j].iter().filter(|&&k| in_placed[k]).count() as u32;
            let key = (conn, filter_score[j], adjacency[j].len() as u32);
            // `>` keeps the FIRST (lowest-index) leaf on ties -> deterministic order.
            if best.is_none_or(|(_, bk)| key > bk) {
                best = Some((j, key));
            }
        }
        let (idx, _) = best.expect("an unplaced leaf exists while placed.len() < n");
        placed.push(idx);
        in_placed[idx] = true;
    }
    placed
}
