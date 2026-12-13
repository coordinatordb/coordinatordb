/*!
 * Compound SELECT (`UNION ALL` / `UNION DISTINCT` / `INTERSECT [ALL | DISTINCT]` /
 * `EXCEPT [ALL | DISTINCT]`): compile the operands and combine them into a tree of
 * [`PlanNode::SetOp`].
 *
 * each arm has its own `ORDER BY` and `LIMIT`, and the clauses after
 * the last arm are the last arm's: `a UNION ALL b ORDER BY x LIMIT 2` sorts and cuts
 * `b`, then appends it to `a`. Nothing sorts the compound itself, so its rows come in
 * the order the set operator emits them: the left rows, then the right ones (each
 * distinct row once, at its first appearance, for `UNION DISTINCT`), or the left rows
 * the right input keeps (`INTERSECT`, `EXCEPT`). A query sorts a whole compound from
 * outside, `SELECT * FROM (a UNION ALL b) ORDER BY x`.
 *
 * Delegation seam: [`compile_compound`] is the single entrypoint `compile_body`
 * routes a [`SelectBody::Compound`] through,
 * so the set-operation feature lands here rather than in the SELECT orchestrator.
 *
 * Shape: the parser groups the operators (`INTERSECT` first, then
 * `UNION` and `EXCEPT` from left to right), so the body is a binary tree whose leaves
 * are select cores and parenthesized queries. [`compile_setop_tree`] walks it by
 * borrowing each `&SelectBody` node, compiles each leaf as a standalone query with its
 * own ORDER BY/LIMIT, and keeps the leaves' plans apart from the operators
 * ([`ArmTree`]) until every column's type is known. The two operands of each operator
 * must have equal result width; the result column *names* come from the leftmost leaf
 * (the plan `SetOp` convention). A result column's type is the least supertype of that
 * column's types in every leaf, falling back to a `Variant` of them, as the engine
 * types its set operators (`SELECT 1 UNION ALL SELECT 'a'` is `Variant(String, UInt8)`),
 * and every leaf's columns are converted to it, so the set operations compare and emit
 * values of one type per column.
 *
 * Correlated subqueries: `base_offset` / `correlated_out` (see
 * [`crate::compile::select`]) are threaded UNCHANGED to EVERY leaf, so a compound that
 * is itself a correlated subquery places each leaf's own sources after the same outer
 * row and any leaf referencing an outer column marks the one shared correlation cell.
 */

use std::cell::{Cell, RefCell};

use coordinator_sql::{CompoundOp, SelectBody};
use coordinator_types::{
    CastMode, Collation, DataType, Error, ErrorCode, Result, SupertypeMode, least_supertype,
};

use crate::bind::Scope;
use crate::compile::select::{Relation, compile_operand, convert_columns};
use crate::plan::{PlanNode, SetOp, SetOpKind};
use crate::plan_ctx::PlanCtx;

/**
 * Compile a compound SELECT body (a [`SelectBody::Compound`]),
 * with an optional enclosing scope, into its plan tree and output column names.
 *
 * Each leaf sorts and limits its own rows (see the module docs); the compound adds no
 * `Sort` or `Limit` of its own. A leading `WITH` of the query is handled by the CTE
 * compiler before this runs; a parenthesized leaf compiles its own.
 *
 * # Arguments
 *
 * * `base_offset` / `correlated_out` / `correlated_cols_out` / `nondet_out` - The
 *   correlated-subquery seam (see [`crate::compile::select`]), forwarded to every leaf.
 * * `col_collations_out` - When `Some`, receives per-output comparison metadata
 *   for an enclosing compound. `None` entries select binary string equality.
 *
 * # Returns
 *
 * The [`Relation`]: the `SetOp` tree, the output column names, taken from the leftmost
 * leaf, and the column types (see the module docs).
 *
 * # Errors
 *
 * * `INTERNAL_ERROR` - `body` is not a compound (a mis-wired caller).
 * * `COLUMN_COUNT_MISMATCH` - two operands differ in width.
 * * `NO_COMMON_TYPE` - a column's types have no common type even as a `Variant`.
 * * `CANNOT_CONVERT_TYPE` - a leaf's column has no conversion to the common type.
 * * Any error compiling a leaf, its ORDER BY and LIMIT included, propagates unchanged.
 */
#[allow(clippy::too_many_arguments)]
pub fn compile_compound(
    ctx: &mut PlanCtx,
    body: &SelectBody,
    parent: Option<&Scope>,
    base_offset: usize,
    correlated_out: Option<&Cell<bool>>,
    correlated_cols_out: Option<&RefCell<Vec<usize>>>,
    nondet_out: Option<&Cell<bool>>,
    col_collations_out: Option<&RefCell<Vec<Option<Collation>>>>,
) -> Result<Relation> {
    // `compile_body` only routes a Compound body here; anything else means a mis-wired
    // caller. Fail closed (in every build) rather than silently compile a lone operand as
    // if it were a compound.
    if !matches!(body, SelectBody::Compound { .. }) {
        return Err(Error::internal(
            "compile_compound called on a non-compound SELECT body",
        ));
    }
    let seam = Seam {
        parent,
        base_offset,
        correlated_out,
        correlated_cols_out,
        nondet_out,
    };
    // Each leaf brings its own ORDER BY / LIMIT. Comparison metadata is propagated
    // separately from the output types; absent entries select binary equality.
    let SetOpTree {
        tree,
        names,
        col_up,
        arm_types,
    } = compile_setop_tree(ctx, body, &seam)?;
    let types = arm_types
        .iter()
        .map(|column| least_supertype(column, SupertypeMode::Variant))
        .collect::<Result<Vec<_>>>()?;
    let mut next_arm = 0;
    let node = convert_arms(tree, &mut next_arm, &arm_types, &types)?;
    debug_assert_eq!(
        col_up.len(),
        names.len(),
        "one column collation per output column"
    );

    // Forward comparison metadata when this compound is an operand of another.
    if let Some(out) = col_collations_out {
        *out.borrow_mut() = col_up;
    }
    Ok(Relation { node, names, types })
}

/** The correlated-subquery seam every leaf of a compound is compiled with. */
struct Seam<'a> {
    /** The enclosing scope a name may resolve through, or `None` at top level. */
    parent: Option<&'a Scope<'a>>,
    /** Register where each leaf's own FROM sources start. */
    base_offset: usize,
    /** Set when a name resolves through `parent`. */
    correlated_out: Option<&'a Cell<bool>>,
    /** Receives the registers of the outer columns a leaf reads. */
    correlated_cols_out: Option<&'a RefCell<Vec<usize>>>,
    /** Set when a non-deterministic expression is bound. */
    nondet_out: Option<&'a Cell<bool>>,
}

/**
 * The set operators of a compiled compound over its compiled leaves, kept apart until
 * the column types are known: a leaf may itself compile to a `SetOp` (a parenthesized
 * compound), and only this tree tells it from an operator of this compound.
 */
#[allow(clippy::large_enum_variant)]
enum ArmTree {
    /** A compiled leaf, its columns not converted yet. */
    Arm(PlanNode),
    /** An operator over two operands. */
    Op {
        /** The set operator. */
        op: SetOpKind,
        /** The left operand. */
        left: Box<ArmTree>,
        /** The right operand. */
        right: Box<ArmTree>,
        /** The per-column collation its comparisons use. */
        column_collations: Vec<Collation>,
    },
}

/**
 * Build the plan of `tree`, converting every leaf, in leaf order from `next_arm`, to the
 * compound's column types `to`, and giving every `SetOp` those types. `arm_types` holds
 * each column's type in every leaf, in leaf order.
 *
 * # Errors
 *
 * * `CANNOT_CONVERT_TYPE` - a leaf's column has no conversion to its compound type.
 */
fn convert_arms(
    tree: ArmTree,
    next_arm: &mut usize,
    arm_types: &[Vec<DataType>],
    to: &[DataType],
) -> Result<PlanNode> {
    match tree {
        ArmTree::Arm(node) => {
            let k = *next_arm;
            *next_arm += 1;
            let from = arm_types
                .iter()
                .map(|column| column[k].clone())
                .collect::<Vec<_>>();
            convert_columns(node, &from, to, CastMode::Cast)
        }
        ArmTree::Op {
            op,
            left,
            right,
            column_collations,
        } => {
            let left = convert_arms(*left, next_arm, arm_types, to)?;
            let right = convert_arms(*right, next_arm, arm_types, to)?;
            Ok(PlanNode::SetOp(SetOp {
                op,
                left: Box::new(left),
                right: Box::new(right),
                shared_input: None,
                column_types: to.to_vec(),
                column_collations,
            }))
        }
    }
}

/** A compiled compound body, as [`compile_setop_tree`] returns it. */
struct SetOpTree {
    /** The operators over the compiled leaves. */
    tree: ArmTree,
    /** The output column names, from the leftmost leaf. */
    names: Vec<String>,
    /** Per-output comparison metadata; absent entries select binary string equality. */
    col_up: Vec<Option<Collation>>,
    /** Each output column's type in every leaf, in leaf order. */
    arm_types: Vec<Vec<DataType>>,
}

fn compile_setop_tree(ctx: &mut PlanCtx, body: &SelectBody, seam: &Seam) -> Result<SetOpTree> {
    let SelectBody::Compound { op, left, right } = body else {
        // A leaf: a select core or a parenthesized query, with its own ORDER BY / LIMIT.
        // Collect its equality metadata independently of locale-aware ORDER BY.
        let col_cells = RefCell::new(Vec::new());
        let Relation { node, names, types } = compile_operand(
            ctx,
            body,
            seam.parent,
            seam.base_offset,
            seam.correlated_out,
            seam.correlated_cols_out,
            seam.nondet_out,
            Some(&col_cells),
        )?;
        let col_up = col_cells.into_inner();
        debug_assert_eq!(
            col_up.len(),
            names.len(),
            "one column collation per output column for a compound leaf"
        );
        let arm_types = types.into_iter().map(|t| vec![t]).collect();
        return Ok(SetOpTree {
            tree: ArmTree::Arm(node),
            names,
            col_up,
            arm_types,
        });
    };

    // Left first (source-order ctx threading).
    let SetOpTree {
        tree: left_tree,
        names,
        col_up: left_up,
        mut arm_types,
    } = compile_setop_tree(ctx, left, seam)?;
    let SetOpTree {
        tree: right_tree,
        names: right_names,
        col_up: right_up,
        arm_types: right_types,
    } = compile_setop_tree(ctx, right, seam)?;

    // Both operands must have the same result width; the output width IS that width, and
    // the result names come from the LEFT operand.
    if names.len() != right_names.len() {
        return Err(Error::new(
            ErrorCode::ColumnCountMismatch,
            format!(
                "SELECTs to the left and right of {} do not have the same number of result columns",
                op_name(*op)
            ),
        ));
    }
    let width = names.len();
    for (column, right_column) in arm_types.iter_mut().zip(right_types) {
        column.extend(right_column);
    }
    debug_assert_eq!(left_up.len(), width, "left operand collation vec width");
    debug_assert_eq!(right_up.len(), width, "right operand collation vec width");

    // Combine per-column collations across operands; conflicting non-binary locales
    // fail with `BAD_COLLATION`.
    let mut col_up: Vec<Option<Collation>> = Vec::with_capacity(width);
    for i in 0..width {
        let combined = crate::bind::scope::combine_collations(
            left_up[i].unwrap_or(Collation::Binary),
            right_up[i].unwrap_or(Collation::Binary),
        )?;
        col_up.push((!combined.is_binary()).then_some(combined));
    }
    // The whole-row comparison of every operator but `UNION ALL` applies exactly this per
    // column via `row_key` in the executor. `UNION ALL` never compares rows, so its vector
    // is unused, but a correctly-sized one is still supplied.
    let column_collations: Vec<Collation> = col_up
        .iter()
        .map(|c| c.unwrap_or(Collation::Binary))
        .collect();

    Ok(SetOpTree {
        tree: ArmTree::Op {
            op: set_op_kind(*op),
            left: Box::new(left_tree),
            right: Box::new(right_tree),
            column_collations,
        },
        names,
        col_up,
        arm_types,
    })
}

/** The spelling of the compound operator, for error texts. */
pub(crate) fn op_name(op: CompoundOp) -> &'static str {
    match op {
        CompoundOp::UnionAll => "UNION ALL",
        CompoundOp::UnionDistinct => "UNION DISTINCT",
        CompoundOp::IntersectAll => "INTERSECT",
        CompoundOp::IntersectDistinct => "INTERSECT DISTINCT",
        CompoundOp::ExceptAll => "EXCEPT",
        CompoundOp::ExceptDistinct => "EXCEPT DISTINCT",
    }
}

/** Map the parsed compound operator to the plan's [`SetOpKind`]. */
fn set_op_kind(op: CompoundOp) -> SetOpKind {
    match op {
        CompoundOp::UnionAll => SetOpKind::UnionAll,
        CompoundOp::UnionDistinct => SetOpKind::UnionDistinct,
        CompoundOp::IntersectAll => SetOpKind::IntersectAll,
        CompoundOp::IntersectDistinct => SetOpKind::IntersectDistinct,
        CompoundOp::ExceptAll => SetOpKind::ExceptAll,
        CompoundOp::ExceptDistinct => SetOpKind::ExceptDistinct,
    }
}

#[cfg(test)]
mod tests {
    // `super::*` re-exports the module's own imports, so `Collation`, `Error`,
    // `PlanNode`, `SetOp`, and `SetOpKind` are already in scope here; only the

    // are new.
    use super::*;

    use coordinator_catalog::{Catalog, ColumnDef, StorageBinding, TableDef};
    use coordinator_expr::{EvalExpr, SortKey};
    use coordinator_sql::parse;

    use crate::plan::Plan;
    use crate::{Planner, QueryPlanner};

    use coordinator_catalog::CatalogSnapshot as TestCatalog;

    /** The nullable 64-bit integer the tests use for an untyped-number column. */
    const INT: &str = "Nullable(Int64)";
    /** The nullable string the tests use for a text column. */
    const TEXT: &str = "Nullable(String)";

    /** A column `name` of the type named `ty`, with an optional `COLLATE` name. */
    fn col(name: &str, ty: &str) -> ColumnDef {
        ColumnDef {
            ..ColumnDef::new(name, coordinator_types::DataType::from_name(ty).unwrap())
        }
    }

    fn tdef(name: &str, columns: Vec<ColumnDef>) -> TableDef {
        TableDef {
            name: name.to_string(),
            columns,

            checks: Vec::new(),
            constraints: Default::default(),
            storage: StorageBinding::default(),
        }
    }

    fn cat_t() -> TestCatalog {
        TestCatalog::single(
            coordinator_types::DatabaseId::DEFAULT,
            vec![tdef(
                "t",
                vec![col("a", INT), col("b", TEXT), col("c", TEXT)],
            )],
        )
    }

    /** Plan the first statement of `sql` against `cat`. */
    fn plan_sql(sql: &str, cat: &dyn Catalog) -> Result<Plan> {
        let ast = parse(sql)?;
        let stmt = ast.statements.first().expect("expected one statement");
        QueryPlanner::new().plan(stmt, cat)
    }

    // -----------------------------------------------------------------------
    // Matchers.
    // -----------------------------------------------------------------------

    /** `n` as a [`SetOp`], panicking on any other node. */
    fn expect_setop(n: &PlanNode) -> &SetOp {
        match n {
            PlanNode::SetOp(s) => s,
            other => panic!("expected SetOp, got {other:?}"),
        }
    }

    /** A `Project`'s output width (= number of projected columns). */
    fn project_width(n: &PlanNode) -> usize {
        match n {
            PlanNode::Project { exprs, .. } => exprs.len(),
            other => panic!("expected Project, got {other:?}"),
        }
    }

    /** The one expression of a single-column `Project`, panicking otherwise. */
    fn single_column(n: &PlanNode) -> &EvalExpr {
        match n {
            PlanNode::Project { exprs, .. } => {
                assert_eq!(exprs.len(), 1, "expected a single projected column");
                &exprs[0]
            }
            other => panic!("expected Project, got {other:?}"),
        }
    }

    /**
     * The register a single-column arm reads, looking through the conversion that gives
     * the arm the compound's common type (`Variant(Int64, String)` for `a` with `b`).
     */
    fn arm_column(n: &PlanNode) -> usize {
        match single_column(n) {
            EvalExpr::Column(i) => *i,
            EvalExpr::Cast { operand, .. } => match operand.as_ref() {
                EvalExpr::Column(i) => *i,
                other => panic!("expected a converted column, got {other:?}"),
            },
            other => panic!("expected a column, got {other:?}"),
        }
    }

    // -----------------------------------------------------------------------
    // SetOp kind + width + names.
    // -----------------------------------------------------------------------

    #[test]
    fn union_makes_a_setop_with_equal_width_children() {
        let cat = cat_t();
        let plan = plan_sql("SELECT a FROM t UNION DISTINCT SELECT a FROM t", &cat).unwrap();
        let s = expect_setop(&plan.root);
        assert!(matches!(s.op, SetOpKind::UnionDistinct));
        assert_eq!(
            project_width(&s.left),
            project_width(&s.right),
            "arms must be equal width"
        );
        assert_eq!(project_width(&s.left), 1);
        assert_eq!(
            s.column_collations.len(),
            1,
            "one collation per output column"
        );
        // Result names come from the LEFT arm.
        assert_eq!(plan.result_columns, vec!["a".to_string()]);
    }

    #[test]
    fn each_operator_maps_to_its_setop_kind() {
        let cat = cat_t();
        // A bare INTERSECT or EXCEPT is the ALL form.
        let cases = [
            (
                "SELECT a FROM t UNION DISTINCT SELECT a FROM t",
                SetOpKind::UnionDistinct,
            ),
            (
                "SELECT a FROM t UNION ALL SELECT a FROM t",
                SetOpKind::UnionAll,
            ),
            (
                "SELECT a FROM t INTERSECT SELECT a FROM t",
                SetOpKind::IntersectAll,
            ),
            (
                "SELECT a FROM t INTERSECT ALL SELECT a FROM t",
                SetOpKind::IntersectAll,
            ),
            (
                "SELECT a FROM t INTERSECT DISTINCT SELECT a FROM t",
                SetOpKind::IntersectDistinct,
            ),
            (
                "SELECT a FROM t EXCEPT SELECT a FROM t",
                SetOpKind::ExceptAll,
            ),
            (
                "SELECT a FROM t EXCEPT ALL SELECT a FROM t",
                SetOpKind::ExceptAll,
            ),
            (
                "SELECT a FROM t EXCEPT DISTINCT SELECT a FROM t",
                SetOpKind::ExceptDistinct,
            ),
        ];
        for (sql, want) in cases {
            let plan = plan_sql(sql, &cat).unwrap();
            let s = expect_setop(&plan.root);
            // `SetOpKind` has no `PartialEq`; compare enum discriminants.
            assert_eq!(
                std::mem::discriminant(&s.op),
                std::mem::discriminant(&want),
                "{sql}: expected {want:?}, got {:?}",
                s.op
            );
        }
    }

    // -----------------------------------------------------------------------
    // Nesting: `a UNION DISTINCT b UNION DISTINCT c` == `(a UNION DISTINCT b) UNION
    // DISTINCT c`, and INTERSECT binds tighter.
    // -----------------------------------------------------------------------

    #[test]
    fn three_way_union_nests_left_associatively() {
        let cat = cat_t();
        let plan = plan_sql(
            "SELECT a FROM t UNION DISTINCT SELECT b FROM t UNION DISTINCT SELECT c FROM t",
            &cat,
        )
        .unwrap();
        let outer = expect_setop(&plan.root);
        assert!(matches!(outer.op, SetOpKind::UnionDistinct));
        // The OUTER right child is the last arm, `c` (Column(2)).
        assert!(
            arm_column(&outer.right) == 2,
            "outer right arm is `c` (Column 2)"
        );
        // The OUTER left child is the nested `(a UNION DISTINCT b)`.
        let inner = expect_setop(&outer.left);
        assert!(matches!(inner.op, SetOpKind::UnionDistinct));
        assert!(arm_column(&inner.left) == 0, "inner left is `a`");
        assert!(arm_column(&inner.right) == 1, "inner right is `b`");
        // Names still come from the leftmost arm; the type is the arms' common type.
        assert_eq!(plan.result_columns, vec!["a".to_string()]);
        assert_eq!(plan.result_types[0].to_string(), "Variant(Int64, String)");
    }

    #[test]
    fn a_mixed_compound_groups_as_in_reference() {
        // INTERSECT binds tighter than UNION and EXCEPT, which share one level and group
        // from the left: `a UNION DISTINCT b INTERSECT c EXCEPT a` is
        // `(a UNION DISTINCT (b INTERSECT c)) EXCEPT a`.
        let cat = cat_t();
        let plan = plan_sql(
            "SELECT a FROM t UNION DISTINCT SELECT b FROM t INTERSECT SELECT c FROM t EXCEPT SELECT a FROM t",
            &cat,
        )
        .unwrap();
        // Outermost: EXCEPT, right arm the last `a` (Column 0).
        let except = expect_setop(&plan.root);
        assert!(matches!(except.op, SetOpKind::ExceptAll));
        assert!(
            arm_column(&except.right) == 0,
            "outermost right is last `a`"
        );
        // Its left: UNION DISTINCT of `a` and `b INTERSECT c`.
        let union = expect_setop(&except.left);
        assert!(matches!(union.op, SetOpKind::UnionDistinct));
        assert!(arm_column(&union.left) == 0, "union left is `a`");
        let intersect = expect_setop(&union.right);
        assert!(matches!(intersect.op, SetOpKind::IntersectAll));
        assert!(arm_column(&intersect.left) == 1, "intersect left is `b`");
        assert!(arm_column(&intersect.right) == 2, "intersect right is `c`");
        // Names still come from the leftmost arm; the type is the arms' common type.
        assert_eq!(plan.result_columns, vec!["a".to_string()]);
        assert_eq!(plan.result_types[0].to_string(), "Variant(Int64, String)");
    }

    #[test]
    fn a_parenthesized_operand_is_a_whole_query() {
        let cat = cat_t();
        // A parenthesized compound on the right is one operand of the outer operator.
        let plan = plan_sql(
            "SELECT a FROM t UNION ALL (SELECT b FROM t UNION DISTINCT SELECT c FROM t)",
            &cat,
        )
        .unwrap();
        let outer = expect_setop(&plan.root);
        assert!(matches!(outer.op, SetOpKind::UnionAll));
        assert!(arm_column(&outer.left) == 0, "outer left is `a`");
        // the operand unites its own arms in their common type, and the
        // outer operator converts its result to the outer common type.
        assert_eq!(plan.result_types[0].to_string(), "Variant(Int64, String)");
        let inner = match outer.right.as_ref() {
            PlanNode::Project { input, .. } => expect_setop(input),
            other => panic!("expected the conversion of the operand, got {other:?}"),
        };
        assert!(matches!(inner.op, SetOpKind::UnionDistinct));
        assert_eq!(inner.column_types[0].to_string(), "Nullable(String)");
        // A parenthesized operand may have its own WITH and its own LIMIT.
        let plan = plan_sql(
            "(WITH w AS (SELECT a FROM t) SELECT a FROM w LIMIT 1) UNION ALL SELECT a FROM t",
            &cat,
        )
        .unwrap();
        let outer = expect_setop(&plan.root);
        assert!(
            matches!(outer.left.as_ref(), PlanNode::Limit { .. }),
            "the first operand keeps its LIMIT"
        );
        assert_eq!(plan.ctes.len(), 1, "the operand's CTE is registered");
    }

    // -----------------------------------------------------------------------
    // Width mismatch is a loud error.
    // -----------------------------------------------------------------------

    #[test]
    fn width_mismatch_is_a_loud_error() {
        let cat = cat_t();
        let err = plan_sql("SELECT a FROM t UNION DISTINCT SELECT a, b FROM t", &cat).unwrap_err();
        assert_eq!(
            err.error_code(),
            ErrorCode::ColumnCountMismatch,
            "got {err:?}"
        );
        let m = err.message();
        assert!(
            m.contains("do not have the same number of result columns"),
            "got {m:?}"
        );
    }

    #[test]
    fn width_mismatch_names_the_operator() {
        let cat = cat_t();
        let err = plan_sql("SELECT a FROM t EXCEPT SELECT a, b FROM t", &cat).unwrap_err();
        assert_eq!(
            err.error_code(),
            ErrorCode::ColumnCountMismatch,
            "got {err:?}"
        );
        let m = err.message();
        assert!(m.contains("EXCEPT"), "operator named in error; got {m:?}");
    }

    #[test]
    fn width_mismatch_left_wider_is_also_a_loud_error() {
        // The arity check is symmetric on width (`!=`, not `<`): a WIDER left arm must
        // error too. This is the mirror of the narrower-left cases above and guards
        // against a `<`-instead-of-`!=` regression that would only catch one direction.
        let cat = cat_t();
        let err = plan_sql("SELECT a, b FROM t UNION ALL SELECT a FROM t", &cat).unwrap_err();
        assert_eq!(
            err.error_code(),
            ErrorCode::ColumnCountMismatch,
            "got {err:?}"
        );
        let m = err.message();
        assert!(
            m.contains("do not have the same number of result columns"),
            "got {m:?}"
        );
    }

    // -----------------------------------------------------------------------
    // Each arm has its own ORDER BY / LIMIT; the compound has none.
    // -----------------------------------------------------------------------

    /** The keys of the `Sort` that orders an arm: `n` itself, or under the `Project` that drops hidden keys. */
    fn arm_sort_keys(n: &PlanNode) -> &[SortKey] {
        match n {
            PlanNode::Sort { keys, .. } => keys,
            PlanNode::Project { input, .. } => arm_sort_keys(input),
            other => panic!("expected a sorted arm, got {other:?}"),
        }
    }

    #[test]
    fn the_order_by_after_the_last_arm_sorts_that_arm() {
        let cat = cat_t();
        let plan = plan_sql(
            "SELECT b FROM t UNION ALL SELECT b FROM t ORDER BY b DESC",
            &cat,
        )
        .unwrap();
        // Nothing sorts the compound: its root is the set operation.
        let s = expect_setop(&plan.root);
        assert!(
            matches!(s.left.as_ref(), PlanNode::Project { .. }),
            "the first arm is not sorted"
        );
        let keys = arm_sort_keys(&s.right);
        assert_eq!(keys.len(), 1);
        assert!(keys[0].desc);
    }

    #[test]
    fn the_last_arm_sorts_by_its_own_names() {
        let cat = cat_t();
        // `c` is not a result column: the last arm sorts by it as any SELECT does.
        let plan = plan_sql("SELECT b FROM t UNION ALL SELECT b FROM t ORDER BY c", &cat).unwrap();
        let s = expect_setop(&plan.root);
        assert_eq!(
            arm_sort_keys(&s.right)[0].collation,
            Collation::Binary,
            "the column's collation"
        );
        // The first arm's alias is not a name of the last arm.
        let err = plan_sql(
            "SELECT a AS x FROM t UNION ALL SELECT a AS y FROM t ORDER BY x",
            &cat,
        )
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::UnknownColumn);
    }

    #[test]
    fn an_earlier_arm_keeps_its_own_order_by_and_limit() {
        let cat = cat_t();
        let plan = plan_sql(
            "SELECT a FROM t ORDER BY a DESC LIMIT 1 UNION ALL SELECT a FROM t LIMIT 2",
            &cat,
        )
        .unwrap();
        let s = expect_setop(&plan.root);
        match s.left.as_ref() {
            PlanNode::Limit { input, .. } => assert!(arm_sort_keys(input)[0].desc),
            other => panic!("expected the first arm under its Limit, got {other:?}"),
        }
        assert!(
            matches!(s.right.as_ref(), PlanNode::Limit { .. }),
            "the LIMIT is the last arm's"
        );
    }

    #[test]
    fn a_deduplicating_compound_is_not_sorted() {
        let cat = cat_t();
        for sql in [
            "SELECT a FROM t UNION DISTINCT SELECT a FROM t",
            "SELECT a FROM t INTERSECT DISTINCT SELECT a FROM t",
            "SELECT a FROM t EXCEPT DISTINCT SELECT a FROM t",
        ] {
            let plan = plan_sql(sql, &cat).unwrap();
            expect_setop(&plan.root);
        }
    }

    // -----------------------------------------------------------------------
    // No-FROM cores still compound (the smallest end-to-end shape).
    // -----------------------------------------------------------------------

    #[test]
    fn no_from_selects_compound() {
        let cat = TestCatalog::single(coordinator_types::DatabaseId::DEFAULT, vec![]);
        let plan = plan_sql("SELECT 1 UNION DISTINCT SELECT 2", &cat).unwrap();
        let s = expect_setop(&plan.root);
        assert!(matches!(s.op, SetOpKind::UnionDistinct));
        assert_eq!(s.column_collations.len(), 1);
        // The output column is named after the LEFT arm's literal.
        assert_eq!(plan.result_columns, vec!["1".to_string()]);
    }
}
