mod support;

use coordinator_exec::Runtime;
use coordinator_expr::EvalExpr;
use coordinator_plan::{Plan, PlanNode, SetOp, SetOpKind};
use coordinator_types::{Collation, DataType, Value};

// ----- builders / harness --------------------------------------------------

/** An `Int64` value. */
fn vi(i: i64) -> Value {
    Value::Int64(i)
}

/** A `VALUES` leaf from literal rows (each inner `Vec` is one row of literals). */
fn values(rows: Vec<Vec<Value>>) -> PlanNode {
    PlanNode::Values {
        rows: rows
            .into_iter()
            .map(|r| r.into_iter().map(EvalExpr::Literal).collect())
            .collect(),
    }
}

fn set_op_typed(
    op: SetOpKind,
    left: PlanNode,
    right: PlanNode,
    types: Vec<DataType>,
    collations: Vec<Collation>,
) -> PlanNode {
    PlanNode::SetOp(SetOp {
        op,
        left: Box::new(left),
        right: Box::new(right),
        shared_input: None,
        column_types: types,
        column_collations: collations,
    })
}

fn set_op(op: SetOpKind, left: PlanNode, right: PlanNode, collations: Vec<Collation>) -> PlanNode {
    let types = collations
        .iter()
        .enumerate()
        .map(|(i, _)| {
            let first = [&left, &right].into_iter().find_map(|side| match side {
                PlanNode::Values { rows } => rows.iter().find_map(|r| match &r[i] {
                    EvalExpr::Literal(Value::String(_)) => Some(DataType::String),
                    EvalExpr::Literal(Value::Int64(_)) => Some(DataType::Int64),
                    _ => None,
                }),
                _ => None,
            });
            first.unwrap_or(DataType::Int64).make_nullable()
        })
        .collect();
    set_op_typed(op, left, right, types, collations)
}

fn run(root: PlanNode, result_columns: &[&str]) -> Vec<Vec<Value>> {
    let (mut session, cat) = support::database("");
    let plan = Plan {
        root,
        result_columns: result_columns.iter().map(|s| s.to_string()).collect(),
        result_types: vec![],
        ctes: vec![],
        subqueries: vec![],
        mutates: false,
        generated: vec![],
        triggers: vec![],
    };
    support::execute(&mut session, &cat, &plan, &mut Runtime::new()).unwrap()
}

/** The `Int64` payload of `v`; panics on any other value. */
fn int(v: &Value) -> i64 {
    match v {
        Value::Int64(i) => *i,
        other => panic!("expected Int64, got {other:?}"),
    }
}

/** The single-column integer projection of a result, for order-sensitive asserts. */
fn ints(rows: &[Vec<Value>]) -> Vec<i64> {
    rows.iter().map(|r| int(&r[0])).collect()
}

// ----- (1) UNION ALL: concatenate, keep every duplicate --------------------

#[test]
fn union_all_concatenates_and_keeps_duplicates_in_order() {
    // [(1),(2)] UNION ALL [(2),(3)] -> (1),(2),(2),(3): all left rows, then all right,
    // no dedup.
    let root = set_op(
        SetOpKind::UnionAll,
        values(vec![vec![vi(1)], vec![vi(2)]]),
        values(vec![vec![vi(2)], vec![vi(3)]]),
        vec![Collation::Binary],
    );
    let rows = run(root, &["x"]);
    assert_eq!(rows[0].len(), 1, "output width = input width");
    assert_eq!(ints(&rows), vec![1, 2, 2, 3]);
}

#[test]
fn union_all_empty_left_streams_right() {
    // An empty left latches `left_done` on the first pull and falls straight through to
    // the right: [] UNION ALL [(1),(2)] -> (1),(2).
    let root = set_op(
        SetOpKind::UnionAll,
        values(vec![]),
        values(vec![vec![vi(1)], vec![vi(2)]]),
        vec![Collation::Binary],
    );
    assert_eq!(ints(&run(root, &["x"])), vec![1, 2]);
}

// ----- (2) UNION DISTINCT: distinct, left-first order ----------------------

#[test]
fn union_dedups_keeping_left_first_appearance_order() {
    // [(1),(2),(2)] UNION [(2),(3)] -> (1),(2),(3): each distinct row once, in the
    // order it first appears scanning left then right.
    let root = set_op(
        SetOpKind::UnionDistinct,
        values(vec![vec![vi(1)], vec![vi(2)], vec![vi(2)]]),
        values(vec![vec![vi(2)], vec![vi(3)]]),
        vec![Collation::Binary],
    );
    let rows = run(root, &["x"]);
    assert_eq!(ints(&rows), vec![1, 2, 3]);
}

// ----- (3) UNION DISTINCT keys floats as the engine groups ------------------

/** A `VALUES` leaf of one `Float64` column. */
fn floats(values: &[f64]) -> PlanNode {
    self::values(values.iter().map(|&x| vec![Value::Float64(x)]).collect())
}

#[test]
fn union_keys_every_nan_as_one_value_and_signed_zeros_apart() {
    // [(nan),(0.0)] UNION [(-nan),(-0.0)] -> nan, 0.0, -0.0: every NaN is one row, while
    // UNION DISTINCT preserves the different bit patterns of 0.0 and -0.0.
    let root = set_op_typed(
        SetOpKind::UnionDistinct,
        floats(&[f64::NAN, 0.0]),
        floats(&[-f64::NAN, -0.0]),
        vec![DataType::Float64],
        vec![Collation::Binary],
    );
    let rows = run(root, &["x"]);
    assert_eq!(
        rows.len(),
        3,
        "nan and -nan dedup; 0.0 and -0.0 do not: {rows:?}"
    );
    assert!(
        matches!(rows[0][0], Value::Float64(x) if x.is_nan()),
        "left-first nan survives"
    );
}

// ----- (4) INTERSECT DISTINCT: distinct rows in BOTH, left order -----------

#[test]
fn intersect_keeps_distinct_rows_in_both_left_order() {
    // left [(3),(1),(2),(2)] INTERSECT right [(2),(3),(4)] -> (3),(2): rows present in
    // BOTH, distinct, in LEFT order. The order is DISCRIMINATING — the right lists 2
    // before 3, so an implementation that emitted in right order (or right-set
    // iteration order) would give (2),(3). Also pins exclusion (1 is not in the right)
    // and dedup (the repeated left 2 is emitted once).
    let root = set_op(
        SetOpKind::IntersectDistinct,
        values(vec![vec![vi(3)], vec![vi(1)], vec![vi(2)], vec![vi(2)]]),
        values(vec![vec![vi(2)], vec![vi(3)], vec![vi(4)]]),
        vec![Collation::Binary],
    );
    let rows = run(root, &["x"]);
    assert_eq!(ints(&rows), vec![3, 2]);
}

#[test]
fn intersect_with_empty_right_is_empty() {
    // Nothing is in the (empty) right set, so INTERSECT yields no rows.
    let root = set_op(
        SetOpKind::IntersectDistinct,
        values(vec![vec![vi(1)], vec![vi(2)]]),
        values(vec![]),
        vec![Collation::Binary],
    );
    assert!(run(root, &["x"]).is_empty());
}

#[test]
fn intersect_with_empty_left_is_empty() {
    // The right is still drained on the first pull, then the empty left yields nothing.
    let root = set_op(
        SetOpKind::IntersectDistinct,
        values(vec![]),
        values(vec![vec![vi(1)], vec![vi(2)]]),
        vec![Collation::Binary],
    );
    assert!(run(root, &["x"]).is_empty());
}

#[test]
fn intersect_matches_nan_but_not_the_other_signed_zero() {
    // [(nan)] INTERSECT [(-nan)] is one row; [(0.0)] INTERSECT [(-0.0)] is none.
    let nan = set_op_typed(
        SetOpKind::IntersectDistinct,
        floats(&[f64::NAN]),
        floats(&[-f64::NAN]),
        vec![DataType::Float64],
        vec![Collation::Binary],
    );
    assert_eq!(run(nan, &["x"]).len(), 1);
    let zero = set_op_typed(
        SetOpKind::IntersectDistinct,
        floats(&[0.0]),
        floats(&[-0.0]),
        vec![DataType::Float64],
        vec![Collation::Binary],
    );
    assert!(run(zero, &["x"]).is_empty());
}

// ----- (5) EXCEPT DISTINCT: distinct left rows not in right, left order ----

#[test]
fn except_keeps_distinct_left_rows_absent_from_right() {
    // [(1),(2),(3),(2)] EXCEPT [(2),(4)] -> (1),(3): left rows whose key is not in the
    // right, distinct, in left order.
    let root = set_op(
        SetOpKind::ExceptDistinct,
        values(vec![vec![vi(1)], vec![vi(2)], vec![vi(3)], vec![vi(2)]]),
        values(vec![vec![vi(2)], vec![vi(4)]]),
        vec![Collation::Binary],
    );
    let rows = run(root, &["x"]);
    assert_eq!(ints(&rows), vec![1, 3]);
}

#[test]
fn except_with_empty_right_returns_distinct_left() {
    // EXCEPT nothing still applies EXCEPT's DISTINCT: [(1),(1),(2)] -> (1),(2).
    let root = set_op(
        SetOpKind::ExceptDistinct,
        values(vec![vec![vi(1)], vec![vi(1)], vec![vi(2)]]),
        values(vec![]),
        vec![Collation::Binary],
    );
    let rows = run(root, &["x"]);
    assert_eq!(ints(&rows), vec![1, 2]);
}

#[test]
fn except_with_empty_left_is_empty() {
    // The right is drained on the first pull; the empty left then yields nothing.
    let root = set_op(
        SetOpKind::ExceptDistinct,
        values(vec![]),
        values(vec![vec![vi(1)]]),
        vec![Collation::Binary],
    );
    assert!(run(root, &["x"]).is_empty());
}

// ----- (5b) INTERSECT ALL / EXCEPT ALL: each right row matches one left row --

#[test]
fn except_all_removes_one_left_row_per_right_row() {
    // The engine: [1,2,1] EXCEPT ALL [1] is 2, 1 — the right 1 removes the FIRST left 1.
    let root = set_op(
        SetOpKind::ExceptAll,
        values(vec![vec![vi(1)], vec![vi(2)], vec![vi(1)]]),
        values(vec![vec![vi(1)]]),
        vec![Collation::Binary],
    );
    assert_eq!(ints(&run(root, &["x"])), vec![2, 1]);
}

#[test]
fn except_all_keeps_left_duplicates_the_right_does_not_cover() {
    // [1,1,1,2] EXCEPT ALL [1,1,3] -> 1, 2: two of the three 1s are removed.
    let root = set_op(
        SetOpKind::ExceptAll,
        values(vec![vec![vi(1)], vec![vi(1)], vec![vi(1)], vec![vi(2)]]),
        values(vec![vec![vi(1)], vec![vi(1)], vec![vi(3)]]),
        vec![Collation::Binary],
    );
    assert_eq!(ints(&run(root, &["x"])), vec![1, 2]);
}

#[test]
fn intersect_all_keeps_the_first_left_rows_up_to_the_right_count() {
    // The engine: [2,1,2,1] INTERSECT ALL [1,2] is 2, 1.
    let root = set_op(
        SetOpKind::IntersectAll,
        values(vec![vec![vi(2)], vec![vi(1)], vec![vi(2)], vec![vi(1)]]),
        values(vec![vec![vi(1)], vec![vi(2)]]),
        vec![Collation::Binary],
    );
    assert_eq!(ints(&run(root, &["x"])), vec![2, 1]);
}

#[test]
fn intersect_all_matches_null_rows_once_each() {
    // [NULL, NULL, 1] INTERSECT ALL [NULL] -> one NULL row.
    let root = set_op(
        SetOpKind::IntersectAll,
        values(vec![vec![Value::Null], vec![Value::Null], vec![vi(1)]]),
        values(vec![vec![Value::Null]]),
        vec![Collation::Binary],
    );
    let rows = run(root, &["x"]);
    assert_eq!(rows.len(), 1);
    assert!(rows[0][0].is_null());
}

// ----- (6) NULL dedup (self-equal for compound-select) ---------------------

#[test]
fn union_dedups_null_rows() {
    // [(NULL),(1)] UNION [(NULL)] -> (NULL),(1): two NULL rows are the SAME row for
    // compound-select dedup (unlike SQL `=`), so the second NULL collapses.
    let root = set_op(
        SetOpKind::UnionDistinct,
        values(vec![vec![Value::Null], vec![vi(1)]]),
        values(vec![vec![Value::Null]]),
        vec![Collation::Binary],
    );
    let rows = run(root, &["x"]);
    assert_eq!(rows.len(), 2, "the two NULL rows dedup to one");
    assert!(rows[0][0].is_null(), "the (left-first) NULL row survives");
    assert_eq!(int(&rows[1][0]), 1);
}

#[test]
fn intersect_treats_null_as_a_matchable_row() {
    // NULL is a normal self-equal key for compound-select, so a NULL row on both sides
    // intersects (this is NOT `NULL = NULL`, which SQL leaves unknown).
    let root = set_op(
        SetOpKind::IntersectDistinct,
        values(vec![vec![Value::Null], vec![vi(1)]]),
        values(vec![vec![Value::Null], vec![vi(2)]]),
        vec![Collation::Binary],
    );
    let rows = run(root, &["x"]);
    assert_eq!(rows.len(), 1, "only the NULL row is common");
    assert!(rows[0][0].is_null());
}

// ----- (8) multi-column rows dedup on the WHOLE row ------------------------

#[test]
fn union_dedups_on_the_whole_row() {
    // [(1,1),(1,2)] UNION [(1,1)] -> (1,1),(1,2): the right (1,1) matches the left
    // (1,1) on BOTH columns and drops; (1,2) shares only col0 and survives (a key that
    // used only the first column would wrongly merge them).
    let root = set_op(
        SetOpKind::UnionDistinct,
        values(vec![vec![vi(1), vi(1)], vec![vi(1), vi(2)]]),
        values(vec![vec![vi(1), vi(1)]]),
        vec![Collation::Binary, Collation::Binary],
    );
    let rows = run(root, &["a", "b"]);
    assert_eq!(rows.len(), 2, "only the fully-equal (1,1) row dedups");
    assert_eq!((int(&rows[0][0]), int(&rows[0][1])), (1, 1));
    assert_eq!((int(&rows[1][0]), int(&rows[1][1])), (1, 2));
}
