mod support;
use coordinator_storage::StorageSession;

use std::sync::Arc;

use coordinator_catalog::CatalogSnapshot;
use coordinator_exec::Runtime;
use coordinator_expr::EvalExpr;
use coordinator_plan::{
    CtePlan, Join, JoinStrategy, JoinType, Plan, PlanNode, RowBound, RowCount, SetOp, SetOpKind,
};
use coordinator_types::{
    ArgType, ArithSource, ArithmeticOp, Collation, CompareSource, ComparisonOp, DataType,
    ErrorCode, Value,
};

// ----- harness -------------------------------------------------------------

fn empty_db() -> (StorageSession, CatalogSnapshot) {
    support::database("")
}

/** Drain a plan to completion and collect the result rows. */
fn run(plan: &Plan, cat: &CatalogSnapshot, session: &mut StorageSession) -> Vec<Vec<Value>> {
    support::execute(session, cat, plan, &mut Runtime::new()).unwrap()
}

/**
 * Drive the plan expecting a failure somewhere on the pull path (build or a later
 * `next_row`). Returns the `Result` so a test can assert `is_err` — and, crucially,
 * that the engine does not panic.
 */
fn run_err(
    plan: &Plan,
    cat: &CatalogSnapshot,
    session: &mut StorageSession,
) -> coordinator_types::Result<()> {
    support::execute(session, cat, plan, &mut Runtime::new()).map(|_| ())
}

// ----- expr / plan builders ------------------------------------------------

/** An expression reading register `i` of the current row. */
fn col(i: usize) -> EvalExpr {
    EvalExpr::Column(i)
}

/** An `Int64` value. */
fn int(i: i64) -> Value {
    Value::Int64(i)
}

/** An integer literal expression. */
fn lit(i: i64) -> EvalExpr {
    EvalExpr::Literal(int(i))
}

/** The `Int64` payload of `v`; panics on any other value. */
fn as_int(v: &Value) -> i64 {
    match v {
        Value::Int64(i) => *i,
        other => panic!("expected Int64, got {other:?}"),
    }
}

/** The single-column integer contents of a result set, in row order. */
fn col0_ints(rows: &[Vec<Value>]) -> Vec<i64> {
    rows.iter().map(|r| as_int(&r[0])).collect()
}

/**
 * The arithmetic expression `left <op> right` over two `Int64` operands, whose result
 * is `Int64` for every operator these tests use (`+`, `*`, `%`).
 */
fn arith(op: ArithmeticOp, left: EvalExpr, right: EvalExpr) -> EvalExpr {
    let ty = DataType::Int64;
    let call = ArithSource::dispatch(op, ArgType::column(&ty), ArgType::column(&ty))
        .expect("Int64 arithmetic");
    assert_eq!(call.result_type(), &ty, "Int64 {op:?} Int64 stays Int64");
    EvalExpr::Arith {
        op,
        call: Arc::new(call),
        left: Box::new(left),
        right: Box::new(right),
    }
}

/** `left <op> value` (three-valued) over an `Int64` column under BINARY. */
fn compare(op: ComparisonOp, left: EvalExpr, value: i64) -> EvalExpr {
    let ty = DataType::Int64;
    let call = CompareSource::dispatch(
        op,
        Collation::Binary,
        ArgType::column(&ty),
        ArgType::constant(&ty),
    )
    .expect("comparable types");
    EvalExpr::Compare {
        op,
        null_safe: false,
        call: Arc::new(call),
        left: Box::new(left),
        right: Box::new(lit(value)),
    }
}

/** `left < value` (three-valued), the stopping predicate of the counter recursion. */
fn lt(left: EvalExpr, value: i64) -> EvalExpr {
    compare(ComparisonOp::Less, left, value)
}

/** `left > value` (three-valued). */
fn gt(left: EvalExpr, value: i64) -> EvalExpr {
    compare(ComparisonOp::Greater, left, value)
}

/** A `Values` node of single-column integer rows. */
fn values_ints(vals: &[i64]) -> PlanNode {
    PlanNode::Values {
        rows: vals.iter().map(|&i| vec![lit(i)]).collect(),
    }
}

/** A `Project` node evaluating `exprs` over each `input` row. */
fn project(input: PlanNode, exprs: Vec<EvalExpr>) -> PlanNode {
    PlanNode::Project {
        input: Box::new(input),
        types: vec![DataType::Int64; exprs.len()],
        exprs,
    }
}

/** A `Filter` node keeping the `input` rows where `predicate` is true. */
fn filter(input: PlanNode, predicate: EvalExpr) -> PlanNode {
    PlanNode::Filter {
        input: Box::new(input),
        predicate,
    }
}

/** A scan of CTE `id`'s materialized rows. */
fn cte_scan(id: usize, column_count: usize) -> PlanNode {
    PlanNode::CteScan { id, column_count }
}

/** A scan of the current recursive-step frontier. */
fn recursive_scan(column_count: usize) -> PlanNode {
    PlanNode::RecursiveScan { column_count }
}

/** A non-recursive CTE that is run once and buffered. */
fn materialized(name: &str, column_count: usize, body: PlanNode) -> CtePlan {
    CtePlan::Materialized {
        name: name.to_string(),
        column_count,
        body,
    }
}

/** A recursive CTE: `seed`, then repeated `step` rounds, every row kept. */
fn recursive(name: &str, column_count: usize, seed: PlanNode, step: PlanNode) -> CtePlan {
    CtePlan::Recursive {
        name: name.to_string(),
        column_count,
        seed,
        step,
        distinct: false,
    }
}

/**
 * A `LIMIT`/`OFFSET` node over `input` (integer-literal bounds), the outer-query shape
 * that must bound an otherwise-infinite recursive `CteScan` by stopping its pulls.
 */
fn limit_node(input: PlanNode, limit: Option<i64>, offset: Option<i64>) -> PlanNode {
    PlanNode::Limit {
        input: Box::new(input),
        limit: limit.map(|n| RowBound::Known(RowCount::from_value(&int(n), "LIMIT").unwrap())),
        offset: offset.map(|n| RowBound::Known(RowCount::from_value(&int(n), "OFFSET").unwrap())),
        tie_keys: Vec::new(),
    }
}

fn cross_nl_join(
    left: PlanNode,
    left_width: usize,
    right: PlanNode,
    right_width: usize,
) -> PlanNode {
    PlanNode::Join(Join {
        left: Box::new(left),
        left_width,
        right: Box::new(right),
        right_width,
        join_type: JoinType::Cross,
        on: None,
        strategy: JoinStrategy::NestedLoop,
        left_fill: Vec::new(),
        right_fill: Vec::new(),
        runtime_filters: Vec::new(),
    })
}

/**
 * `left UNION ALL right` (single `Int64` column output). Lets a plan reference a CTE from
 * two scan sites, or a recursive step branch into two `RecursiveScan` reads.
 */
fn union_all(left: PlanNode, right: PlanNode) -> PlanNode {
    PlanNode::SetOp(SetOp {
        op: SetOpKind::UnionAll,
        left: Box::new(left),
        right: Box::new(right),
        shared_input: None,
        column_types: vec![DataType::Int64],
        column_collations: vec![Collation::Binary],
    })
}

/** A [`Plan`] over `root` carrying `ctes`, with no result column names. */
fn plan_with_ctes(root: PlanNode, ctes: Vec<CtePlan>) -> Plan {
    Plan {
        root,
        result_columns: Vec::new(),
        result_types: Vec::new(),
        ctes,
        subqueries: Vec::new(),
        mutates: false,
        generated: Vec::new(),
        triggers: Vec::new(),
    }
}

// ----- (1) materialized CTE: run body once, stream the buffered rows -------

#[test]
fn materialized_scan_streams_body_rows() {
    // WITH c AS (VALUES (1),(2),(3)) SELECT * FROM c
    let (mut session, cat) = empty_db();
    let ctes = vec![materialized("c", 1, values_ints(&[1, 2, 3]))];
    let rows = run(&plan_with_ctes(cte_scan(0, 1), ctes), &cat, &mut session);

    assert!(
        rows.iter().all(|r| r.len() == 1),
        "output width is the declared CTE column count"
    );
    assert_eq!(col0_ints(&rows), vec![1, 2, 3]);
}

// ----- (2) materialized CTE feeding another operator (Project over Filter) --

#[test]
fn materialized_cte_feeds_project_and_filter() {
    // SELECT c.x + 100 FROM (VALUES(1),(2),(3)) c WHERE c.x > 1  ->  102, 103
    let (mut session, cat) = empty_db();
    let ctes = vec![materialized("c", 1, values_ints(&[1, 2, 3]))];
    let root = project(
        filter(cte_scan(0, 1), gt(col(0), 1)),
        vec![arith(ArithmeticOp::Plus, col(0), lit(100))],
    );
    let rows = run(&plan_with_ctes(root, ctes), &cat, &mut session);

    assert_eq!(
        col0_ints(&rows),
        vec![102, 103],
        "CteScan streams as an input to Filter/Project"
    );
}

// ----- (3) recursive UNION ALL counter: terminates via the step predicate ---

#[test]
fn recursive_union_all_counter_terminates() {
    // WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<5)
    // SELECT x FROM c   ->  1,2,3,4,5 (and it must stop, not loop).
    let (mut session, cat) = empty_db();
    let seed = values_ints(&[1]);
    let step = project(
        filter(recursive_scan(1), lt(col(0), 5)),
        vec![arith(ArithmeticOp::Plus, col(0), lit(1))],
    );
    let ctes = vec![recursive("c", 1, seed, step)];
    let rows = run(&plan_with_ctes(cte_scan(0, 1), ctes), &cat, &mut session);

    assert_eq!(
        col0_ints(&rows),
        vec![1, 2, 3, 4, 5],
        "seed then each +1 up to 5, in order"
    );
}

// ----- (4) the step may run 1000 times ---------------------

#[test]
fn recursion_may_run_a_thousand_rounds() {
    // WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<1000):
    // the 1000th round reads {1000} and yields nothing, so the recursion ends there.
    let (mut session, cat) = empty_db();
    let seed = values_ints(&[1]);
    let step = project(
        filter(recursive_scan(1), lt(col(0), 1000)),
        vec![arith(ArithmeticOp::Plus, col(0), lit(1))],
    );
    let ctes = vec![recursive("c", 1, seed, step)];
    let rows = run(&plan_with_ctes(cte_scan(0, 1), ctes), &cat, &mut session);
    assert_eq!(col0_ints(&rows), (1..=1000).collect::<Vec<_>>());
}

#[test]
fn a_frontier_left_after_a_thousand_rounds_is_too_deep() {
    // `x<1001`: round 1000 yields 1001, so a 1001st round is needed — the error, even
    // though that round would yield nothing.
    let (mut session, cat) = empty_db();
    let seed = values_ints(&[1]);
    let step = project(
        filter(recursive_scan(1), lt(col(0), 1001)),
        vec![arith(ArithmeticOp::Plus, col(0), lit(1))],
    );
    let ctes = vec![recursive("c", 1, seed, step)];
    let err = run_err(&plan_with_ctes(cte_scan(0, 1), ctes), &cat, &mut session).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::TooDeepRecursion);
    assert_eq!(
        err.message(),
        "Maximum recursive CTE evaluation depth (1000) exceeded, during evaluation of c"
    );
}

// ----- (5) a bare RecursiveScan (no active frame) errors, never panics ------

#[test]
fn bare_recursive_scan_without_frame_errors() {
    // A RecursiveScan outside any recursive step has no working table to read; this is
    // a malformed plan and must surface an error rather than panic or return rows.
    let (mut session, cat) = empty_db();
    let err = run_err(
        &plan_with_ctes(recursive_scan(1), Vec::new()),
        &cat,
        &mut session,
    );
    assert!(
        err.is_err(),
        "RecursiveScan with no active frame is an error"
    );
}

// ----- (6) an out-of-range CteScan id errors -------------------------------

#[test]
fn cte_scan_out_of_range_id_errors() {
    // ctes is empty, so id 0 does not exist. The scan must error, not panic.
    let (mut session, cat) = empty_db();
    let err = run_err(
        &plan_with_ctes(cte_scan(0, 1), Vec::new()),
        &cat,
        &mut session,
    );
    assert!(
        err.is_err(),
        "a CteScan whose id is out of range is an error"
    );
}

// ----- (7) a non-terminating recursion stops at the depth limit -----------

#[test]
fn a_cycle_never_ends_and_is_too_deep() {
    // There is no dedup, so the cycle 1 -> 2 -> 3 -> 1 never empties the frontier.
    let (mut session, cat) = empty_db();
    let seed = values_ints(&[1]);
    let step = project(
        recursive_scan(1),
        vec![arith(
            ArithmeticOp::Plus,
            arith(ArithmeticOp::Modulo, col(0), lit(3)),
            lit(1),
        )],
    );
    let ctes = vec![recursive("c", 1, seed, step)];
    let err = run_err(&plan_with_ctes(cte_scan(0, 1), ctes), &cat, &mut session).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::TooDeepRecursion);
}

// ----- (8) a RecursiveScan rebuilt per outer row re-snapshots the frontier --------

#[test]
fn recursive_scan_resnapshots_stable_frontier_when_rebuilt_per_outer_row() {
    // A nested-loop join rebuilds its inner (right) side once PER outer row. With
    // RecursiveScan as that inner side, each rebuild must re-snapshot the SAME frontier
    // (the rebuild-stability requirement). Two identical constant outer rows (9),(9) mean
    // the inner is rebuilt twice per round, so each round reads the frontier TWICE: under
    // UNION ALL the frontier value appears twice. If the second rebuild had seen an
    // empty/stale frame, that duplicate would be missing and the result would be shorter.
    let (mut session, cat) = empty_db();
    let seed = values_ints(&[0]);
    // Join row layout is [left(=9), right(=frontier x)] -> the frontier value is col1.
    let inner = cross_nl_join(values_ints(&[9, 9]), 1, recursive_scan(1), 1);
    let step = project(
        filter(inner, lt(col(1), 1)),
        vec![arith(ArithmeticOp::Plus, col(1), lit(1))],
    );
    let ctes = vec![recursive("c", 1, seed, step)];
    let rows = run(&plan_with_ctes(cte_scan(0, 1), ctes), &cat, &mut session);

    // seed 0 -> round1 reads {0} twice -> {1,1} -> round2 reads {1,1}, filter x<1 drops
    // all -> halt. The duplicate 1 witnesses that BOTH inner rebuilds saw frontier {0}.
    assert_eq!(
        col0_ints(&rows),
        vec![0, 1, 1],
        "both rebuilt inner RecursiveScans saw the same frontier (duplicate present)"
    );
}

// ----- (9) a CTE referenced by two scan sites materializes at each site --------------

#[test]
fn cte_referenced_twice_materializes_per_scan_site() {
    // Two CteScan sites over the same CTE (here the two arms of UNION ALL) each
    // materialize the body independently and yield the full rows. Pins the documented
    // per-scan re-materialization (the deliberately-skipped shared cache).
    let (mut session, cat) = empty_db();
    let ctes = vec![materialized("c", 1, values_ints(&[1, 2, 3]))];
    let root = union_all(cte_scan(0, 1), cte_scan(0, 1));
    let rows = run(&plan_with_ctes(root, ctes), &cat, &mut session);
    assert_eq!(
        col0_ints(&rows),
        vec![1, 2, 3, 1, 2, 3],
        "both scan sites yield the full CTE body"
    );
}

// ----- (10) empty seed: zero rounds, no rows, no hang --------------------------------

#[test]
fn recursive_empty_seed_yields_no_rows() {
    // An empty initial-select is an empty frontier from the start: the fixpoint runs zero
    // rounds and produces nothing — and does not loop, even under UNION ALL.
    let (mut session, cat) = empty_db();
    let step = project(
        recursive_scan(1),
        vec![arith(ArithmeticOp::Plus, col(0), lit(1))],
    );
    let ctes = vec![recursive(
        "c",
        1,
        PlanNode::Values { rows: Vec::new() },
        step,
    )];
    let rows = run(&plan_with_ctes(cte_scan(0, 1), ctes), &cat, &mut session);
    assert!(
        rows.is_empty(),
        "an empty seed yields an empty recursive result"
    );
}

// ----- (12) branching (tree) recursion produces the full set -------------------------

#[test]
fn recursive_branching_produces_the_full_set() {
    // A branching recursion: each frontier value x spawns two children (2x, 2x+1) via two
    // RecursiveScan sites (the arms of UNION ALL in the step), bounded by x<4. Exercises
    // several RecursiveScan reads of one frontier in a round and a tree- (not linear-)
    // shaped recursion. Assert the SET: batch/breadth-first row order is unspecified by
    // SQL without ORDER BY, so pinning order would pin the mechanism, not the contract.
    let (mut session, cat) = empty_db();
    let seed = values_ints(&[1]);
    let child = |off: i64| {
        project(
            filter(recursive_scan(1), lt(col(0), 4)),
            vec![arith(
                ArithmeticOp::Plus,
                arith(ArithmeticOp::Multiply, col(0), lit(2)),
                lit(off),
            )],
        )
    };
    let step = union_all(child(0), child(1));
    let ctes = vec![recursive("c", 1, seed, step)];
    let mut got = col0_ints(&run(
        &plan_with_ctes(cte_scan(0, 1), ctes),
        &cat,
        &mut session,
    ));
    got.sort();
    assert_eq!(
        got,
        vec![1, 2, 3, 4, 5, 6, 7],
        "binary-tree expansion: 1, then 2/3, then 4/5/6/7"
    );
}

// ----- (13) an OUTER LIMIT bounds an infinite recursion via lazy streaming ------------

#[test]
fn outer_limit_bounds_infinite_recursion_via_lazy_streaming() {
    // The KEY laziness proof: an infinite +1 recursion with NO body limit, wrapped in an
    // OUTER `LIMIT 3`. Because the recursive CteScan streams (it computes a round only when
    // pulled), the Limit stops after 3 rows and the recursion never reaches the depth
    // limit. A materializing CteScan would run to the limit and ERROR — so a clean [1,2,3]
    // here is exactly the streaming guarantee (the outer-limit idiom for bounding recursion).
    let (mut session, cat) = empty_db();
    let seed = values_ints(&[1]);
    let step = project(
        recursive_scan(1),
        vec![arith(ArithmeticOp::Plus, col(0), lit(1))],
    );
    let ctes = vec![recursive("c", 1, seed, step)];
    let root = limit_node(cte_scan(0, 1), Some(3), None);
    let rows = run(&plan_with_ctes(root, ctes), &cat, &mut session);
    assert_eq!(
        col0_ints(&rows),
        vec![1, 2, 3],
        "outer LIMIT 3 bounds the infinite recursion to 1,2,3"
    );
}

#[test]
fn an_outer_limit_reaches_the_depth_limit_only_past_the_thousandth_round() {
    // The seed and 1000 rounds give 1001 rows; the 1002nd needs round 1001.
    let (mut session, cat) = empty_db();
    let step = || {
        project(
            recursive_scan(1),
            vec![arith(ArithmeticOp::Plus, col(0), lit(1))],
        )
    };
    let ctes = vec![recursive("c", 1, values_ints(&[1]), step())];
    let rows = run(
        &plan_with_ctes(limit_node(cte_scan(0, 1), Some(1001), None), ctes),
        &cat,
        &mut session,
    );
    assert_eq!(rows.len(), 1001);
    let ctes = vec![recursive("c", 1, values_ints(&[1]), step())];
    let err = run_err(
        &plan_with_ctes(limit_node(cte_scan(0, 1), Some(1002), None), ctes),
        &cat,
        &mut session,
    )
    .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::TooDeepRecursion);
}
