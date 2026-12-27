mod support;
use coordinator_storage::StorageSession;

use std::sync::Arc;

use coordinator_catalog::{Catalog, CatalogSnapshot};
use coordinator_exec::{QuerySettings, Runtime};
use coordinator_expr::{BoundScalar, EvalExpr, FnContext, ScalarFunction, ScalarKernel};
use coordinator_plan::{InSetKey, Plan, PlanNode, SeqScan, SubPlan};
use coordinator_types::DatabaseId;
use coordinator_types::{ArgType, CastMode, Caster, Collation, DataType, Result, Value};

// ----- fixtures (mirror tests/subquery.rs) ---------------------------------

/** A fresh in-memory database with one table created through the real catalog path. */
fn db_with_table(create_sql: &str) -> (StorageSession, CatalogSnapshot) {
    support::database(create_sql)
}

fn seed(
    session: &mut StorageSession,
    cat: &CatalogSnapshot,
    root: u128,
    rows: &[(i64, Vec<Value>)],
) {
    let name = cat
        .tables()
        .unwrap()
        .into_iter()
        .find(|t| t.storage.table_id == root)
        .unwrap()
        .name
        .clone();
    support::seed(session, cat, &name, rows.iter().map(|(_, row)| row.clone()));
}

/** The root page of a created table. */
fn table_id(cat: &CatalogSnapshot, name: &str) -> u128 {
    cat.table(name).unwrap().unwrap().storage.table_id
}

/**
 * Drain a plan to completion with a caller-owned [`Runtime`], so the RNG state after
 * the run can be inspected (the evaluate-once / re-run witnesses count draws).
 */
fn run_rt(
    plan: &Plan,
    cat: &CatalogSnapshot,
    session: &mut StorageSession,
    rt: &mut Runtime,
) -> Vec<Vec<Value>> {
    support::execute(session, cat, plan, rt).unwrap()
}

/** Drain a plan with a fresh [`Runtime`] (when the RNG after the run is irrelevant). */
fn run(plan: &Plan, cat: &CatalogSnapshot, session: &mut StorageSession) -> Vec<Vec<Value>> {
    support::execute(session, cat, plan, &mut Runtime::new()).unwrap()
}

// ----- plan-building helpers -----------------------------------------------

/** An expression reading register `i` of the current row. */
fn col(i: usize) -> EvalExpr {
    EvalExpr::Column(i)
}

/** A literal expression. */
fn lit(v: Value) -> EvalExpr {
    EvalExpr::Literal(v)
}

/**
 * The [`InSetKey`] of an `IN` subquery whose column `i` has type `columns[i].0` and is
 * compared with a subject element of type `columns[i].1` under `columns[i].2`: the
 * planner's accurate-or-NULL conversion of each column to its subject's type.
 */
fn in_key(columns: &[(DataType, DataType, Collation)]) -> InSetKey {
    InSetKey {
        casters: columns
            .iter()
            .map(|(from, to, _)| Arc::new(Caster::new(from, to, CastMode::AccurateOrNull).unwrap()))
            .collect(),
        collations: columns.iter().map(|c| c.2).collect(),
    }
}

/** The [`InSetKey`] of an `n`-column `IN` subquery of `Int64` columns and subjects, under BINARY. */
fn int_key(n: usize) -> InSetKey {
    in_key(&vec![
        (DataType::Int64, DataType::Int64, Collation::Binary);
        n
    ])
}

fn seqscan(table: &str, column_count: usize) -> PlanNode {
    PlanNode::SeqScan(SeqScan {
        columns: None,
        source: None,
        db: DatabaseId::DEFAULT,
        table: table.to_string(),
        column_count,
        include_row_locator: false,
        runtime_filters: Vec::new(),
    })
}

/** A `Project` node evaluating `exprs` over each `input` row. */
fn project(input: PlanNode, exprs: Vec<EvalExpr>) -> PlanNode {
    PlanNode::Project {
        input: Box::new(input),
        types: Vec::new(),
        exprs,
    }
}

/** A subquery entry for `plan` with neutral analysis metadata (see the inline note). */
fn sub(plan: PlanNode, correlated: bool) -> SubPlan {
    // No correlated columns: a correlated subplan built here is memo-ineligible and
    // re-runs per outer row, so these tests exercise only the uncorrelated cache.
    SubPlan {
        plan,
        correlated,
        correlated_cols: Vec::new(),
        deterministic: true,
        reads_working_table: false,
        outer_width: 0,
        result_types: Vec::new(),
        in_key: None,
    }
}

/** A subquery entry like [`sub`] for the right of an `IN`, comparing as `key` says. */
fn in_sub(plan: PlanNode, correlated: bool, key: InSetKey) -> SubPlan {
    SubPlan {
        in_key: Some(key),
        ..sub(plan, correlated)
    }
}

/** A [`Plan`] over `root` with the given result columns and subquery table. */
fn plan_subs(root: PlanNode, columns: &[&str], subqueries: Vec<SubPlan>) -> Plan {
    Plan {
        root,
        result_columns: columns.iter().map(|s| s.to_string()).collect(),
        result_types: Vec::new(),
        ctes: Vec::new(),
        subqueries,
        mutates: false,
        generated: Vec::new(),
        triggers: Vec::new(),
    }
}

/**
 * `SELECT <expr>` — one expression over the single implicit row, with the subplans
 * the expression references. Result: one row, one column.
 */
fn select_expr(expr: EvalExpr, subqueries: Vec<SubPlan>) -> Plan {
    plan_subs(project(PlanNode::SingleRow, vec![expr]), &["r"], subqueries)
}

/**
 * A candidate subplan that yields one literal-valued row per inner `EvalExpr` (an
 * empty `Vec` is the empty candidate set). Each inner expr is one candidate value.
 */
fn candidate_set(values: Vec<EvalExpr>) -> PlanNode {
    PlanNode::Values {
        rows: values.into_iter().map(|e| vec![e]).collect(),
    }
}

/** `<probe> IN (<candidate subplan>)`, uncorrelated, not negated, comparing as `key` says. */
fn in_plan(probe: Value, candidates: PlanNode, key: InSetKey) -> Plan {
    select_expr(
        EvalExpr::InSubquery {
            negated: false,
            subject: Box::new(lit(probe)),
            id: 0,
        },
        vec![in_sub(candidates, false, key)],
    )
}

/**
 * The integer `v` holds: an `Int64` value, or the `UInt8` (a `UInt64` value) of an
 * `EXISTS` / `IN`. Panics on any other value.
 */
fn int(v: &Value) -> i64 {
    match v {
        Value::Int64(i) => *i,
        Value::UInt64(u) => i64::try_from(*u).expect("a small unsigned value"),
        other => panic!("expected an integer, got {other:?}"),
    }
}

/**
 * A test-only scalar function that draws one pseudo-random `i64` from the runtime
 * each time it is CALLED, so a re-evaluation is directly observable as an extra RNG
 * draw. Using a genuinely volatile function is what makes "evaluated once" and
 * "re-evaluated per row" distinguishable — a pure function would look identical
 * either way.
 */
#[derive(Debug)]
struct RngDraw;

impl ScalarFunction for RngDraw {
    fn bind(
        &self,
        _name: &str,
        _args: &[ArgType<'_>],
        _collation: Collation,
    ) -> Result<BoundScalar> {
        Ok(BoundScalar {
            return_type: DataType::Int64,
            kernel: Arc::new(RngDraw),
        })
    }
}

impl ScalarKernel for RngDraw {
    fn call(&self, _args: &[Value], ctx: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::Int64(ctx.random_i64()))
    }
}

/** A call of [`RngDraw`] with no arguments. */
fn rng_func() -> EvalExpr {
    EvalExpr::Func {
        func: Arc::new(RngDraw),
        kernel: Arc::new(RngDraw),
        args: Vec::new(),
    }
}

// ----- (2) EVALUATE-ONCE witness (uncorrelated) ----------------------------

#[test]
fn uncorrelated_scalar_subquery_evaluated_once_across_outer_rows() {
    // SELECT (SELECT rng()) FROM t2, where t2 has 2 rows. The subquery is
    // uncorrelated (SingleRow leaf), so it must be evaluated ONCE: both output rows
    // carry the same drawn value, and the RNG advances exactly once for the scan.
    let (mut session, cat) = db_with_table("CREATE TABLE t2(a Int64 NULL)");
    let root = table_id(&cat, "t2");
    seed(
        &mut session,
        &cat,
        root,
        &[(1, vec![Value::Int64(10)]), (2, vec![Value::Int64(20)])],
    );

    let subplan = project(PlanNode::SingleRow, vec![rng_func()]);
    let p = plan_subs(
        project(seqscan("t2", 1), vec![EvalExpr::ScalarSubquery(0)]),
        &["s"],
        vec![sub(subplan, false)],
    );

    let mut rt = Runtime::new();
    let rows = run_rt(&p, &cat, &mut session, &mut rt);
    assert_eq!(rows.len(), 2, "two outer rows");
    let (v0, v1) = (int(&rows[0][0]), int(&rows[1][0]));
    assert_eq!(
        v0, v1,
        "an uncorrelated subquery is evaluated once: same value on every row"
    );

    // Draw-count witness: exactly ONE random draw occurred for the whole 2-row scan.
    let mut reference = Runtime::new();
    assert_eq!(
        v0,
        reference.random_i64(),
        "the reused value is the FIRST random draw"
    );
    assert_eq!(
        rt.random_i64(),
        reference.random_i64(),
        "the RNG advanced exactly once (not per row)"
    );
}

#[test]
fn uncorrelated_scalar_is_prepared_once_for_parallel_workers() {
    let (mut session, cat) = db_with_table("CREATE TABLE t2(a Int64 NULL)");
    let root = table_id(&cat, "t2");
    seed(
        &mut session,
        &cat,
        root,
        &[(1, vec![Value::Int64(10)]), (2, vec![Value::Int64(20)])],
    );
    let subplan = project(PlanNode::SingleRow, vec![rng_func()]);
    let scan = PlanNode::Project {
        input: Box::new(seqscan("t2", 1)),
        types: vec![DataType::Int64],
        exprs: vec![EvalExpr::ScalarSubquery(0)],
    };
    let p = plan_subs(
        PlanNode::Parallel {
            input: Box::new(scan),
        },
        &["s"],
        vec![sub(subplan, false)],
    );
    let settings = QuerySettings {
        max_workers: 4,
        merge_min_rows_per_task: 1,
        ..QuerySettings::default()
    };
    let mut rt = Runtime::new();
    rt.set_query_settings(settings);
    let rows = run_rt(&p, &cat, &mut session, &mut rt);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0], rows[1][0]);

    let mut reference = Runtime::new();
    assert_eq!(rows[0][0], Value::Int64(reference.random_i64()));
    assert_eq!(
        rt.random_i64(),
        reference.random_i64(),
        "one draw funds the scalar snapshot shared by every worker"
    );
}

#[test]
fn uncorrelated_in_subquery_candidate_set_materialized_once() {
    // SELECT (col IN (SELECT rng())) FROM t2, t2 has 2 rows. The candidate set is
    // uncorrelated, so it is materialized ONCE (one RNG draw) and reused for both
    // outer rows — not rebuilt per row (which would draw twice).
    let (mut session, cat) = db_with_table("CREATE TABLE t2(a Int64 NULL)");
    let root = table_id(&cat, "t2");
    seed(
        &mut session,
        &cat,
        root,
        &[(1, vec![Value::Int64(10)]), (2, vec![Value::Int64(20)])],
    );

    let candidates = candidate_set(vec![rng_func()]);
    let p = plan_subs(
        project(
            seqscan("t2", 1),
            vec![EvalExpr::InSubquery {
                negated: false,
                subject: Box::new(col(0)),
                id: 0,
            }],
        ),
        &["m"],
        vec![in_sub(candidates, false, int_key(1))],
    );

    let mut rt = Runtime::new();
    let rows = run_rt(&p, &cat, &mut session, &mut rt);
    assert_eq!(rows.len(), 2, "two outer rows");
    // Exactly ONE draw funded the candidate set for the whole scan.
    let mut reference = Runtime::new();
    let _ = reference.random_i64();
    assert_eq!(
        rt.random_i64(),
        reference.random_i64(),
        "IN set materialized once (one draw total)"
    );
}

#[test]
fn uncorrelated_exists_evaluated_once_across_outer_rows() {
    // SELECT (EXISTS (SELECT rng())) FROM t2, t2 has 2 rows. EXISTS yields no value, so
    // the RNG-draw count is the observable that distinguishes once vs per-row: an
    // uncorrelated EXISTS is evaluated ONCE, so its subplan (whose one row draws from the
    // RNG) runs once for the whole scan — the RNG advances exactly once. This is the ONLY
    // test that reaches the EXISTS cache-HIT branch (`eval_exists`'s `Exists(b) => Ok(*b)`):
    // the isolation test below uses one outer row per statement, so it only exercises
    // miss+store. Without this, a broken hit arm (wrong variant, negated bool) stays green.
    let (mut session, cat) = db_with_table("CREATE TABLE t2(a Int64 NULL)");
    let root = table_id(&cat, "t2");
    seed(
        &mut session,
        &cat,
        root,
        &[(1, vec![Value::Int64(10)]), (2, vec![Value::Int64(20)])],
    );

    // The EXISTS subplan's single row draws from the RNG when pulled; EXISTS stops after
    // that first row, so each evaluation is exactly one draw.
    let subplan = project(PlanNode::SingleRow, vec![rng_func()]);
    let p = plan_subs(
        project(
            seqscan("t2", 1),
            vec![EvalExpr::Exists {
                negated: false,
                id: 0,
            }],
        ),
        &["e"],
        vec![sub(subplan, false)],
    );

    let mut rt = Runtime::new();
    let rows = run_rt(&p, &cat, &mut session, &mut rt);
    assert_eq!(rows.len(), 2, "two outer rows");
    assert_eq!(int(&rows[0][0]), 1, "EXISTS over a one-row subplan is true");
    assert_eq!(
        int(&rows[1][0]),
        1,
        "and the cached hit reports the same truth"
    );
    // The witness: exactly ONE draw funded EXISTS for the whole scan (the second outer
    // row is a cache hit that does NOT re-run the subplan, so it does not draw).
    let mut reference = Runtime::new();
    let _ = reference.random_i64();
    assert_eq!(
        rt.random_i64(),
        reference.random_i64(),
        "uncorrelated EXISTS evaluated once (one draw total, not one per outer row)"
    );
}

// ----- (3) CORRELATED still re-runs per outer row --------------------------

#[test]
fn correlated_scalar_subquery_reruns_and_tracks_outer_row() {
    // SELECT (SELECT t1.a) FROM t1 — a correlated subquery MUST re-run per outer row
    // and read the outer value, so the outputs track [1,2,3]. If caching wrongly
    // froze it, every row would show the first value (1,1,1).
    let (mut session, cat) = db_with_table("CREATE TABLE t1(a Int64 NULL)");
    let r1 = table_id(&cat, "t1");
    seed(
        &mut session,
        &cat,
        r1,
        &[
            (1, vec![Value::Int64(1)]),
            (2, vec![Value::Int64(2)]),
            (3, vec![Value::Int64(3)]),
        ],
    );

    let subplan = project(PlanNode::SingleRow, vec![col(0)]);
    let p = plan_subs(
        project(seqscan("t1", 1), vec![EvalExpr::ScalarSubquery(0)]),
        &["s"],
        vec![sub(subplan, true)],
    );
    let got: Vec<i64> = run(&p, &cat, &mut session)
        .iter()
        .map(|r| int(&r[0]))
        .collect();
    assert_eq!(
        got,
        vec![1, 2, 3],
        "correlated subquery re-runs per outer row and reads the outer value"
    );
}

#[test]
fn correlated_volatile_subquery_reruns_per_outer_row() {
    // A correlated subquery marked correlated re-runs per outer row even when volatile:
    // over 3 outer rows the RNG advances exactly 3 times (once per re-run), and the
    // three outputs are the three successive draws. A wrongly-cached correlated subplan
    // would draw only once and repeat that value.
    let (mut session, cat) = db_with_table("CREATE TABLE t1(a Int64 NULL)");
    let r1 = table_id(&cat, "t1");
    seed(
        &mut session,
        &cat,
        r1,
        &[
            (1, vec![Value::Int64(1)]),
            (2, vec![Value::Int64(2)]),
            (3, vec![Value::Int64(3)]),
        ],
    );

    // Marked correlated, so it is NOT cached — re-run for each of the 3 outer rows.
    let subplan = project(PlanNode::SingleRow, vec![rng_func()]);
    let p = plan_subs(
        project(seqscan("t1", 1), vec![EvalExpr::ScalarSubquery(0)]),
        &["s"],
        vec![sub(subplan, true)],
    );

    let mut rt = Runtime::new();
    let rows = run_rt(&p, &cat, &mut session, &mut rt);
    assert_eq!(rows.len(), 3);
    // The three outputs are the three successive draws (re-run each row).
    let mut ref_seq = Runtime::new();
    assert_eq!(int(&rows[0][0]), ref_seq.random_i64());
    assert_eq!(int(&rows[1][0]), ref_seq.random_i64());
    assert_eq!(int(&rows[2][0]), ref_seq.random_i64());
    // And exactly 3 draws happened (one per outer row).
    assert_eq!(
        rt.random_i64(),
        ref_seq.random_i64(),
        "correlated subquery drew once per outer row"
    );
}

// ----- (4) IN semantics preserved through the cache -------------------------

#[test]
fn in_cache_converts_candidates_to_the_probe_type() {
    // 2 IN (SELECT 2.0) -> true: the Float64 candidate converts to the Int64 2 the probe
    // is. 2.5 equals no Int64, so it is left out of the set: 2 IN (SELECT 2.5) -> false.
    let (mut session, cat) = db_with_table("CREATE TABLE t(x Int64 NULL)"); // just to have a db
    let key = || in_key(&[(DataType::Float64, DataType::Int64, Collation::Binary)]);
    let p = in_plan(
        Value::Int64(2),
        candidate_set(vec![lit(Value::Float64(2.0))]),
        key(),
    );
    assert_eq!(
        int(&run(&p, &cat, &mut session)[0][0]),
        1,
        "2 IN (SELECT 2.0) is true"
    );
    let p = in_plan(
        Value::Int64(2),
        candidate_set(vec![lit(Value::Float64(2.5))]),
        key(),
    );
    assert_eq!(
        int(&run(&p, &cat, &mut session)[0][0]),
        0,
        "2 IN (SELECT 2.5) is false"
    );
}

#[test]
fn in_cache_empty_set_is_false_but_null_probe_stays_null() {
    let (mut session, cat) = db_with_table("CREATE TABLE t(x Int64 NULL)");
    let empty = || candidate_set(Vec::new());
    assert_eq!(
        int(&run(
            &in_plan(Value::Int64(1), empty(), int_key(1)),
            &cat,
            &mut session
        )[0][0]),
        0,
        "1 IN () is false"
    );
    assert!(
        run(
            &in_plan(Value::Null, empty(), int_key(1)),
            &cat,
            &mut session
        )[0][0]
            .is_null(),
        "NULL IN () is NULL"
    );
}

#[test]
fn in_cache_null_candidate_is_left_out_of_the_set() {
    // A NULL candidate matches nothing: a non-matching probe is definitely not in the set.
    let (mut session, cat) = db_with_table("CREATE TABLE t(x Int64 NULL)");
    let candidates = candidate_set(vec![lit(Value::Null), lit(Value::Int64(1))]);
    let p = in_plan(Value::Int64(9), candidates, int_key(1));
    assert_eq!(
        int(&run(&p, &cat, &mut session)[0][0]),
        0,
        "9 IN (NULL, 1) is false"
    );
}

#[test]
fn in_cache_null_probe_against_nonempty_set_is_null() {
    let (mut session, cat) = db_with_table("CREATE TABLE t(x Int64 NULL)");
    let p = in_plan(
        Value::Null,
        candidate_set(vec![lit(Value::Int64(1))]),
        int_key(1),
    );
    assert!(
        run(&p, &cat, &mut session)[0][0].is_null(),
        "NULL IN (1) is NULL"
    );
}

#[test]
fn in_cache_found_value_wins_over_null_candidate() {
    // A present match settles TRUE even with a NULL candidate around.
    let (mut session, cat) = db_with_table("CREATE TABLE t(x Int64 NULL)");
    let candidates = candidate_set(vec![lit(Value::Null), lit(Value::Int64(1))]);
    let p = in_plan(Value::Int64(1), candidates, int_key(1));
    assert_eq!(
        int(&run(&p, &cat, &mut session)[0][0]),
        1,
        "1 IN (NULL, 1) is true"
    );
}

#[test]
fn in_cache_hit_path_probes_correctly_across_outer_rows() {
    // Exercise BOTH the build (first outer row) and the cache-hit (later rows) probe:
    // SELECT (col IN (SELECT 2)) FROM t2 over col in {2,9,2} yields [1,0,1]. The set
    // {2} is built on row 0 and reused (a HashSet::contains) on rows 1 and 2.
    let (mut session, cat) = db_with_table("CREATE TABLE t2(a Int64 NULL)");
    let root = table_id(&cat, "t2");
    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(2)]),
            (2, vec![Value::Int64(9)]),
            (3, vec![Value::Int64(2)]),
        ],
    );
    let p = plan_subs(
        project(
            seqscan("t2", 1),
            vec![EvalExpr::InSubquery {
                negated: false,
                subject: Box::new(col(0)),
                id: 0,
            }],
        ),
        &["m"],
        vec![in_sub(
            candidate_set(vec![lit(Value::Int64(2))]),
            false,
            int_key(1),
        )],
    );
    let got: Vec<i64> = run(&p, &cat, &mut session)
        .iter()
        .map(|r| int(&r[0]))
        .collect();
    assert_eq!(
        got,
        vec![1, 0, 1],
        "cached IN set probes correctly on the build row and cache-hit rows"
    );
}

// ----- (4b) ROW-VALUE IN: the same cache coverage for the tuple probe -------

#[test]
fn uncorrelated_row_in_subquery_candidate_rows_materialized_once() {
    // The row-value analogue of `uncorrelated_in_subquery_candidate_set_materialized_once`.
    // SELECT ((a, 5) IN (SELECT rng(), 5)) FROM t2, t2 has 2 rows. The candidate row set
    // is uncorrelated, so it is materialized ONCE (one RNG draw) and reused for both outer
    // rows via `CachedSubquery::InRowSet` — not rebuilt per row (which would draw twice).
    // This is the "materialize once" witness for the tuple path; deleting the
    // `if !sub.correlated { … cache … }` block (re-materializing every outer row) would
    // draw twice and fail here.
    let (mut session, cat) = db_with_table("CREATE TABLE t2(a Int64 NULL)");
    let root = table_id(&cat, "t2");
    seed(
        &mut session,
        &cat,
        root,
        &[(1, vec![Value::Int64(10)]), (2, vec![Value::Int64(20)])],
    );

    // One-row, two-column candidate whose first column draws from the RNG when pulled.
    let candidate = project(PlanNode::SingleRow, vec![rng_func(), lit(Value::Int64(5))]);
    let p = plan_subs(
        project(
            seqscan("t2", 1),
            vec![EvalExpr::InSubqueryRow {
                negated: false,
                subjects: vec![col(0), lit(Value::Int64(5))],
                id: 0,
            }],
        ),
        &["m"],
        vec![in_sub(candidate, false, int_key(2))],
    );

    let mut rt = Runtime::new();
    let rows = run_rt(&p, &cat, &mut session, &mut rt);
    assert_eq!(rows.len(), 2, "two outer rows");
    // The witness: exactly ONE draw funded the candidate rows for the whole scan (the
    // second outer row is a cache HIT that does not re-run the subplan, so it does not draw).
    let mut reference = Runtime::new();
    let _ = reference.random_i64();
    assert_eq!(
        rt.random_i64(),
        reference.random_i64(),
        "row-value IN candidate rows materialized once (one draw total, not one per outer row)"
    );
}

#[test]
fn row_in_cache_hit_path_probes_correctly_across_outer_rows() {
    // The row-value analogue of `in_cache_hit_path_probes_correctly_across_outer_rows`:
    // exercise BOTH the build (first outer row) and the cache-HIT (later rows) tuple probe.
    // SELECT ((a, 2) IN (SELECT 1, 2)) FROM t2 over a in {1,5,1} yields [1,0,1]: the
    // candidate rows {(1,2)} are materialized on row 0 (`CachedSubquery::InRowSet`) and
    // reused (a probe of the cached set) on rows 1 and 2. A broken hit arm — a
    // wrong variant, or a constant answer such as `Ok(Some(false))` — would corrupt the
    // cache-hit rows (giving [1,0,0]) while the build row stays correct, so this is the
    // test that fails on that mutation.
    let (mut session, cat) = db_with_table("CREATE TABLE t2(a Int64 NULL)");
    let root = table_id(&cat, "t2");
    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(1)]),
            (2, vec![Value::Int64(5)]),
            (3, vec![Value::Int64(1)]),
        ],
    );
    // Two-column candidate set {(1,2)} (an uncorrelated `SELECT 1, 2`).
    let candidates = PlanNode::Values {
        rows: vec![vec![lit(Value::Int64(1)), lit(Value::Int64(2))]],
    };
    let p = plan_subs(
        project(
            seqscan("t2", 1),
            vec![EvalExpr::InSubqueryRow {
                negated: false,
                subjects: vec![col(0), lit(Value::Int64(2))],
                id: 0,
            }],
        ),
        &["m"],
        vec![in_sub(candidates, false, int_key(2))],
    );
    let got: Vec<i64> = run(&p, &cat, &mut session)
        .iter()
        .map(|r| int(&r[0]))
        .collect();
    assert_eq!(
        got,
        vec![1, 0, 1],
        "cached row-value IN probes correctly on the build row (a=1) and the cache-HIT rows (a=5, a=1)"
    );
}

// ----- (5) CROSS-STATEMENT ISOLATION ---------------------------------------

#[test]
fn cache_does_not_bleed_across_statements() {
    // One Runtime, two DIFFERENT statements whose subqueries[0] differ:
    //   A: SELECT (SELECT 1)  -> caches id 0 = Scalar(1)
    //   B: SELECT (SELECT 2)  -> must return 2, NOT A's stale cached 1.
    // This is the definitive proof the per-statement clear (StatementRoot) fires.
    let (mut session, cat) = db_with_table("CREATE TABLE t(x Int64 NULL)");
    let mut rt = Runtime::new();

    let plan_a = select_expr(
        EvalExpr::ScalarSubquery(0),
        vec![sub(
            project(PlanNode::SingleRow, vec![lit(Value::Int64(1))]),
            false,
        )],
    );
    let a = run_rt(&plan_a, &cat, &mut session, &mut rt);
    assert_eq!(int(&a[0][0]), 1, "statement A returns 1");

    let plan_b = select_expr(
        EvalExpr::ScalarSubquery(0),
        vec![sub(
            project(PlanNode::SingleRow, vec![lit(Value::Int64(2))]),
            false,
        )],
    );
    let b = run_rt(&plan_b, &cat, &mut session, &mut rt);
    assert_eq!(
        int(&b[0][0]),
        2,
        "statement B returns 2, not A's cached 1 — no cross-statement bleed"
    );
}

#[test]
fn exists_cache_does_not_bleed_across_statements() {
    // Same isolation proof for EXISTS: A over a non-empty set (EXISTS -> 1) then B over
    // an empty set (EXISTS -> 0), sharing one Runtime and id 0.
    let (mut session, cat) = db_with_table("CREATE TABLE t2(a Int64 NULL)");
    let root = table_id(&cat, "t2");
    seed(&mut session, &cat, root, &[(1, vec![Value::Int64(1)])]);
    let mut rt = Runtime::new();

    let plan_a = select_expr(
        EvalExpr::Exists {
            negated: false,
            id: 0,
        },
        vec![sub(seqscan("t2", 1), false)],
    );
    assert_eq!(
        int(&run_rt(&plan_a, &cat, &mut session, &mut rt)[0][0]),
        1,
        "A: EXISTS over non-empty is 1"
    );

    let plan_b = select_expr(
        EvalExpr::Exists {
            negated: false,
            id: 0,
        },
        vec![sub(candidate_set(Vec::new()), false)],
    );
    assert_eq!(
        int(&run_rt(&plan_b, &cat, &mut session, &mut rt)[0][0]),
        0,
        "B: EXISTS over empty is 0, not A's cached 1"
    );
}

#[test]
fn correlated_cache_does_not_bleed_across_statements() {
    // The CORRELATED analogue of `cache_does_not_bleed_across_statements`, and the isolation
    // guard the uncorrelated tests alone MISS: a regression that cleared only the
    // UNCORRELATED map (leaving the correlated one) would pass those two but be caught HERE.
    // One Runtime, two statements reusing subqueries[0] with the SAME correlation key
    // (outer g = 5) but different results:
    //   A: correlated (SELECT 1) over g=5  -> memoizes (id 0, key [Int(5)]) = Scalar(1)
    //   B: correlated (SELECT 2) over g=5  -> must return 2, NOT A's stale cached 1.
    // Both subplans are correlated on [0] + deterministic (memo-eligible) and would hit the
    // SAME (id, key); only the per-statement clear of the CORRELATED map (StatementRoot ->
    // clear_subquery_cache, which clears BOTH maps) keeps B from serving A's entry.
    let (mut session, cat) = db_with_table("CREATE TABLE t1(g Int64 NULL)");
    let r1 = table_id(&cat, "t1");
    seed(&mut session, &cat, r1, &[(1, vec![Value::Int64(5)])]);
    let mut rt = Runtime::new();

    let plan_a = select_scalar_over(
        "t1",
        1,
        EvalExpr::ScalarSubquery(0),
        sub_corr(
            project(PlanNode::SingleRow, vec![lit(Value::Int64(1))]),
            vec![0],
            true,
        ),
    );
    let a = run_rt(&plan_a, &cat, &mut session, &mut rt);
    assert_eq!(int(&a[0][0]), 1, "statement A returns 1");
    assert_eq!(
        rt.correlated_cache_len(),
        1,
        "A memoized one correlated entry under (id 0, key g=5)"
    );

    let plan_b = select_scalar_over(
        "t1",
        1,
        EvalExpr::ScalarSubquery(0),
        sub_corr(
            project(PlanNode::SingleRow, vec![lit(Value::Int64(2))]),
            vec![0],
            true,
        ),
    );
    let b = run_rt(&plan_b, &cat, &mut session, &mut rt);
    assert_eq!(
        int(&b[0][0]),
        2,
        "statement B returns 2, not A's cached 1 — the CORRELATED map cleared across statements"
    );
}

/**
 * A CORRELATED subplan with explicit analysis fields, so a test can exercise the correlated
 * MEMO. (The `sub()` helper leaves `correlated_cols` EMPTY, which is ineligible by design,
 * so it cannot drive the memo.) `correlated_cols` are the outer registers the subplan's
 * result depends on — the memo key is built from exactly these — and `deterministic` gates
 * whether the memo engages at all (a volatile subplan must re-run per outer row).
 */
fn sub_corr(plan: PlanNode, correlated_cols: Vec<usize>, deterministic: bool) -> SubPlan {
    let outer_width = correlated_cols.iter().copied().max().map_or(0, |m| m + 1);
    SubPlan {
        plan,
        correlated: true,
        correlated_cols,
        deterministic,
        reads_working_table: false,
        outer_width,
        result_types: Vec::new(),
        in_key: None,
    }
}

/**
 * A representation-EXACT string view of a result set, for value equality in assertions.
 * `Debug` distinguishes Int64(2) from UInt64(2), every float by its digits, and NULL from
 * a value, so it is the right fold-free comparison for the differential and the
 * expected-result checks (mirrors how the executor's fold-free correlation key behaves).
 */
fn rows_dbg(rows: &[Vec<Value>]) -> String {
    format!("{rows:?}")
}

/**
 * Run `plan` twice on fresh runtimes with the SAME default RNG seed — once with the
 * correlated memo ON (the default) and once forced OFF via
 * [`Runtime::set_correlated_cache_disabled`] — and ASSERT the two answers are byte-
 * identical (the memo changes cost, never the answer) and that the OFF run cached nothing.
 * Returns `(memo_on_rows, memo_on_cache_len)` so a caller pins the expected result and the
 * hit count. Only valid for TRULY deterministic subplans; a volatile-observable test
 * compares RNG draw counts instead (on != off there is the whole point of the collapse).
 */
fn run_memo_on_off(
    plan: &Plan,
    cat: &CatalogSnapshot,
    session: &mut StorageSession,
) -> (Vec<Vec<Value>>, usize) {
    let mut rt_on = Runtime::new();
    let on = run_rt(plan, cat, session, &mut rt_on);
    let on_len = rt_on.correlated_cache_len();
    let mut rt_off = Runtime::new();
    rt_off.set_correlated_cache_disabled(true);
    let off = run_rt(plan, cat, session, &mut rt_off);
    assert_eq!(
        rt_off.correlated_cache_len(),
        0,
        "memo disabled: nothing cached"
    );
    assert_eq!(
        rows_dbg(&on),
        rows_dbg(&off),
        "correlated memo answer must equal the per-row re-run"
    );
    (on, on_len)
}

/**
 * A one-column `SELECT (SELECT 0)`-shaped read: `SELECT <subquery-expr> FROM <table>` with
 * the correlated subplan at id 0. The seqscan is the outer, so `regs` per eval is the outer
 * row and the subplan's `Column(i)` reads it.
 */
fn select_scalar_over(table: &str, cols: usize, expr: EvalExpr, subplan: SubPlan) -> Plan {
    plan_subs(
        project(seqscan(table, cols), vec![expr]),
        &["s"],
        vec![subplan],
    )
}

#[test]
fn correlated_scalar_memo_collapses_runs_for_shared_key() {
    // A DETERMINISTIC correlated subplan with a non-empty key is MEMOIZED: outer rows
    // sharing a key run the subplan ONCE. We make the collapse OBSERVABLE with a volatile
    // draw (marking it `deterministic:true` so the memo engages): over 5 rows whose
    // correlation column is [1,1,2,1,2] (2 distinct keys) the RNG advances exactly TWICE,
    // same-key rows carry identical values, and the memo holds exactly 2 entries. With the
    // memo DISABLED the same run draws 5 times (once per row) — the differential proving a
    // real hit, not merely a right value.
    let (mut session, cat) = db_with_table("CREATE TABLE t1(g Int64 NULL)");
    let r1 = table_id(&cat, "t1");
    seed(
        &mut session,
        &cat,
        r1,
        &[
            (1, vec![Value::Int64(1)]),
            (2, vec![Value::Int64(1)]),
            (3, vec![Value::Int64(2)]),
            (4, vec![Value::Int64(1)]),
            (5, vec![Value::Int64(2)]),
        ],
    );
    let plan = || {
        select_scalar_over(
            "t1",
            1,
            EvalExpr::ScalarSubquery(0),
            sub_corr(
                project(PlanNode::SingleRow, vec![rng_func()]),
                vec![0],
                true,
            ),
        )
    };

    // Memo ON (default): one draw per DISTINCT key.
    let mut rt = Runtime::new();
    let on = plan();
    let vals: Vec<i64> = run_rt(&on, &cat, &mut session, &mut rt)
        .iter()
        .map(|r| int(&r[0]))
        .collect();
    assert_eq!(
        vals[0], vals[1],
        "rows sharing key 1 reuse one memoized draw"
    );
    assert_eq!(
        vals[1], vals[3],
        "the third key-1 row reuses the same memoized draw"
    );
    assert_eq!(
        vals[2], vals[4],
        "rows sharing key 2 reuse one memoized draw"
    );
    assert_ne!(vals[0], vals[2], "different keys get different runs");
    assert_eq!(
        rt.correlated_cache_len(),
        2,
        "exactly two distinct correlation keys memoized"
    );
    let mut reference = Runtime::new();
    let (d1, d2) = (reference.random_i64(), reference.random_i64());
    assert_eq!(
        vals,
        vec![d1, d1, d2, d1, d2],
        "same-key rows share the key's single draw"
    );
    assert_eq!(
        rt.random_i64(),
        reference.random_i64(),
        "the RNG advanced exactly twice (once per key)"
    );

    // Memo OFF via the toggle: the SAME plan re-runs per outer row -> 5 distinct draws.
    let mut rt_off = Runtime::new();
    rt_off.set_correlated_cache_disabled(true);
    let off = plan();
    let vals_off: Vec<i64> = run_rt(&off, &cat, &mut session, &mut rt_off)
        .iter()
        .map(|r| int(&r[0]))
        .collect();
    let mut ref_off = Runtime::new();
    let expected_off: Vec<i64> = (0..5).map(|_| ref_off.random_i64()).collect();
    assert_eq!(
        vals_off, expected_off,
        "memo disabled: one fresh draw per outer row"
    );
    assert_eq!(
        rt_off.correlated_cache_len(),
        0,
        "memo disabled: nothing cached"
    );
}

#[test]
fn correlated_memo_null_key_is_one_key() {
    // Two outer rows with a NULL correlation key SHARE one memo entry (NULL == NULL for the
    // KEY, distinct from SQL's value NULL != NULL): the deterministic subquery yields the
    // same result for both, so collapsing them is correct. g = [NULL, NULL, 5] draws twice
    // (key NULL once, key 5 once), the two NULL rows carry the identical draw, and the memo
    // holds 2 entries — proving CorrCell::Null hashes/compares as a single key.
    let (mut session, cat) = db_with_table("CREATE TABLE t1(g Int64 NULL)");
    let r1 = table_id(&cat, "t1");
    seed(
        &mut session,
        &cat,
        r1,
        &[
            (1, vec![Value::Null]),
            (2, vec![Value::Null]),
            (3, vec![Value::Int64(5)]),
        ],
    );
    let mut rt = Runtime::new();
    let plan = select_scalar_over(
        "t1",
        1,
        EvalExpr::ScalarSubquery(0),
        sub_corr(
            project(PlanNode::SingleRow, vec![rng_func()]),
            vec![0],
            true,
        ),
    );
    let vals: Vec<i64> = run_rt(&plan, &cat, &mut session, &mut rt)
        .iter()
        .map(|r| int(&r[0]))
        .collect();
    let mut reference = Runtime::new();
    let (d1, d2) = (reference.random_i64(), reference.random_i64());
    assert_eq!(
        vals,
        vec![d1, d1, d2],
        "the two NULL-key rows share the NULL key's single draw"
    );
    assert_eq!(
        rt.correlated_cache_len(),
        2,
        "NULL and 5 are two distinct keys"
    );
}

#[test]
fn correlated_memo_byte_distinct_string_keys_are_distinct() {
    let (mut session, cat) = db_with_table("CREATE TABLE t1(g String NULL)");
    let r1 = table_id(&cat, "t1");
    seed(
        &mut session,
        &cat,
        r1,
        &[(1, vec![Value::string("a")]), (2, vec![Value::string("A")])],
    );
    let mut rt = Runtime::new();
    let plan = select_scalar_over(
        "t1",
        1,
        EvalExpr::ScalarSubquery(0),
        sub_corr(
            project(PlanNode::SingleRow, vec![rng_func()]),
            vec![0],
            true,
        ),
    );
    let vals: Vec<i64> = run_rt(&plan, &cat, &mut session, &mut rt)
        .iter()
        .map(|r| int(&r[0]))
        .collect();
    let mut reference = Runtime::new();
    let (d1, d2) = (reference.random_i64(), reference.random_i64());
    assert_eq!(
        vals,
        vec![d1, d2],
        "'a' and 'A' are distinct keys: two runs, two draws"
    );
    assert_ne!(
        vals[0], vals[1],
        "the two byte-distinct keys did NOT collapse"
    );
    assert_eq!(
        rt.correlated_cache_len(),
        2,
        "byte-distinct keys do not fold"
    );
}

#[test]
fn correlated_memo_multicolumn_key() {
    // A MULTI-COLUMN correlation key (`correlated_cols == [0, 1]`) collapses only rows equal
    // in EVERY key column. Over (g,h) = (1,1),(1,1),(1,2): the first two share a key (one
    // draw), the third differs in h (a second draw). Under-keying (dropping h) would wrongly
    // collapse all three; this pins the full-tuple key.
    let (mut session, cat) = db_with_table("CREATE TABLE t2(g Int64 NULL, h Int64 NULL)");
    let r = table_id(&cat, "t2");
    seed(
        &mut session,
        &cat,
        r,
        &[
            (1, vec![Value::Int64(1), Value::Int64(1)]),
            (2, vec![Value::Int64(1), Value::Int64(1)]),
            (3, vec![Value::Int64(1), Value::Int64(2)]),
        ],
    );
    let mut rt = Runtime::new();
    let plan = select_scalar_over(
        "t2",
        2,
        EvalExpr::ScalarSubquery(0),
        sub_corr(
            project(PlanNode::SingleRow, vec![rng_func()]),
            vec![0, 1],
            true,
        ),
    );
    let vals: Vec<i64> = run_rt(&plan, &cat, &mut session, &mut rt)
        .iter()
        .map(|r| int(&r[0]))
        .collect();
    let mut reference = Runtime::new();
    let (d1, d2) = (reference.random_i64(), reference.random_i64());
    assert_eq!(
        vals,
        vec![d1, d1, d2],
        "(1,1) rows share; (1,2) is a distinct key"
    );
    assert_eq!(rt.correlated_cache_len(), 2, "two distinct (g,h) keys");
}

#[test]
fn correlated_scalar_reads_outer_memo_matches_rerun() {
    // A genuinely DETERMINISTIC correlated scalar `SELECT outer.g` over repeated + NULL
    // keys: the memoized answer is byte-identical to the per-row re-run (cache-on == off),
    // each row reads its own outer value, and the memo holds one entry per distinct key.
    let (mut session, cat) = db_with_table("CREATE TABLE t1(g Int64 NULL)");
    let r1 = table_id(&cat, "t1");
    seed(
        &mut session,
        &cat,
        r1,
        &[
            (1, vec![Value::Int64(5)]),
            (2, vec![Value::Int64(5)]),
            (3, vec![Value::Int64(7)]),
            (4, vec![Value::Null]),
            (5, vec![Value::Null]),
        ],
    );
    let plan = select_scalar_over(
        "t1",
        1,
        EvalExpr::ScalarSubquery(0),
        sub_corr(project(PlanNode::SingleRow, vec![col(0)]), vec![0], true),
    );
    let (on, len) = run_memo_on_off(&plan, &cat, &mut session);
    let expected = vec![
        vec![Value::Int64(5)],
        vec![Value::Int64(5)],
        vec![Value::Int64(7)],
        vec![Value::Null],
        vec![Value::Null],
    ];
    assert_eq!(
        rows_dbg(&on),
        rows_dbg(&expected),
        "each row reads its own outer value (NULL-key rows both yield NULL)"
    );
    assert_eq!(len, 3, "three distinct keys: 5, 7, NULL");
}

#[test]
fn correlated_exists_memo_collapses_runs_for_shared_key() {
    // EXISTS shape: the correlated subplan runs (draws once) per MISS. Over g = [1,1,2] the
    // memo runs it twice (once per key), the second key-1 row is a HIT that does not draw,
    // and all three EXISTS results are true. cache-off would draw three times.
    let (mut session, cat) = db_with_table("CREATE TABLE t1(g Int64 NULL)");
    let r1 = table_id(&cat, "t1");
    seed(
        &mut session,
        &cat,
        r1,
        &[
            (1, vec![Value::Int64(1)]),
            (2, vec![Value::Int64(1)]),
            (3, vec![Value::Int64(2)]),
        ],
    );
    let plan = || {
        select_scalar_over(
            "t1",
            1,
            EvalExpr::Exists {
                negated: false,
                id: 0,
            },
            sub_corr(
                project(PlanNode::SingleRow, vec![rng_func()]),
                vec![0],
                true,
            ),
        )
    };
    let mut rt = Runtime::new();
    let on = plan();
    let got: Vec<i64> = run_rt(&on, &cat, &mut session, &mut rt)
        .iter()
        .map(|r| int(&r[0]))
        .collect();
    assert_eq!(
        got,
        vec![1, 1, 1],
        "EXISTS over a one-row subplan is true on every row"
    );
    assert_eq!(rt.correlated_cache_len(), 2, "two distinct keys memoized");
    let mut reference = Runtime::new();
    let _ = (reference.random_i64(), reference.random_i64());
    assert_eq!(
        rt.random_i64(),
        reference.random_i64(),
        "EXISTS subplan ran once per key (two draws)"
    );

    let mut rt_off = Runtime::new();
    rt_off.set_correlated_cache_disabled(true);
    let off = plan();
    let _ = run_rt(&off, &cat, &mut session, &mut rt_off);
    let mut ref_off = Runtime::new();
    let _ = (
        ref_off.random_i64(),
        ref_off.random_i64(),
        ref_off.random_i64(),
    );
    assert_eq!(
        rt_off.random_i64(),
        ref_off.random_i64(),
        "memo off: EXISTS drew once per outer row (three)"
    );
}

#[test]
fn correlated_in_memo_shares_set_but_probes_fresh() {
    // Scalar `IN`: the candidate SET depends only on the correlation key, so same-key rows
    // reuse ONE materialization; the PROBE is this row's subject, applied fresh per row. The
    // candidate is `SELECT outer.g` (set = {g}); over (probe, g) = (1,5),(5,5),(9,5) — all
    // key 5 — the results are [false, true, false] (the probe varies within the one key),
    // cache-on == off, and the memo holds exactly one entry.
    let (mut session, cat) = db_with_table("CREATE TABLE t2(p Int64 NULL, g Int64 NULL)");
    let r = table_id(&cat, "t2");
    seed(
        &mut session,
        &cat,
        r,
        &[
            (1, vec![Value::Int64(1), Value::Int64(5)]),
            (2, vec![Value::Int64(5), Value::Int64(5)]),
            (3, vec![Value::Int64(9), Value::Int64(5)]),
        ],
    );
    // candidate `SELECT g` = SingleRow projecting outer column 1; correlated on [1].
    let candidate = project(PlanNode::SingleRow, vec![col(1)]);
    let plan = plan_subs(
        project(
            seqscan("t2", 2),
            vec![EvalExpr::InSubquery {
                negated: false,
                subject: Box::new(col(0)),
                id: 0,
            }],
        ),
        &["m"],
        vec![SubPlan {
            in_key: Some(int_key(1)),
            ..sub_corr(candidate, vec![1], true)
        }],
    );
    let (on, len) = run_memo_on_off(&plan, &cat, &mut session);
    let got: Vec<i64> = on.iter().map(|r| int(&r[0])).collect();
    assert_eq!(
        got,
        vec![0, 1, 0],
        "shared set of just 5, fresh probe per row: 1 absent, 5 present, 9 absent"
    );
    assert_eq!(
        len, 1,
        "one correlation key (g=5): the set is materialized once"
    );
}

#[test]
fn correlated_in_memo_materializes_set_once_per_key() {
    // The build-once witness for the `IN` set memo: a volatile candidate `SELECT rng()`
    // marked deterministic, correlated on g. Over g = [7,7,9] the set is materialized ONCE
    // per key (two draws, not three), and the memo holds two entries. The IN result is
    // unpredictable (probe vs a random candidate), so we assert only the draw count + len —
    // the perf property, not the boolean.
    let (mut session, cat) = db_with_table("CREATE TABLE t2(p Int64 NULL, g Int64 NULL)");
    let r = table_id(&cat, "t2");
    seed(
        &mut session,
        &cat,
        r,
        &[
            (1, vec![Value::Int64(0), Value::Int64(7)]),
            (2, vec![Value::Int64(0), Value::Int64(7)]),
            (3, vec![Value::Int64(0), Value::Int64(9)]),
        ],
    );
    let candidate = project(PlanNode::SingleRow, vec![rng_func()]);
    let plan = plan_subs(
        project(
            seqscan("t2", 2),
            vec![EvalExpr::InSubquery {
                negated: false,
                subject: Box::new(col(0)),
                id: 0,
            }],
        ),
        &["m"],
        vec![SubPlan {
            in_key: Some(int_key(1)),
            ..sub_corr(candidate, vec![1], true)
        }],
    );
    let mut rt = Runtime::new();
    let _ = run_rt(&plan, &cat, &mut session, &mut rt);
    assert_eq!(
        rt.correlated_cache_len(),
        2,
        "two keys (7, 9): each set materialized once"
    );
    let mut reference = Runtime::new();
    let _ = (reference.random_i64(), reference.random_i64());
    assert_eq!(
        rt.random_i64(),
        reference.random_i64(),
        "the candidate set drew once per key, not per row"
    );
}

#[test]
fn correlated_in_row_memo_shares_rows_but_probes_fresh() {
    // Row-value `IN`: same "shared candidate ROWS, fresh probe" property as the scalar `IN`.
    // Candidate `SELECT g, 5` (rows = {(g,5)}), correlated on [1]; over (p, g) =
    // (5,5),(9,5),(5,5) — all key 5 — the tuple `(p, 5) IN {(5,5)}` is [true, false, true],
    // cache-on == off, one memo entry.
    let (mut session, cat) = db_with_table("CREATE TABLE t2(p Int64 NULL, g Int64 NULL)");
    let r = table_id(&cat, "t2");
    seed(
        &mut session,
        &cat,
        r,
        &[
            (1, vec![Value::Int64(5), Value::Int64(5)]),
            (2, vec![Value::Int64(9), Value::Int64(5)]),
            (3, vec![Value::Int64(5), Value::Int64(5)]),
        ],
    );
    // candidate rows {(g, 5)}: SingleRow projecting (outer col 1, literal 5).
    let candidate = project(PlanNode::SingleRow, vec![col(1), lit(Value::Int64(5))]);
    let plan = plan_subs(
        project(
            seqscan("t2", 2),
            vec![EvalExpr::InSubqueryRow {
                negated: false,
                subjects: vec![col(0), lit(Value::Int64(5))],
                id: 0,
            }],
        ),
        &["m"],
        vec![SubPlan {
            in_key: Some(int_key(2)),
            ..sub_corr(candidate, vec![1], true)
        }],
    );
    let (on, len) = run_memo_on_off(&plan, &cat, &mut session);
    let got: Vec<i64> = on.iter().map(|r| int(&r[0])).collect();
    assert_eq!(
        got,
        vec![1, 0, 1],
        "shared candidate row (5,5), fresh tuple probe per row"
    );
    assert_eq!(
        len, 1,
        "one correlation key (g=5): the rows are materialized once"
    );
}

#[test]
fn correlated_volatile_subquery_not_memoized() {
    // GUARD (b): a correlated subplan that is NOT deterministic must re-run per outer row,
    // NEVER be served from the memo. Marked `deterministic:false`, the rng subplan over
    // g = [1,1,2] draws THREE times (one per row, distinct values) and caches NOTHING —
    // even though two rows share a key. This is the volatile-staleness gate; without it the
    // two key-1 rows would wrongly repeat one draw.
    let (mut session, cat) = db_with_table("CREATE TABLE t1(g Int64 NULL)");
    let r1 = table_id(&cat, "t1");
    seed(
        &mut session,
        &cat,
        r1,
        &[
            (1, vec![Value::Int64(1)]),
            (2, vec![Value::Int64(1)]),
            (3, vec![Value::Int64(2)]),
        ],
    );
    let mut rt = Runtime::new();
    let plan = select_scalar_over(
        "t1",
        1,
        EvalExpr::ScalarSubquery(0),
        sub_corr(
            project(PlanNode::SingleRow, vec![rng_func()]),
            vec![0],
            false,
        ),
    );
    let vals: Vec<i64> = run_rt(&plan, &cat, &mut session, &mut rt)
        .iter()
        .map(|r| int(&r[0]))
        .collect();
    let mut reference = Runtime::new();
    let expected: Vec<i64> = (0..3).map(|_| reference.random_i64()).collect();
    assert_eq!(
        vals, expected,
        "volatile correlated subquery re-runs per outer row (three distinct draws)"
    );
    assert_eq!(
        rt.correlated_cache_len(),
        0,
        "a volatile subplan is never memoized"
    );
}

#[test]
fn correlated_memo_disabled_when_statement_mutates() {
    let (mut session, cat) =
        support::database("CREATE TABLE source(a Int64); CREATE TABLE t(a Int64)");
    support::seed(
        &mut session,
        &cat,
        "source",
        [vec![Value::Int64(10)], vec![Value::Int64(10)]],
    );
    let mut plan = select_scalar_over(
        "source",
        1,
        EvalExpr::ScalarSubquery(0),
        sub_corr(
            project(PlanNode::SingleRow, vec![rng_func()]),
            vec![0],
            true,
        ),
    );
    let source = std::mem::replace(&mut plan.root, PlanNode::SingleRow);
    plan.root = PlanNode::Insert(coordinator_plan::Insert {
        db: DatabaseId::DEFAULT,
        table: "t".into(),
        column_count: 1,
        columns: None,
        source: Box::new(source),
        source_width: 1,
        checks: vec![],
        rls_check: None,
        nested: vec![],
        nested_fills: vec![],
        fills: vec![],
        on_conflict: None,
        returning: None,
        capture_batch_id: None,
        mv_plans: vec![],
        triggers: coordinator_plan::TriggerHooks::default(),
        conflict_update_triggers: coordinator_plan::TriggerHooks::default(),
        conflict_delete_triggers: coordinator_plan::TriggerHooks::default(),
    });
    plan.mutates = true;
    let mut rt = Runtime::new();
    support::execute(&mut session, &cat, &plan, &mut rt).unwrap();
    let rows = support::scan(&mut session, &cat, "t");
    assert_eq!(rows.len(), 2);
    assert_ne!(int(&rows[0][0]), int(&rows[1][0]));
    assert_eq!(rt.correlated_cache_len(), 0);
}
