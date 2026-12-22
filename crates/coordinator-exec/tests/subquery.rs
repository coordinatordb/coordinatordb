mod support;
use coordinator_storage::StorageSession;
/*
 * Expression-subquery evaluation end to end: hand-built [`Plan`] trees whose
 * projections/predicates reference scalar / `EXISTS` / `IN`-select subqueries, run
 * over a real [`StorageSession`] + [`CatalogSnapshot`] through the [`Executor`] seam. These
 * pin the [`coordinator_exec`] subquery callbacks for these four forms (not a private
 * mock — the actual `build_cursor` re-entrancy, storage, and catalog the engine uses):
 *
 * * scalar subquery — first row/column, NULL when empty;
 * * `EXISTS` / `NOT EXISTS` — empty vs non-empty;
 * * `x IN (subquery)` — the reference's `in` (`transform_null_in = 0`): true / false, NULL
 *   for a NULL subject, the subquery's NULLs left out of the set, its values converted
 *   to the subject's type, the subject's collation, empty set;
 * * `(a,…) IN (subquery)` — the reference's tuple `in`: always definite, a subject or a
 *   candidate row holding a NULL matches nothing, empty set;
 * * correlation — a correlated subplan re-runs per outer row and reads the outer
 *   columns; a non-correlated one runs against an EMPTY outer;
 * * a subquery id past the plan's `subqueries` vector fails loud (no panic).
 */

use std::sync::Arc;

use coordinator_catalog::{Catalog, CatalogSnapshot};
use coordinator_exec::Runtime;
use coordinator_expr::EvalExpr;
use coordinator_plan::{InSetKey, Plan, PlanNode, SeqScan, SubPlan};
use coordinator_types::DatabaseId;
use coordinator_types::{
    ArgType, CastMode, Caster, Collation, CompareSource, ComparisonOp, DataType, Value,
};

// ----- fixtures (mirrors tests/exec.rs) ------------------------------------

/** A fresh in-memory database with one table created through the real catalog path. */
fn db_with_table(create_sql: &str) -> (StorageSession, CatalogSnapshot) {
    support::database(create_sql)
}

fn create_table(session: &mut StorageSession, cat: &mut CatalogSnapshot, create_sql: &str) {
    support::create_table(session, cat, create_sql);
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

/** Drain a plan to completion and collect the result rows. */
fn run(plan: &Plan, cat: &CatalogSnapshot, session: &mut StorageSession) -> Vec<Vec<Value>> {
    support::execute(session, cat, plan, &mut Runtime::new()).unwrap()
}

/**
 * Like [`run`] but returns the `Result` so error paths (a loud failure, not a
 * silent empty result) can be asserted.
 */
fn run_err(
    plan: &Plan,
    cat: &CatalogSnapshot,
    session: &mut StorageSession,
) -> coordinator_types::Result<()> {
    support::execute(session, cat, plan, &mut Runtime::new()).map(|_| ())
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

/** `col(a) = col(b)` over two `Int64 NULL` registers under BINARY. */
fn eq_int(a: usize, b: usize) -> EvalExpr {
    let ty = DataType::Int64.make_nullable();
    let call = CompareSource::dispatch(
        ComparisonOp::Equals,
        Collation::Binary,
        ArgType::column(&ty),
        ArgType::column(&ty),
    )
    .expect("comparable types");
    EvalExpr::Compare {
        op: ComparisonOp::Equals,
        null_safe: false,
        call: Arc::new(call),
        left: Box::new(col(a)),
        right: Box::new(col(b)),
    }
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
            .map(|(from, to, _)| {
                Arc::new(Caster::new(from.base(), to.base(), CastMode::AccurateOrNull).unwrap())
            })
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

/** The subplan `SELECT <first column> FROM <table>` (a one-column subquery result). */
fn first_col(table: &str) -> PlanNode {
    project(seqscan(table, 1), vec![col(0)])
}

/** A subquery entry for `plan` with neutral analysis metadata (see the inline note). */
fn sub(plan: PlanNode, correlated: bool) -> SubPlan {
    // The correlated-cols / determinism metadata only gates the correlated-subquery memo:
    // with no correlated columns a correlated subplan is memo-ineligible and re-runs per
    // outer row, the path these tests pin. So the neutral defaults suffice: no outer
    // registers, deterministic, outer width 0.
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
 * `SELECT <expr>` — one expression over a single implicit row (`SingleRow`), with
 * the subplans the expression references. The result is one row, one column.
 */
fn select_expr(expr: EvalExpr, subqueries: Vec<SubPlan>) -> Plan {
    plan_subs(project(PlanNode::SingleRow, vec![expr]), &["r"], subqueries)
}

/**
 * The integer `v` holds: an `Int64` column value, or the `UInt8` (a `UInt64` value)
 * of an `EXISTS` / `IN`. Panics on any other value.
 */
fn int(v: &Value) -> i64 {
    match v {
        Value::Int64(i) => *i,
        Value::UInt64(u) => i64::try_from(*u).expect("a small unsigned value"),
        other => panic!("expected an integer, got {other:?}"),
    }
}

// ----- (1) scalar subquery -------------------------------------------------

#[test]
fn scalar_subquery_returns_first_row_first_col() {
    // The scalar is the FIRST row's FIRST column. The subplan projects TWO columns

    // ROW (5, not 7) and first COLUMN (5, not 6) — a `.last()` on the row or the wrong
    // row index would land on a different value.
    let (mut session, cat) = db_with_table("CREATE TABLE t2(a Int64 NULL, b Int64 NULL)");
    let root = table_id(&cat, "t2");
    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(5), Value::Int64(6)]),
            (2, vec![Value::Int64(7), Value::Int64(8)]),
        ],
    );

    let subplan = project(seqscan("t2", 2), vec![col(0), col(1)]);
    let p = select_expr(EvalExpr::ScalarSubquery(0), vec![sub(subplan, false)]);
    let rows = run(&p, &cat, &mut session);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        int(&rows[0][0]),
        5,
        "scalar subquery yields the first row's first column"
    );
}

#[test]
fn scalar_subquery_empty_is_null() {
    // An empty subquery (no rows) evaluates to SQL NULL, not an error or 0.
    let (mut session, cat) = db_with_table("CREATE TABLE t2(a Int64 NULL)"); // no rows
    let p = select_expr(
        EvalExpr::ScalarSubquery(0),
        vec![sub(first_col("t2"), false)],
    );
    let rows = run(&p, &cat, &mut session);
    assert_eq!(rows.len(), 1);
    assert!(rows[0][0].is_null(), "an empty scalar subquery is NULL");
}

// ----- (2) EXISTS / NOT EXISTS ---------------------------------------------

#[test]
fn exists_and_not_exists_over_empty_and_non_empty() {
    // Non-empty subplan: EXISTS -> 1, NOT EXISTS -> 0.
    let (mut session, cat) = db_with_table("CREATE TABLE t2(a Int64 NULL)");
    let root = table_id(&cat, "t2");
    seed(&mut session, &cat, root, &[(1, vec![Value::Int64(1)])]);
    let exists = |negated| {
        select_expr(
            EvalExpr::Exists { negated, id: 0 },
            vec![sub(seqscan("t2", 1), false)],
        )
    };
    assert_eq!(
        int(&run(&exists(false), &cat, &mut session)[0][0]),
        1,
        "EXISTS over a non-empty subplan"
    );
    assert_eq!(
        int(&run(&exists(true), &cat, &mut session)[0][0]),
        0,
        "NOT EXISTS over a non-empty subplan"
    );

    // Empty subplan: EXISTS -> 0, NOT EXISTS -> 1.
    let (mut pe, ce) = db_with_table("CREATE TABLE t3(a Int64 NULL)"); // no rows
    let exists_e = |negated| {
        select_expr(
            EvalExpr::Exists { negated, id: 0 },
            vec![sub(seqscan("t3", 1), false)],
        )
    };
    assert_eq!(
        int(&run(&exists_e(false), &ce, &mut pe)[0][0]),
        0,
        "EXISTS over an empty subplan"
    );
    assert_eq!(
        int(&run(&exists_e(true), &ce, &mut pe)[0][0]),
        1,
        "NOT EXISTS over an empty subplan"
    );
}

// ----- (3) IN (subquery), three-valued -------------------------------------

/** `<probe> IN (SELECT v FROM <table>)` for an `Int64` probe and column, not negated. */
fn in_select(probe: Value, table: &str) -> Plan {
    select_expr(
        EvalExpr::InSubquery {
            negated: false,
            subject: Box::new(lit(probe)),
            id: 0,
        },
        vec![in_sub(first_col(table), false, int_key(1))],
    )
}

#[test]
fn in_subquery_true_false_and_null_subject() {
    // candidates {1,2,3}
    let (mut session, cat) = db_with_table("CREATE TABLE t_in(v Int64 NULL)");
    let root = table_id(&cat, "t_in");
    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(1)]),
            (2, vec![Value::Int64(2)]),
            (3, vec![Value::Int64(3)]),
        ],
    );
    assert_eq!(
        int(&run(&in_select(Value::Int64(2), "t_in"), &cat, &mut session)[0][0]),
        1,
        "2 IN {{1,2,3}} -> true"
    );
    assert_eq!(
        int(&run(&in_select(Value::Int64(9), "t_in"), &cat, &mut session)[0][0]),
        0,
        "9 IN {{1,2,3}} -> false"
    );
    // A NULL subject is NULL whatever the set holds.
    assert!(
        run(&in_select(Value::Null, "t_in"), &cat, &mut session)[0][0].is_null(),
        "NULL IN {{1,2,3}} -> NULL"
    );

    // candidates {1, NULL}: the NULL is left out of the set, so 9 is definitely not in it.
    let (mut pn, cn) = db_with_table("CREATE TABLE t_null(v Int64 NULL)");
    let rn = table_id(&cn, "t_null");
    seed(
        &mut pn,
        &cn,
        rn,
        &[(1, vec![Value::Int64(1)]), (2, vec![Value::Null])],
    );
    assert_eq!(
        int(&run(&in_select(Value::Int64(9), "t_null"), &cn, &mut pn)[0][0]),
        0,
        "9 IN {{1,NULL}} -> false"
    );
    assert_eq!(
        int(&run(&in_select(Value::Int64(1), "t_null"), &cn, &mut pn)[0][0]),
        1,
        "1 IN {{1,NULL}} -> true"
    );
}

#[test]
fn in_empty_subquery_is_false_but_null_subject_stays_null() {
    // `x IN (empty)` is FALSE for any non-NULL x; a NULL subject is NULL even then.
    let (mut session, cat) = db_with_table("CREATE TABLE t_empty(v Int64 NULL)"); // no rows
    assert_eq!(
        int(&run(&in_select(Value::Int64(1), "t_empty"), &cat, &mut session)[0][0]),
        0,
        "1 IN () -> false"
    );
    assert!(
        run(&in_select(Value::Null, "t_empty"), &cat, &mut session)[0][0].is_null(),
        "NULL IN () -> NULL"
    );
}

#[test]
fn in_subquery_converts_candidates_to_the_subject_type() {
    // A `UInt8` subject against an `Int64` column: each candidate is converted to UInt8,
    // and one no UInt8 equals (300, -1) is left out of the set rather than wrapping
    // around (300 is not 44, -1 is not 255).
    let (mut session, cat) = db_with_table("CREATE TABLE t_wide(v Int64 NULL)");
    let root = table_id(&cat, "t_wide");
    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(300)]),
            (2, vec![Value::Int64(7)]),
            (3, vec![Value::Int64(-1)]),
        ],
    );
    let probe = |subject: u64| {
        select_expr(
            EvalExpr::InSubquery {
                negated: false,
                subject: Box::new(lit(Value::UInt64(subject))),
                id: 0,
            },
            vec![in_sub(
                first_col("t_wide"),
                false,
                in_key(&[(DataType::Int64, DataType::UInt8, Collation::Binary)]),
            )],
        )
    };
    assert_eq!(
        int(&run(&probe(7), &cat, &mut session)[0][0]),
        1,
        "7 IN {{300, 7, -1}}"
    );
    assert_eq!(
        int(&run(&probe(44), &cat, &mut session)[0][0]),
        0,
        "300 does not wrap to 44"
    );
    assert_eq!(
        int(&run(&probe(255), &cat, &mut session)[0][0]),
        0,
        "-1 does not wrap to 255"
    );
}

#[test]
fn in_subquery_uses_collation() {
    let (mut session, cat) = db_with_table("CREATE TABLE t_txt(v String NULL)");
    let root = table_id(&cat, "t_txt");
    seed(&mut session, &cat, root, &[(1, vec![Value::string("abc")])]);

    let with_coll = |collation| {
        select_expr(
            EvalExpr::InSubquery {
                negated: false,
                subject: Box::new(lit(Value::string("ABC"))),
                id: 0,
            },
            vec![in_sub(
                first_col("t_txt"),
                false,
                in_key(&[(DataType::String, DataType::String, collation)]),
            )],
        )
    };

    assert_eq!(
        int(&run(&with_coll(Collation::Binary), &cat, &mut session)[0][0]),
        0,
        "'ABC' does not equal 'abc' under BINARY"
    );
}

#[test]
fn not_in_subquery_inverts_membership_but_not_a_null_subject() {
    // NOT IN inverts a definite membership but leaves a NULL subject NULL — the callback
    // returns the raw Option<bool> and the evaluator applies the NOT.
    let (mut session, cat) = db_with_table("CREATE TABLE t_in(v Int64 NULL)");
    let root = table_id(&cat, "t_in");
    seed(
        &mut session,
        &cat,
        root,
        &[(1, vec![Value::Int64(1)]), (2, vec![Value::Null])],
    );
    let not_in = |probe| {
        select_expr(
            EvalExpr::InSubquery {
                negated: true,
                subject: Box::new(lit(probe)),
                id: 0,
            },
            vec![in_sub(first_col("t_in"), false, int_key(1))],
        )
    };
    assert_eq!(
        int(&run(&not_in(Value::Int64(1)), &cat, &mut session)[0][0]),
        0,
        "1 NOT IN {{1,NULL}} -> false"
    );
    assert_eq!(
        int(&run(&not_in(Value::Int64(9)), &cat, &mut session)[0][0]),
        1,
        "9 NOT IN {{1,NULL}} -> true"
    );
    assert!(
        run(&not_in(Value::Null), &cat, &mut session)[0][0].is_null(),
        "NULL NOT IN {{1,NULL}} -> NULL"
    );
}

// ----- (3b) row-value (tuple) IN (subquery), three-valued ------------------
//
// `(a, b, …) IN (SELECT x, y, …)`: the tuple generalization of the scalar `IN`, as
// The engine's tuple `in`. A candidate row MATCHES iff every element compares equal; the
// result is TRUE if any candidate matches, else FALSE. It is never NULL: a subject or a
// candidate row holding a NULL matches nothing (an empty subquery is FALSE). These drive
// the real `EvalExpr::InSubqueryRow` -> exec `eval_in_subquery_row` probe (the same
// `build_cursor` re-entrancy and storage as the scalar `IN` above).

/**
 * `(probe…) [NOT] IN (<subplan>)` over `Int64` elements under BINARY. The subplan
 * (registered as subquery id 0) must project exactly `probe.len()` columns.
 */
fn in_row(probe: Vec<Value>, negated: bool, subplan: PlanNode) -> Plan {
    let width = probe.len();
    select_expr(
        EvalExpr::InSubqueryRow {
            negated,
            subjects: probe.into_iter().map(lit).collect(),
            id: 0,
        },
        vec![in_sub(subplan, false, int_key(width))],
    )
}

/**
 * A one-row constant subplan projecting the given tuple (via `SingleRow`) — the
 * executor analogue of a `(SELECT v0, v1, …)` candidate with a single row.
 */
fn const_row(vals: Vec<Value>) -> PlanNode {
    project(PlanNode::SingleRow, vals.into_iter().map(lit).collect())
}

/**
 * A subplan projecting the first `ncols` columns of every row of `table` — a
 * multi-row, `ncols`-wide candidate set.
 */
fn wide_scan(table: &str, ncols: usize) -> PlanNode {
    project(seqscan(table, ncols), (0..ncols).map(col).collect())
}

#[test]
fn in_subquery_row_match_is_true_and_no_match_is_false() {
    let (mut session, cat) = db_with_table("CREATE TABLE t0(z Int64 NULL)");
    let two = |a, b| vec![Value::Int64(a), Value::Int64(b)];

    let m = in_row(two(1, 2), false, const_row(two(1, 2)));
    assert_eq!(
        int(&run(&m, &cat, &mut session)[0][0]),
        1,
        "(1,2) IN (SELECT 1,2) -> true"
    );

    let nm = in_row(two(1, 2), false, const_row(two(3, 4)));
    assert_eq!(
        int(&run(&nm, &cat, &mut session)[0][0]),
        0,
        "(1,2) IN (SELECT 3,4) -> false"
    );

    let partial = in_row(two(1, 2), false, const_row(two(1, 3)));
    assert_eq!(
        int(&run(&partial, &cat, &mut session)[0][0]),
        0,
        "(1,2) IN (SELECT 1,3) -> false (partial match is not a match)"
    );
}

#[test]
fn in_subquery_row_matches_any_candidate_row() {
    // The matching row may be anywhere in the candidate set, not just the first.
    let (mut session, cat) = db_with_table("CREATE TABLE tp(x Int64 NULL, y Int64 NULL)");
    let root = table_id(&cat, "tp");
    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(3), Value::Int64(4)]),
            (2, vec![Value::Int64(1), Value::Int64(2)]),
        ],
    );
    let hit = in_row(
        vec![Value::Int64(1), Value::Int64(2)],
        false,
        wide_scan("tp", 2),
    );
    assert_eq!(
        int(&run(&hit, &cat, &mut session)[0][0]),
        1,
        "a match in a non-first candidate row still matches"
    );
    let miss = in_row(
        vec![Value::Int64(9), Value::Int64(9)],
        false,
        wide_scan("tp", 2),
    );
    assert_eq!(
        int(&run(&miss, &cat, &mut session)[0][0]),
        0,
        "no candidate row equals (9,9)"
    );
}

#[test]
fn not_in_subquery_row_inverts_definite_membership() {
    // NOT IN flips a definite TRUE/FALSE (the evaluator applies `negated` to the Some).
    let (mut session, cat) = db_with_table("CREATE TABLE t0(z Int64 NULL)");
    let two = |a, b| vec![Value::Int64(a), Value::Int64(b)];

    let member = in_row(two(1, 2), true, const_row(two(1, 2)));
    assert_eq!(
        int(&run(&member, &cat, &mut session)[0][0]),
        0,
        "(1,2) NOT IN (SELECT 1,2) -> false"
    );

    let non_member = in_row(two(1, 2), true, const_row(two(3, 4)));
    assert_eq!(
        int(&run(&non_member, &cat, &mut session)[0][0]),
        1,
        "(1,2) NOT IN (SELECT 3,4) -> true"
    );
}

#[test]
fn in_subquery_row_empty_is_false_and_not_in_empty_is_true() {
    // An empty candidate set is FALSE for any probe (so NOT IN empty is TRUE), INCLUDING
    // a probe with a NULL element — the empty set is definite, not unknown.
    let (mut session, cat) = db_with_table("CREATE TABLE te(x Int64 NULL, y Int64 NULL)"); // no rows
    let in_e = in_row(
        vec![Value::Int64(1), Value::Int64(2)],
        false,
        wide_scan("te", 2),
    );
    assert_eq!(
        int(&run(&in_e, &cat, &mut session)[0][0]),
        0,
        "(1,2) IN (empty) -> false"
    );
    let not_in_e = in_row(
        vec![Value::Int64(1), Value::Int64(2)],
        true,
        wide_scan("te", 2),
    );
    assert_eq!(
        int(&run(&not_in_e, &cat, &mut session)[0][0]),
        1,
        "(1,2) NOT IN (empty) -> true"
    );
    let in_e_null = in_row(
        vec![Value::Int64(1), Value::Null],
        false,
        wide_scan("te", 2),
    );
    assert_eq!(
        int(&run(&in_e_null, &cat, &mut session)[0][0]),
        0,
        "(1,NULL) IN (empty) -> false, not unknown"
    );
}

#[test]
fn in_subquery_row_with_a_null_matches_nothing() {
    // A NULL in the subject or in a candidate row makes that row match nothing, so the
    // result is a definite FALSE (and NOT IN a definite TRUE), never NULL.
    let (mut session, cat) = db_with_table("CREATE TABLE t0(z Int64 NULL)");
    let probe = || vec![Value::Int64(1), Value::Null];

    let a = in_row(
        probe(),
        false,
        const_row(vec![Value::Int64(1), Value::Int64(2)]),
    );
    assert_eq!(
        int(&run(&a, &cat, &mut session)[0][0]),
        0,
        "(1,NULL) IN (SELECT 1,2) -> false"
    );

    let b = in_row(
        probe(),
        false,
        const_row(vec![Value::Int64(1), Value::Null]),
    );
    assert_eq!(
        int(&run(&b, &cat, &mut session)[0][0]),
        0,
        "(1,NULL) IN (SELECT 1,NULL) -> false"
    );

    let c = in_row(
        probe(),
        true,
        const_row(vec![Value::Int64(1), Value::Int64(2)]),
    );
    assert_eq!(
        int(&run(&c, &cat, &mut session)[0][0]),
        1,
        "(1,NULL) NOT IN (SELECT 1,2) -> true"
    );

    let d = in_row(
        vec![Value::Int64(1), Value::Int64(2)],
        false,
        const_row(vec![Value::Int64(1), Value::Null]),
    );
    assert_eq!(
        int(&run(&d, &cat, &mut session)[0][0]),
        0,
        "(1,2) IN (SELECT 1,NULL) -> false"
    );
}

#[test]
fn in_subquery_row_skips_candidate_rows_holding_a_null() {
    // A candidate row holding a NULL is left out of the set; the other rows still match.
    let (mut session, cat) = db_with_table("CREATE TABLE tm(x Int64 NULL, y Int64 NULL)");
    let root = table_id(&cat, "tm");
    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(1), Value::Null]),
            (2, vec![Value::Int64(3), Value::Int64(4)]),
        ],
    );
    let hit = in_row(
        vec![Value::Int64(3), Value::Int64(4)],
        false,
        wide_scan("tm", 2),
    );
    assert_eq!(
        int(&run(&hit, &cat, &mut session)[0][0]),
        1,
        "(3,4) matches the row without a NULL"
    );
    let miss = in_row(
        vec![Value::Int64(1), Value::Int64(2)],
        false,
        wide_scan("tm", 2),
    );
    assert_eq!(
        int(&run(&miss, &cat, &mut session)[0][0]),
        0,
        "(1,2) does not match (1,NULL)"
    );
}

#[test]
fn in_subquery_row_converts_and_collates_per_element() {
    let (mut session, cat) = db_with_table("CREATE TABLE t0(z Int64 NULL)");
    let make = |c0| {
        select_expr(
            EvalExpr::InSubqueryRow {
                negated: false,
                subjects: vec![lit(Value::string("A")), lit(Value::UInt64(2))],
                id: 0,
            },
            vec![in_sub(
                const_row(vec![Value::string("a"), Value::Int64(2)]),
                false,
                in_key(&[
                    (DataType::String, DataType::String, c0),
                    (DataType::Int64, DataType::UInt8, Collation::Binary),
                ]),
            )],
        )
    };

    assert_eq!(
        int(&run(&make(Collation::Binary), &cat, &mut session)[0][0]),
        0,
        "'A' differs from 'a' under BINARY"
    );
}

// ----- (4) correlation -----------------------------------------------------

#[test]
fn correlated_exists_reruns_per_outer_row() {
    // SELECT a, EXISTS(SELECT 1 FROM t2 WHERE t2.b = t1.a) FROM t1.
    // t1.a in {1,2,3}; t2.b in {2,4} -> EXISTS is true only for a = 2.
    let (mut session, mut cat) = db_with_table("CREATE TABLE t1(a Int64 NULL)");
    create_table(&mut session, &mut cat, "CREATE TABLE t2(b Int64 NULL)");
    let (r1, r2) = (table_id(&cat, "t1"), table_id(&cat, "t2"));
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
    seed(
        &mut session,
        &cat,
        r2,
        &[(1, vec![Value::Int64(2)]), (2, vec![Value::Int64(4)])],
    );

    // Column(0) = a (outer), Column(2) = b (t2's first column).
    let subplan = PlanNode::Filter {
        input: Box::new(seqscan("t2", 1)),
        predicate: eq_int(1, 0), // t2.b = outer t1.a
    };
    let root = project(
        seqscan("t1", 1),
        vec![
            col(0),
            EvalExpr::Exists {
                negated: false,
                id: 0,
            },
        ],
    );
    let p = plan_subs(root, &["a", "e"], vec![sub(subplan, true)]);

    let rows = run(&p, &cat, &mut session);
    assert_eq!(rows.len(), 3);
    assert_eq!(
        (int(&rows[0][0]), int(&rows[0][1])),
        (1, 0),
        "a=1: no t2.b = 1"
    );
    assert_eq!(
        (int(&rows[1][0]), int(&rows[1][1])),
        (2, 1),
        "a=2: t2.b = 2 exists"
    );
    assert_eq!(
        (int(&rows[2][0]), int(&rows[2][1])),
        (3, 0),
        "a=3: no t2.b = 3"
    );
}

#[test]
fn correlated_scalar_reads_outer_value_per_row() {
    // SELECT (SELECT t1.a) FROM t1 — the correlated scalar subquery reads the outer
    // column, so the projection reproduces each outer `a` (only reachable through the
    // subquery, whose SingleRow leaf prepends the outer row and reads Column(0) = a).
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
    let root = project(seqscan("t1", 1), vec![EvalExpr::ScalarSubquery(0)]);
    let p = plan_subs(root, &["s"], vec![sub(subplan, true)]);

    let got: Vec<i64> = run(&p, &cat, &mut session)
        .iter()
        .map(|r| int(&r[0]))
        .collect();
    assert_eq!(
        got,
        vec![1, 2, 3],
        "a correlated subquery re-runs and reads the outer value per row"
    );
}

#[test]
fn correlated_in_subquery_reruns_per_outer_row() {
    // SELECT a, a IN (SELECT b FROM t2 WHERE t2.b = t1.a) FROM t1.
    // The candidate set is correlated (depends on t1.a), so the membership is true
    // only where some t2.b equals a: t2.b in {2,4} -> true only for a=2.
    let (mut session, mut cat) = db_with_table("CREATE TABLE t1(a Int64 NULL)");
    create_table(&mut session, &mut cat, "CREATE TABLE t2(b Int64 NULL)");
    let (r1, r2) = (table_id(&cat, "t1"), table_id(&cat, "t2"));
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
    seed(
        &mut session,
        &cat,
        r2,
        &[(1, vec![Value::Int64(2)]), (2, vec![Value::Int64(4)])],
    );

    // matching b values; the outer probe (subject) is Column(0)=a.
    let candidate = project(
        PlanNode::Filter {
            input: Box::new(seqscan("t2", 1)),
            predicate: eq_int(1, 0),
        },
        vec![col(1)],
    );
    let root = project(
        seqscan("t1", 1),
        vec![
            col(0),
            EvalExpr::InSubquery {
                negated: false,
                subject: Box::new(col(0)),
                id: 0,
            },
        ],
    );
    let p = plan_subs(
        root,
        &["a", "in"],
        vec![in_sub(candidate, true, int_key(1))],
    );

    let rows = run(&p, &cat, &mut session);
    assert_eq!(rows.len(), 3);
    assert_eq!(
        (int(&rows[0][0]), int(&rows[0][1])),
        (1, 0),
        "a=1: no t2.b = 1"
    );
    assert_eq!(
        (int(&rows[1][0]), int(&rows[1][1])),
        (2, 1),
        "a=2: t2.b = 2, so a IN (correlated set)"
    );
    assert_eq!(
        (int(&rows[2][0]), int(&rows[2][1])),
        (3, 0),
        "a=3: no t2.b = 3"
    );
}

#[test]
fn correlated_in_subquery_row_reruns_per_outer_row() {
    // SELECT a, (a, 2) IN (SELECT b, c FROM t2 WHERE t2.b = t1.a) FROM t1.
    // The candidate tuple set is correlated (depends on t1.a). t2 rows {(2,2),(4,9)}, so
    // the probe (a, 2) matches only where a picks a candidate whose (b,c) == (a,2): a=2
    // selects {(2,2)}, which equals (2,2) -> true; a=1 and a=3 select {} -> false.
    let (mut session, mut cat) = db_with_table("CREATE TABLE t1(a Int64 NULL)");
    create_table(
        &mut session,
        &mut cat,
        "CREATE TABLE t2(b Int64 NULL, c Int64 NULL)",
    );
    let (r1, r2) = (table_id(&cat, "t1"), table_id(&cat, "t2"));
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
    seed(
        &mut session,
        &cat,
        r2,
        &[
            (1, vec![Value::Int64(2), Value::Int64(2)]),
            (2, vec![Value::Int64(4), Value::Int64(9)]),
        ],
    );

    // subplan filters b=a and projects (b, c); the probe tuple is (Column(0)=a, 2).
    let candidate = project(
        PlanNode::Filter {
            input: Box::new(seqscan("t2", 2)),
            predicate: eq_int(1, 0),
        },
        vec![col(1), col(2)],
    );
    let root = project(
        seqscan("t1", 1),
        vec![
            col(0),
            EvalExpr::InSubqueryRow {
                negated: false,
                subjects: vec![col(0), lit(Value::Int64(2))],
                id: 0,
            },
        ],
    );
    let p = plan_subs(
        root,
        &["a", "in"],
        vec![in_sub(candidate, true, int_key(2))],
    );

    let rows = run(&p, &cat, &mut session);
    assert_eq!(rows.len(), 3);
    assert_eq!(
        (int(&rows[0][0]), int(&rows[0][1])),
        (1, 0),
        "a=1: correlated set empty -> (1,2) not in"
    );
    assert_eq!(
        (int(&rows[1][0]), int(&rows[1][1])),
        (2, 1),
        "a=2: candidate (2,2) == probe (2,2) -> in"
    );
    assert_eq!(
        (int(&rows[2][0]), int(&rows[2][1])),
        (3, 0),
        "a=3: correlated set empty -> not in"
    );
}

#[test]
fn non_correlated_subquery_runs_with_empty_outer() {
    // The SAME subplan as the correlated scalar test, but marked non-correlated: the
    // correlation rule then runs it with an EMPTY outer, so SingleRow yields a
    // zero-width row and Column(0) is out of range -> a loud error. This pins that the
    // `correlated` flag (not the presence of an outer row) selects the outer slice.
    let (mut session, cat) = db_with_table("CREATE TABLE t1(a Int64 NULL)");
    let r1 = table_id(&cat, "t1");
    seed(&mut session, &cat, r1, &[(1, vec![Value::Int64(1)])]);

    let subplan = project(PlanNode::SingleRow, vec![col(0)]);
    let root = project(seqscan("t1", 1), vec![EvalExpr::ScalarSubquery(0)]);
    let p = plan_subs(root, &["s"], vec![sub(subplan, false)]);

    assert!(
        run_err(&p, &cat, &mut session).is_err(),
        "a non-correlated subplan is run with an empty outer, so a Column(outer) ref is out of range"
    );
}

// ----- (5) id guard --------------------------------------------------------

#[test]
fn subquery_id_out_of_range_errors() {
    // Each callback guards the id (`.get(id)`): an index past the `subqueries` vector
    // is a loud Error, never a panic on `subqueries[id]`. One subplan (index 0) exists;
    // every reference uses id 5.
    let (mut session, cat) = db_with_table("CREATE TABLE t2(a Int64 NULL)");
    let one = || vec![sub(seqscan("t2", 1), false)];

    let scalar = select_expr(EvalExpr::ScalarSubquery(5), one());
    assert!(
        run_err(&scalar, &cat, &mut session).is_err(),
        "scalar subquery id out of range"
    );

    let exists = select_expr(
        EvalExpr::Exists {
            negated: false,
            id: 5,
        },
        one(),
    );
    assert!(
        run_err(&exists, &cat, &mut session).is_err(),
        "EXISTS id out of range"
    );

    let in_sub = select_expr(
        EvalExpr::InSubquery {
            negated: false,
            subject: Box::new(lit(Value::Int64(1))),
            id: 5,
        },
        one(),
    );
    assert!(
        run_err(&in_sub, &cat, &mut session).is_err(),
        "IN subquery id out of range"
    );
}
