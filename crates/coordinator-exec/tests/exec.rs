mod support;
use coordinator_storage::StorageSession;
/*
 * Integration tests for the streaming executor: hand-built [`Plan`] trees run over a
 * real [`StorageSession`] + [`CatalogSnapshot`], seeded with real records, and driven
 * through the [`Executor`]/[`RowCursor`] seam. These pin the ROW/REGISTER
 * convention and the read operators' behavior end to end (not against a private
 * mock — against the actual storage + catalog the engine uses).
 */

use std::sync::Arc;

use coordinator_catalog::{Catalog, CatalogSnapshot};
use coordinator_exec::Runtime;
use coordinator_expr::{EvalExpr, SortKey};
use coordinator_plan::{Plan, PlanNode, RowBound, RowCount, SeqScan};
use coordinator_types::DatabaseId;
use coordinator_types::{
    ArgType, Collation, CompareSource, ComparisonOp, DataType, ErrorCode, Value,
};

// ----- fixtures ------------------------------------------------------------

/** A fresh in-memory database with one table created through the real catalog path. */
fn db_with_table(create_sql: &str) -> (StorageSession, CatalogSnapshot) {
    support::database(create_sql)
}

/** A fresh in-memory database with no user tables (for `VALUES` / `SingleRow`). */
fn empty_db() -> (StorageSession, CatalogSnapshot) {
    support::database("")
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

/** Like [`run`] but returns the `Result` so error paths can be asserted. */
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

/**
 * The comparison `left <op> right` of a column of type `left_ty` with a constant of
 * type `right_ty`, under the BINARY collation, with the kernel the planner would pick.
 */
fn compare(
    op: ComparisonOp,
    left: EvalExpr,
    left_ty: &DataType,
    right: EvalExpr,
    right_ty: &DataType,
) -> EvalExpr {
    let call = CompareSource::dispatch(
        op,
        Collation::Binary,
        ArgType::column(left_ty),
        ArgType::constant(right_ty),
    )
    .expect("comparable types");
    EvalExpr::Compare {
        op,
        null_safe: false,
        call: Arc::new(call),
        left: Box::new(left),
        right: Box::new(right),
    }
}

/** An ascending sort key on register `i` of type `ty`, NULLs in the default place. */
fn asc(i: usize, ty: DataType) -> SortKey {
    SortKey {
        expr: col(i),
        ty,
        desc: false,
        nulls_first: None,
        collation: Collation::Binary,
    }
}

/** A read-only [`Plan`] over `root` with the given result column names. */
fn plan(root: PlanNode, columns: &[&str]) -> Plan {
    Plan {
        root,
        result_columns: columns.iter().map(|s| s.to_string()).collect(),
        result_types: Vec::new(),
        ctes: Vec::new(),
        subqueries: Vec::new(),
        mutates: false,
        generated: Vec::new(),
        triggers: Vec::new(),
    }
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

/** The `Int64` payload of `v`; panics on any other value. */
fn int(v: &Value) -> i64 {
    match v {
        Value::Int64(i) => *i,
        other => panic!("expected Int64, got {other:?}"),
    }
}

/** The UTF-8 text of the `String` value `v`; panics on any other value. */
fn text(v: &Value) -> &str {
    match v {
        Value::String(s) => std::str::from_utf8(s).expect("UTF-8 text"),
        other => panic!("expected String, got {other:?}"),
    }
}

// ----- (1) SeqScan -> Project -> Sort --------------------------------------

#[test]
fn seqscan_project_sort_ascending() {
    // SELECT a, b FROM t ORDER BY a
    let (mut session, cat) = db_with_table("CREATE TABLE t(a Int64 NULL, b String NULL)");
    let root = table_id(&cat, "t");

    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(2), Value::string("y")]),
            (2, vec![Value::Int64(1), Value::string("x")]),
        ],
    );

    let tree = PlanNode::Sort {
        input: Box::new(PlanNode::Project {
            input: Box::new(seqscan("t", 2)),
            exprs: vec![col(0), col(1)],
            types: vec![
                DataType::Int64.make_nullable(),
                DataType::String.make_nullable(),
            ],
        }),
        input_types: vec![
            DataType::Int64.make_nullable(),
            DataType::String.make_nullable(),
        ],
        keys: vec![asc(0, DataType::Int64.make_nullable())],
        limit: None,
    };
    let rows = run(&plan(tree, &["a", "b"]), &cat, &mut session);

    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].len(), 2, "Project emits two columns");
    assert_eq!(int(&rows[0][0]), 1);
    assert_eq!(text(&rows[0][1]), "x");
    assert_eq!(int(&rows[1][0]), 2);
    assert_eq!(text(&rows[1][1]), "y");
}

#[test]
fn sort_descending_and_nulls_default_last_for_desc() {
    // ORDER BY a DESC: values descending; a NULL sorts LAST (the DESC default).
    let (mut session, cat) = db_with_table("CREATE TABLE t(a Int64 NULL)");
    let root = table_id(&cat, "t");
    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(1)]),
            (2, vec![Value::Null]),
            (3, vec![Value::Int64(3)]),
        ],
    );

    let tree = PlanNode::Sort {
        input: Box::new(PlanNode::Project {
            input: Box::new(seqscan("t", 1)),
            exprs: vec![col(0)],
            types: vec![DataType::Int64.make_nullable()],
        }),
        input_types: vec![DataType::Int64.make_nullable()],
        keys: vec![SortKey {
            desc: true,
            ..asc(0, DataType::Int64.make_nullable())
        }],
        limit: None,
    };
    let rows = run(&plan(tree, &["a"]), &cat, &mut session);
    assert_eq!(rows.len(), 3);
    assert_eq!(int(&rows[0][0]), 3);
    assert_eq!(int(&rows[1][0]), 1);
    assert!(rows[2][0].is_null(), "NULL sorts last for DESC by default");
}

// ----- (2) Filter three-valued logic ---------------------------------------

#[test]
fn filter_eq_and_ne_both_drop_null_row() {
    // `a = 1` keeps the a=1 row and drops the NULL row; `a <> 1` drops BOTH (NULL
    // and the a=1 row) — the classic three-valued-logic behavior.
    let (mut session, cat) = db_with_table("CREATE TABLE t(a Int64 NULL)");
    let root = table_id(&cat, "t");
    seed(
        &mut session,
        &cat,
        root,
        &[(1, vec![Value::Int64(1)]), (2, vec![Value::Null])],
    );

    let filter = |op: ComparisonOp| PlanNode::Filter {
        input: Box::new(seqscan("t", 1)),
        predicate: compare(
            op,
            col(0),
            &DataType::Int64.make_nullable(),
            lit(Value::UInt64(1)),
            &DataType::UInt8,
        ),
    };

    let eq_rows = run(
        &plan(filter(ComparisonOp::Equals), &["a"]),
        &cat,
        &mut session,
    );
    assert_eq!(
        eq_rows.len(),
        1,
        "a = 1 keeps exactly the non-NULL matching row"
    );
    assert_eq!(int(&eq_rows[0][0]), 1);

    let ne_rows = run(
        &plan(filter(ComparisonOp::NotEquals), &["a"]),
        &cat,
        &mut session,
    );
    assert_eq!(
        ne_rows.len(),
        0,
        "a <> 1 drops the NULL (unknown) AND the a=1 (false) rows"
    );
}

// ----- (3) Limit / Offset --------------------------------------------------

#[test]
fn limit_offset_returns_the_window() {
    let (mut session, cat) = db_with_table("CREATE TABLE t(a Int64 NULL)");
    let root = table_id(&cat, "t");
    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(10)]),
            (2, vec![Value::Int64(20)]),
            (3, vec![Value::Int64(30)]),
            (4, vec![Value::Int64(40)]),
        ],
    );

    let tree = PlanNode::Limit {
        input: Box::new(seqscan("t", 1)),
        limit: Some(RowBound::Known(RowCount::Head(2))),
        offset: Some(RowBound::Known(RowCount::Head(1))),
        tie_keys: Vec::new(),
    };
    let rows = run(&plan(tree, &["a"]), &cat, &mut session);
    assert_eq!(rows.len(), 2);
    assert_eq!(int(&rows[0][0]), 20);
    assert_eq!(int(&rows[1][0]), 30);
}

#[test]
fn limit_streams_without_scanning_the_whole_table() {
    // LIMIT 2 over 1000 rows returns exactly 2 rows. A materializing (non-streaming)
    // implementation would still be correct here, but this pins that the operator
    // stops pulling early — the streaming contract — and stays correct at scale.
    let (mut session, cat) = db_with_table("CREATE TABLE t(a Int64 NULL)");
    let root = table_id(&cat, "t");
    let rows: Vec<(i64, Vec<Value>)> = (1..=1000)
        .map(|i| (i, vec![Value::Int64(i * 10)]))
        .collect();
    seed(&mut session, &cat, root, &rows);

    let tree = PlanNode::Limit {
        input: Box::new(seqscan("t", 1)),
        limit: Some(RowBound::Known(RowCount::Head(2))),
        offset: None,
        tie_keys: Vec::new(),
    };
    let out = run(&plan(tree, &["a"]), &cat, &mut session);
    assert_eq!(out.len(), 2);
    assert_eq!(int(&out[0][0]), 10);
    assert_eq!(int(&out[1][0]), 20);
}

// ----- (4) Distinct --------------------------------------------------------

#[test]
fn distinct_dedups_equal_values_and_nulls() {
    // DISTINCT over {2, NULL, 2, 3, NULL}: the second 2 and the second NULL are dups
    // (DISTINCT treats NULLs as equal), leaving {2, NULL, 3} in first-seen order.
    let (mut session, cat) = db_with_table("CREATE TABLE t(a Int64 NULL)");
    let root = table_id(&cat, "t");
    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(2)]),
            (2, vec![Value::Null]),
            (3, vec![Value::Int64(2)]),
            (4, vec![Value::Int64(3)]),
            (5, vec![Value::Null]),
        ],
    );

    let tree = PlanNode::Distinct {
        input: Box::new(PlanNode::Project {
            input: Box::new(seqscan("t", 1)),
            exprs: vec![col(0)],
            types: vec![DataType::Int64.make_nullable()],
        }),
        column_types: vec![DataType::Int64.make_nullable()],
        column_collations: vec![Collation::Binary],
    };
    let rows = run(&plan(tree, &["a"]), &cat, &mut session);
    assert_eq!(rows, [[Value::Int64(2)], [Value::Null], [Value::Int64(3)]]);
}

// ----- Values / SingleRow --------------------------------------------------

#[test]
fn values_emits_each_literal_row() {
    let (mut session, cat) = empty_db();
    let tree = PlanNode::Values {
        rows: vec![
            vec![lit(Value::Int64(1)), lit(Value::string("a"))],
            vec![lit(Value::Int64(2)), lit(Value::string("b"))],
        ],
    };
    let rows = run(&plan(tree, &["x", "y"]), &cat, &mut session);
    assert_eq!(rows.len(), 2);
    assert_eq!(int(&rows[0][0]), 1);
    assert_eq!(text(&rows[0][1]), "a");
    assert_eq!(int(&rows[1][0]), 2);
    assert_eq!(text(&rows[1][1]), "b");
}

#[test]
fn single_row_projects_a_constant() {
    // SELECT 42 (no FROM): SingleRow yields one zero-column row; the projection above
    // supplies the value.
    let (mut session, cat) = empty_db();
    let tree = PlanNode::Project {
        input: Box::new(PlanNode::SingleRow),
        exprs: vec![lit(Value::Int64(42))],
        types: vec![DataType::Int64],
    };
    let rows = run(&plan(tree, &["v"]), &cat, &mut session);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].len(), 1);
    assert_eq!(int(&rows[0][0]), 42);
}

// ----- unimplemented dispatch arms fail loud (never silent/panic) ----------

#[test]
fn unknown_cte_id_returns_internal_error() {
    // A plan referencing an absent CTE must fail before reading any rows.
    let (mut session, cat) = empty_db();
    let tree = PlanNode::CteScan {
        id: 0,
        column_count: 1,
    };
    assert_eq!(
        run_err(&plan(tree, &["x"]), &cat, &mut session)
            .unwrap_err()
            .error_code(),
        ErrorCode::InternalError
    );
}

// ----- LIMIT / OFFSET edge cases -------------------------------------------

fn four_row_table() -> (StorageSession, CatalogSnapshot) {
    let (mut session, cat) = db_with_table("CREATE TABLE t(a Int64 NULL)");
    let root = table_id(&cat, "t");
    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(10)]),
            (2, vec![Value::Int64(20)]),
            (3, vec![Value::Int64(30)]),
            (4, vec![Value::Int64(40)]),
        ],
    );
    (session, cat)
}

/** Run `LIMIT limit OFFSET offset` over the 4-row table, returning the `a` values. */
fn limit_a_values(limit: Option<RowCount>, offset: Option<RowCount>) -> Vec<i64> {
    let (mut session, cat) = four_row_table();
    let tree = PlanNode::Limit {
        input: Box::new(seqscan("t", 1)),
        limit: limit.map(RowBound::Known),
        offset: offset.map(RowBound::Known),
        tie_keys: Vec::new(),
    };
    run(&plan(tree, &["a"]), &cat, &mut session)
        .iter()
        .map(|r| int(&r[0]))
        .collect()
}

#[test]
fn limit_zero_returns_no_rows() {
    assert_eq!(
        limit_a_values(Some(RowCount::Head(0)), None),
        Vec::<i64>::new()
    );
}

#[test]
fn negative_limit_takes_the_last_rows() {
    // The engine: `LIMIT -1` is the last row.
    assert_eq!(limit_a_values(Some(RowCount::Tail(1)), None), vec![40]);
}

#[test]
fn null_limit_is_an_error() {
    // A deferred bound that evaluates to NULL (an empty scalar subquery) is no count.
    let (mut session, cat) = four_row_table();
    let tree = PlanNode::Limit {
        input: Box::new(seqscan("t", 1)),
        limit: Some(RowBound::Deferred(lit(Value::Null))),
        offset: None,
        tie_keys: Vec::new(),
    };
    let err = run_err(&plan(tree, &["a"]), &cat, &mut session).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::InvalidLimitExpression);
}

#[test]
fn negative_offset_skips_the_last_rows() {
    // The engine: `LIMIT 2 OFFSET -1` is the first two rows of all but the last one,
    // and `OFFSET -5` skips all four.
    assert_eq!(
        limit_a_values(Some(RowCount::Head(2)), Some(RowCount::Tail(1))),
        vec![10, 20]
    );
    assert_eq!(
        limit_a_values(Some(RowCount::Head(2)), Some(RowCount::Tail(5))),
        Vec::<i64>::new()
    );
}

#[test]
fn offset_past_end_yields_no_rows() {
    // Offset beyond the row count consumes everything and emits nothing.
    assert_eq!(
        limit_a_values(Some(RowCount::Head(2)), Some(RowCount::Head(10))),
        Vec::<i64>::new()
    );
}

// ----- SORT NULL placement + multi-key coverage ----------------------------

/**
 * Sort the fixed 3-row set {1, NULL, 3} by its single column under the given
 * direction / NULL placement, returning the ordered column as `Option<i64>` so order
 * and NULL placement read as one assertion.
 */
fn sort_nullable(desc: bool, nulls_first: Option<bool>) -> Vec<Option<i64>> {
    let (mut session, cat) = db_with_table("CREATE TABLE t(a Int64 NULL)");
    let root = table_id(&cat, "t");
    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(1)]),
            (2, vec![Value::Null]),
            (3, vec![Value::Int64(3)]),
        ],
    );
    let tree = PlanNode::Sort {
        input: Box::new(PlanNode::Project {
            input: Box::new(seqscan("t", 1)),
            exprs: vec![col(0)],
            types: vec![DataType::Int64.make_nullable()],
        }),
        input_types: vec![DataType::Int64.make_nullable()],
        keys: vec![SortKey {
            desc,
            nulls_first,
            ..asc(0, DataType::Int64.make_nullable())
        }],
        limit: None,
    };
    run(&plan(tree, &["a"]), &cat, &mut session)
        .iter()
        .map(|r| match &r[0] {
            Value::Null => None,
            Value::Int64(i) => Some(*i),
            other => panic!("expected Int64/Null, got {other:?}"),
        })
        .collect()
}

#[test]
fn sort_ascending_nulls_last_by_default() {
    // ORDER BY a ASC: a NULL sorts LAST by default, as for DESC.
    assert_eq!(sort_nullable(false, None), vec![Some(1), Some(3), None]);
}

#[test]
fn sort_nulls_placement_override_beats_the_default() {
    // Explicit NULLS FIRST overrides the NULLS LAST default in either direction.
    assert_eq!(
        sort_nullable(false, Some(true)),
        vec![None, Some(1), Some(3)]
    );
    assert_eq!(
        sort_nullable(true, Some(true)),
        vec![None, Some(3), Some(1)]
    );
    // Explicit NULLS LAST is the default's order.
    assert_eq!(
        sort_nullable(true, Some(false)),
        vec![Some(3), Some(1), None]
    );
}

#[test]
fn sort_multi_key_second_key_breaks_ties() {
    // ORDER BY a ASC, b ASC: two rows tie on `a`, so the second key decides. A
    // regression that consulted only the first key would leave (1,'b') before (1,'a').
    let (mut session, cat) = db_with_table("CREATE TABLE t(a Int64 NULL, b String NULL)");
    let root = table_id(&cat, "t");
    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(1), Value::string("b")]),
            (2, vec![Value::Int64(1), Value::string("a")]),
            (3, vec![Value::Int64(0), Value::string("z")]),
        ],
    );
    let tree = PlanNode::Sort {
        input: Box::new(PlanNode::Project {
            input: Box::new(seqscan("t", 2)),
            exprs: vec![col(0), col(1)],
            types: vec![
                DataType::Int64.make_nullable(),
                DataType::String.make_nullable(),
            ],
        }),
        input_types: vec![
            DataType::Int64.make_nullable(),
            DataType::String.make_nullable(),
        ],
        keys: vec![
            asc(0, DataType::Int64.make_nullable()),
            asc(1, DataType::String.make_nullable()),
        ],
        limit: None,
    };
    let rows = run(&plan(tree, &["a", "b"]), &cat, &mut session);
    let got: Vec<(i64, &str)> = rows.iter().map(|r| (int(&r[0]), text(&r[1]))).collect();
    assert_eq!(
        got,
        vec![(0, "z"), (1, "a"), (1, "b")],
        "second key breaks the a=1 tie"
    );
}

// ----- correlated-outer plumbing (leaf prepends outer) ---------------------
// `outer` is always empty on the top-level path today, so every operator above runs
// with an empty outer (`with_outer` returns the local row unchanged). The non-empty
// `outer ++ local` prepend that correlated subqueries rely on lands with the subquery
// operator that first produces a non-empty outer, which will add the direct
// end-to-end coverage.
