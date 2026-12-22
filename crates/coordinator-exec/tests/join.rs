mod support;
use coordinator_storage::StorageSession;
/*
 * Integration tests for the `Join` operator: hand-built [`Plan`] trees run over a
 * real [`StorageSession`] + [`CatalogSnapshot`] seeded with real records, driven through the
 * [`Executor`]/[`RowCursor`] seam. They pin the `left ++ right` row layout, the outer
 * NULL-fill semantics, three-valued `on`, and that NestedLoop and Hash agree on the
 * same equijoin — against the actual storage the engine uses, not a mock.
 */

use std::sync::Arc;

use coordinator_catalog::{Catalog, CatalogSnapshot};
use coordinator_exec::Runtime;
use coordinator_expr::EvalExpr;
use coordinator_plan::{Join, JoinStrategy, JoinType, Plan, PlanNode, SeqScan};
use coordinator_types::DatabaseId;
use coordinator_types::{ArgType, Collation, CompareSource, ComparisonOp, DataType, Value};

// ----- fixtures ------------------------------------------------------------

/** A fresh in-memory database with two tables created through the real catalog path. */
fn db_with_two_tables(sql_a: &str, sql_b: &str) -> (StorageSession, CatalogSnapshot) {
    support::database(&format!("{sql_a};{sql_b}"))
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

// ----- expr / plan builders ------------------------------------------------

/** An expression reading register `i` of the current row. */
fn col(i: usize) -> EvalExpr {
    EvalExpr::Column(i)
}

/** An `Int64` value. */
fn v_i(i: i64) -> Value {
    Value::Int64(i)
}

/** A `String` value. */
fn v_t(s: &str) -> Value {
    Value::string(s)
}

/**
 * `col(a) <op> col(b)` over two registers of type `ty` under BINARY, with the kernel the
 * planner would pick; `null_safe` makes it `IS` / `IS NOT`.
 */
fn compare(op: ComparisonOp, null_safe: bool, a: usize, b: usize, ty: &DataType) -> EvalExpr {
    let call = CompareSource::dispatch(
        op,
        Collation::Binary,
        ArgType::column(ty),
        ArgType::column(ty),
    )
    .expect("comparable types");
    EvalExpr::Compare {
        op,
        null_safe,
        call: Arc::new(call),
        left: Box::new(col(a)),
        right: Box::new(col(b)),
    }
}

/** The type of the tables' `Int64 NULL` columns. */
fn int_column() -> DataType {
    DataType::Int64.make_nullable()
}

/**
 * `col(a) = col(b)` over `Int64 NULL` registers — the equijoin `on` for the standard
 * tables, bound against the combined 6-wide row (`l.id` at 0, `r.id` at 3).
 */
fn eq(a: usize, b: usize) -> EvalExpr {
    compare(ComparisonOp::Equals, false, a, b, &int_column())
}

/**
 * `col(a) <> col(b)` over `String NULL` registers — a residual predicate carried in `on`
 * BEYOND the equijoin key, so a bucket hit whose non-key columns fail it must be dropped.
 */
fn ne(a: usize, b: usize) -> EvalExpr {
    compare(
        ComparisonOp::NotEquals,
        false,
        a,
        b,
        &DataType::String.make_nullable(),
    )
}

/**
 * `col(a) IS col(b)` over `String NULL` registers — a NULL-safe equality, where
 * `NULL IS NULL` is TRUE. Never a hash key (the hash's NULL-excludes-match path can't
 * reproduce that), so it stays in the residual `on`.
 */
fn is_eq(a: usize, b: usize) -> EvalExpr {
    compare(
        ComparisonOp::Equals,
        true,
        a,
        b,
        &DataType::String.make_nullable(),
    )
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

/**
 * A `Join` node of `left` and `right` (with their row widths) using `strategy`. The
 * missing side of an outer join's unmatched row is all NULLs: the binder types every
 * register of that side Nullable.
 */
#[allow(clippy::too_many_arguments)]
fn join_node(
    left: PlanNode,
    left_width: usize,
    right: PlanNode,
    right_width: usize,
    join_type: JoinType,
    on: Option<EvalExpr>,
    strategy: JoinStrategy,
) -> PlanNode {
    PlanNode::Join(Join {
        left: Box::new(left),
        left_width,
        right: Box::new(right),
        right_width,
        on,
        strategy,
        left_fill: match join_type {
            JoinType::Right | JoinType::Full => vec![Value::Null; left_width],
            _ => Vec::new(),
        },
        right_fill: match join_type {
            JoinType::Left | JoinType::Full => vec![Value::Null; right_width],
            _ => Vec::new(),
        },
        join_type,
        runtime_filters: Vec::new(),
    })
}

/** A [`Plan`] over `root` with no result column names. */
fn plan(root: PlanNode) -> Plan {
    Plan {
        root,
        result_columns: Vec::new(),
        result_types: Vec::new(),
        ctes: Vec::new(),
        subqueries: Vec::new(),
        mutates: false,
        generated: Vec::new(),
        triggers: Vec::new(),
    }
}

/**
 * The Hash strategy for the standard tables: key on column 0 of each side under
 * BINARY (`l.id` in the left row, `r.id` in the right row).
 */
fn hash_strategy() -> JoinStrategy {
    JoinStrategy::Hash {
        left_keys: vec![col(0)],
        right_keys: vec![col(0)],
        key_types: vec![int_column()],
        key_collations: vec![Collation::Binary],
    }
}

/**
 * A TWO-key Hash strategy: key on columns 0 and 1 of each side (both under BINARY). The
 * planner emits this for `a.k1=b.k1 AND a.k2=b.k2`, stripping BOTH equi-keys from `on`.
 */
fn hash_strategy_2key() -> JoinStrategy {
    JoinStrategy::Hash {
        left_keys: vec![col(0), col(1)],
        right_keys: vec![col(0), col(1)],
        key_types: vec![int_column(), int_column()],
        key_collations: vec![Collation::Binary, Collation::Binary],
    }
}

// ----- comparable normalization (order-independent set assertions) ---------

/**
 * Render one value to a comparable, representation-tagged token so a `Vec<Value>`
 * result set can be sorted and compared as a set (`i2` != `t2` != `NULL`).
 */
fn cell(v: &Value) -> String {
    match v {
        Value::Null => "NULL".to_string(),
        Value::Int64(i) => format!("i{i}"),
        Value::String(s) => format!("t{}", String::from_utf8_lossy(s)),
        other => format!("{other:?}"),
    }
}

/** The rows rendered through [`cell`] and sorted, for order-independent comparison. */
fn norm_sorted(rows: &[Vec<Value>]) -> Vec<Vec<String>> {
    let mut v: Vec<Vec<String>> = rows.iter().map(|r| r.iter().map(cell).collect()).collect();
    v.sort();
    v
}

fn standard_lr() -> (StorageSession, CatalogSnapshot) {
    let (mut session, cat) = db_with_two_tables(
        "CREATE TABLE l(id Int64 NULL, name String NULL)",
        "CREATE TABLE r(id Int64 NULL, val String NULL)",
    );
    seed(
        &mut session,
        &cat,
        table_id(&cat, "l"),
        &[
            (1, vec![v_i(1), v_t("a")]),
            (2, vec![v_i(2), v_t("b")]),
            (3, vec![v_i(3), v_t("c")]),
        ],
    );
    seed(
        &mut session,
        &cat,
        table_id(&cat, "r"),
        &[
            (1, vec![v_i(2), v_t("x")]),
            (2, vec![v_i(3), v_t("y")]),
            (3, vec![v_i(5), v_t("z")]),
        ],
    );
    (session, cat)
}

// ----- (1) INNER equijoin: NestedLoop and Hash agree -----------------------

#[test]
fn inner_equijoin_nested_loop_and_hash_agree() {
    let (mut session, cat) = standard_lr();

    // Matches: l.id=2 -> r.id=2 (b,x); l.id=3 -> r.id=3 (c,y). Combined layout is

    let expected = vec![
        vec![v_i(2), v_t("b"), v_i(2), v_t("x")],
        vec![v_i(3), v_t("c"), v_i(3), v_t("y")],
    ];

    let nl = run(
        &plan(join_node(
            seqscan("l", 2),
            2,
            seqscan("r", 2),
            2,
            JoinType::Inner,
            Some(eq(0, 2)),
            JoinStrategy::NestedLoop,
        )),
        &cat,
        &mut session,
    );
    let hash = run(
        &plan(join_node(
            seqscan("l", 2),
            2,
            seqscan("r", 2),
            2,
            JoinType::Inner,
            Some(eq(0, 2)),
            hash_strategy(),
        )),
        &cat,
        &mut session,
    );

    assert_eq!(
        nl.len(),
        2,
        "inner equijoin keeps only the two matched pairs"
    );
    assert!(
        nl.iter().all(|r| r.len() == 4),
        "combined width is WL+WR = 6"
    );
    assert_eq!(norm_sorted(&nl), norm_sorted(&expected));
    assert_eq!(norm_sorted(&hash), norm_sorted(&expected));
    assert_eq!(
        norm_sorted(&nl),
        norm_sorted(&hash),
        "NestedLoop and Hash must agree"
    );
}

// ----- (2) LEFT join: unmatched left row gets a NULL-filled right half ------

#[test]
fn left_join_null_fills_unmatched_right_half() {
    let (mut session, cat) = standard_lr();

    let rows = run(
        &plan(join_node(
            seqscan("l", 2),
            2,
            seqscan("r", 2),
            2,
            JoinType::Left,
            Some(eq(0, 2)),
            JoinStrategy::NestedLoop,
        )),
        &cat,
        &mut session,
    );

    // Every left row survives; l.id=1 matched nothing so its right half is all NULL.
    let expected = vec![
        vec![v_i(1), v_t("a"), Value::Null, Value::Null],
        vec![v_i(2), v_t("b"), v_i(2), v_t("x")],
        vec![v_i(3), v_t("c"), v_i(3), v_t("y")],
    ];
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().all(|r| r.len() == 4));
    assert_eq!(norm_sorted(&rows), norm_sorted(&expected));

    // The unmatched left row's right half (registers 3..6) is entirely NULL.
    let unmatched = rows
        .iter()
        .find(|r| cell(&r[0]) == "i1")
        .expect("l.id=1 row present");
    assert!(
        unmatched[2..4].iter().all(Value::is_null),
        "right half NULL-filled"
    );
}

// ----- (3) CROSS join: full product, width WL+WR ---------------------------

#[test]
fn cross_join_is_the_full_product() {
    let (mut session, cat) = standard_lr();

    let rows = run(
        &plan(join_node(
            seqscan("l", 2),
            2,
            seqscan("r", 2),
            2,
            JoinType::Cross,
            None, // a CROSS carries no ON and keeps every pair
            JoinStrategy::NestedLoop,
        )),
        &cat,
        &mut session,
    );

    assert_eq!(rows.len(), 9, "3 left x 3 right = 9 pairs");
    assert!(
        rows.iter().all(|r| r.len() == 4),
        "each pair is width WL+WR = 6"
    );
    // Every (left.id, right.id) combination appears exactly once.
    let mut pairs: Vec<(i64, i64)> = rows
        .iter()
        .map(|r| (as_int(&r[0]), as_int(&r[2])))
        .collect();
    pairs.sort();
    let mut expected: Vec<(i64, i64)> = [1, 2, 3]
        .iter()
        .flat_map(|&l| [2, 3, 5].iter().map(move |&r| (l, r)))
        .collect();
    expected.sort();
    assert_eq!(pairs, expected);
}

// ----- (4) NULL join key never matches (Hash) ------------------------------

#[test]
fn hash_null_join_key_does_not_match() {
    let (mut session, cat) = db_with_two_tables(
        "CREATE TABLE l(id Int64 NULL, name String NULL)",
        "CREATE TABLE r(id Int64 NULL, val String NULL)",
    );
    seed(
        &mut session,
        &cat,
        table_id(&cat, "l"),
        &[
            (1, vec![v_i(1), v_t("a")]),
            (2, vec![Value::Null, v_t("n")]), // NULL key
            (3, vec![v_i(2), v_t("b")]),
        ],
    );
    seed(
        &mut session,
        &cat,
        table_id(&cat, "r"),
        &[(1, vec![v_i(2), v_t("x")]), (2, vec![v_i(9), v_t("z")])],
    );

    let rows = run(
        &plan(join_node(
            seqscan("l", 2),
            2,
            seqscan("r", 2),
            2,
            JoinType::Inner,
            Some(eq(0, 2)),
            hash_strategy(),
        )),
        &cat,
        &mut session,
    );

    // Only l.id=2 <-> r.id=2 matches; the NULL-id row and l.id=1 match nothing.
    let expected = vec![vec![v_i(2), v_t("b"), v_i(2), v_t("x")]];
    assert_eq!(norm_sorted(&rows), norm_sorted(&expected));
    assert!(
        rows.iter().all(|r| cell(&r[1]) != "tn"),
        "the NULL-key left row must never appear in an inner join"
    );
}

// ----- (5) FULL join emits unmatched rows of BOTH sides, NULL-filled -------

#[test]
fn full_join_emits_unmatched_both_sides() {
    let (mut session, cat) = standard_lr();

    let rows = run(
        &plan(join_node(
            seqscan("l", 2),
            2,
            seqscan("r", 2),
            2,
            JoinType::Full,
            Some(eq(0, 2)),
            JoinStrategy::NestedLoop,
        )),
        &cat,
        &mut session,
    );

    let expected = vec![
        vec![v_i(2), v_t("b"), v_i(2), v_t("x")],         // match
        vec![v_i(3), v_t("c"), v_i(3), v_t("y")],         // match
        vec![v_i(1), v_t("a"), Value::Null, Value::Null], // left-only
        vec![Value::Null, Value::Null, v_i(5), v_t("z")], // right-only
    ];
    assert_eq!(rows.len(), 4);
    assert!(rows.iter().all(|r| r.len() == 4));
    assert_eq!(norm_sorted(&rows), norm_sorted(&expected));
}

// ----- (5b) RIGHT join via Hash: unmatched right row NULL-filled -----------

#[test]
fn right_join_hash_emits_unmatched_right() {
    let (mut session, cat) = standard_lr();

    let rows = run(
        &plan(join_node(
            seqscan("l", 2),
            2,
            seqscan("r", 2),
            2,
            JoinType::Right,
            Some(eq(0, 2)),
            hash_strategy(),
        )),
        &cat,
        &mut session,
    );

    // Every right row survives; r.id=5 matched no left so its left half is NULL. The
    // unmatched LEFT row (l.id=1) is NOT emitted by a RIGHT join.
    let expected = vec![
        vec![v_i(2), v_t("b"), v_i(2), v_t("x")],
        vec![v_i(3), v_t("c"), v_i(3), v_t("y")],
        vec![Value::Null, Value::Null, v_i(5), v_t("z")],
    ];
    assert_eq!(rows.len(), 3);
    assert_eq!(norm_sorted(&rows), norm_sorted(&expected));
}

// ----- (6) Hash FULL: NULL build-side key still emitted via outer path ------

#[test]
fn hash_full_join_null_build_key_still_emitted() {
    // r has a NULL-id row: excluded from the hash table (unmatchable) but a FULL join
    // must still emit it NULL-filled on the left.
    let (mut session, cat) = db_with_two_tables(
        "CREATE TABLE l(id Int64 NULL, name String NULL)",
        "CREATE TABLE r(id Int64 NULL, val String NULL)",
    );
    seed(
        &mut session,
        &cat,
        table_id(&cat, "l"),
        &[(1, vec![v_i(1), v_t("a")]), (2, vec![v_i(2), v_t("b")])],
    );
    seed(
        &mut session,
        &cat,
        table_id(&cat, "r"),
        &[
            (1, vec![v_i(2), v_t("x")]),
            (2, vec![Value::Null, v_t("n")]),
        ],
    );

    let rows = run(
        &plan(join_node(
            seqscan("l", 2),
            2,
            seqscan("r", 2),
            2,
            JoinType::Full,
            Some(eq(0, 2)),
            hash_strategy(),
        )),
        &cat,
        &mut session,
    );

    let expected = vec![
        vec![v_i(2), v_t("b"), v_i(2), v_t("x")],         // match
        vec![v_i(1), v_t("a"), Value::Null, Value::Null], // left-only
        vec![Value::Null, Value::Null, Value::Null, v_t("n")], // right-only (NULL key)
    ];
    assert_eq!(rows.len(), 3);
    assert_eq!(norm_sorted(&rows), norm_sorted(&expected));
}

// ----- (8) Hash fan-out: duplicate build-side keys emit every matched pair --

#[test]
fn hash_duplicate_build_keys_emit_all_matches() {
    // Two RIGHT rows share join key id=2, so that key's hash bucket holds TWO indices.
    // A probe on l.id=2 must emit BOTH pairs — this is the only test that exercises a
    // multi-index bucket, so a regression that kept one row per key would slip past the
    // others but fail here. NestedLoop must agree.
    let (mut session, cat) = db_with_two_tables(
        "CREATE TABLE l(id Int64 NULL, name String NULL)",
        "CREATE TABLE r(id Int64 NULL, val String NULL)",
    );
    seed(
        &mut session,
        &cat,
        table_id(&cat, "l"),
        &[(1, vec![v_i(2), v_t("b")]), (2, vec![v_i(7), v_t("c")])],
    );
    seed(
        &mut session,
        &cat,
        table_id(&cat, "r"),
        &[
            (1, vec![v_i(2), v_t("x")]), // key 2
            (2, vec![v_i(2), v_t("y")]), // key 2 again -> same bucket, two indices
            (3, vec![v_i(9), v_t("z")]),
        ],
    );

    let expected = vec![
        vec![v_i(2), v_t("b"), v_i(2), v_t("x")],
        vec![v_i(2), v_t("b"), v_i(2), v_t("y")],
    ];

    let hash = run(
        &plan(join_node(
            seqscan("l", 2),
            2,
            seqscan("r", 2),
            2,
            JoinType::Inner,
            Some(eq(0, 2)),
            hash_strategy(),
        )),
        &cat,
        &mut session,
    );
    let nl = run(
        &plan(join_node(
            seqscan("l", 2),
            2,
            seqscan("r", 2),
            2,
            JoinType::Inner,
            Some(eq(0, 2)),
            JoinStrategy::NestedLoop,
        )),
        &cat,
        &mut session,
    );

    assert_eq!(
        hash.len(),
        2,
        "both right rows sharing key 2 must be emitted"
    );
    assert_eq!(norm_sorted(&hash), norm_sorted(&expected));
    assert_eq!(
        norm_sorted(&hash),
        norm_sorted(&nl),
        "NestedLoop and Hash agree on fan-out"
    );
}

// ----- (9) Residual `on` beyond the equijoin key (Hash) --------------------

#[test]
fn hash_residual_on_beyond_the_equijoin_drops_nonmatching_bucket_hits() {
    // `on = (l.id = r.id) AND (l.name <> r.val)`: the key equality only gets a row into
    // the bucket; the residual then decides. A hash path that stopped re-checking the
    // full `on` on a bucket hit would wrongly emit the residual-failing pairs.
    let (mut session, cat) = db_with_two_tables(
        "CREATE TABLE l(id Int64 NULL, name String NULL)",
        "CREATE TABLE r(id Int64 NULL, val String NULL)",
    );
    seed(
        &mut session,
        &cat,
        table_id(&cat, "l"),
        &[
            (1, vec![v_i(2), v_t("b")]), // key 2: one bucket hit passes the residual
            (2, vec![v_i(5), v_t("m")]), // key 5: its only bucket hit FAILS the residual
        ],
    );
    seed(
        &mut session,
        &cat,
        table_id(&cat, "r"),
        &[
            (1, vec![v_i(2), v_t("b")]), // key hit for l.id=2 but val == l.name -> FALSE
            (2, vec![v_i(2), v_t("q")]), // key hit for l.id=2 and val != l.name -> TRUE
            (3, vec![v_i(5), v_t("m")]), // key hit for l.id=5 but val == l.name -> FALSE
        ],
    );

    let on = EvalExpr::And(Box::new(eq(0, 2)), Box::new(ne(1, 3)));

    // INNER: only the (b,q) pair survives; both (b,b) and (m,m) bucket hits are dropped.
    let inner_expected = vec![vec![v_i(2), v_t("b"), v_i(2), v_t("q")]];
    let hash_inner = run(
        &plan(join_node(
            seqscan("l", 2),
            2,
            seqscan("r", 2),
            2,
            JoinType::Inner,
            Some(on.clone()),
            hash_strategy(),
        )),
        &cat,
        &mut session,
    );
    let nl_inner = run(
        &plan(join_node(
            seqscan("l", 2),
            2,
            seqscan("r", 2),
            2,
            JoinType::Inner,
            Some(on.clone()),
            JoinStrategy::NestedLoop,
        )),
        &cat,
        &mut session,
    );
    assert_eq!(
        hash_inner.len(),
        1,
        "residual drops the (b,b) and (m,m) bucket hits"
    );
    assert_eq!(norm_sorted(&hash_inner), norm_sorted(&inner_expected));
    assert_eq!(
        norm_sorted(&hash_inner),
        norm_sorted(&nl_inner),
        "Hash and NestedLoop agree"
    );

    // LEFT: l.id=2 has a residual-passing match (kept as the pair, not NULL-filled);
    // l.id=5's only bucket hit fails the residual, so it is NULL-filled — proving a
    // residual failure leaves the row unmatched rather than emitting the bucket hit.
    let left_expected = vec![
        vec![v_i(2), v_t("b"), v_i(2), v_t("q")],
        vec![v_i(5), v_t("m"), Value::Null, Value::Null],
    ];
    let hash_left = run(
        &plan(join_node(
            seqscan("l", 2),
            2,
            seqscan("r", 2),
            2,
            JoinType::Left,
            Some(on),
            hash_strategy(),
        )),
        &cat,
        &mut session,
    );
    assert_eq!(hash_left.len(), 2);
    assert_eq!(norm_sorted(&hash_left), norm_sorted(&left_expected));
}

// ----- (10) Empty left side: RIGHT/FULL still emit every right row ----------

#[test]
fn empty_left_right_and_full_still_emit_all_right_rows() {
    // With an EMPTY left, RIGHT/FULL must still emit every right row NULL-filled. This
    // pins the eager right-materialization: a regression to materializing lazily on the
    // first left row would emit nothing (the left loop never runs).
    let (mut session, cat) = db_with_two_tables(
        "CREATE TABLE l(id Int64 NULL, name String NULL)",
        "CREATE TABLE r(id Int64 NULL, val String NULL)",
    );
    // `l` is intentionally left unseeded (empty); only `r` gets rows.
    seed(
        &mut session,
        &cat,
        table_id(&cat, "r"),
        &[(1, vec![v_i(2), v_t("x")]), (2, vec![v_i(5), v_t("z")])],
    );

    let expected = vec![
        vec![Value::Null, Value::Null, v_i(2), v_t("x")],
        vec![Value::Null, Value::Null, v_i(5), v_t("z")],
    ];

    for (jt, strat) in [
        (JoinType::Right, JoinStrategy::NestedLoop),
        (JoinType::Full, JoinStrategy::NestedLoop),
        (JoinType::Right, hash_strategy()),
        (JoinType::Full, hash_strategy()),
    ] {
        let label = format!("{jt:?}");
        let rows = run(
            &plan(join_node(
                seqscan("l", 2),
                2,
                seqscan("r", 2),
                2,
                jt,
                Some(eq(0, 2)),
                strat,
            )),
            &cat,
            &mut session,
        );
        assert_eq!(
            rows.len(),
            2,
            "empty left still emits both right rows (jt={label})"
        );
        assert_eq!(norm_sorted(&rows), norm_sorted(&expected), "jt={label}");
    }
}

// ----- (11) Planner equi-key STRIP is result-preserving --------------------
//
// The planner strips the conjuncts it consumed as hash keys from the `Join.on` it stores
// (`coordinator-plan`'s `choose_join_strategy`): a hash-matched pair already satisfies a
// plain `=` (its common type and collation folded into the key), so re-checking it per pair is
// pure O(output-pairs) waste. These tests are the EXECUTOR-side proof of that strip: for
// each shape the planner emits — a Hash carrying only the RESIDUAL — the result set is
// byte-identical to the semantic reference, a NestedLoop carrying the FULL predicate. They
// fail if the executor mishandles a stripped/None `on`, and (case c) if a conjunct the
// planner must NOT strip were dropped.

/**
 * Assert the strip is result-preserving for `jt`: a NestedLoop with the FULL `on` (the
 * reference) and a Hash carrying `strategy`'s keys with only `residual_on` (the planner's
 * post-strip output) must agree as sets. Both sides run over the standard 2-column `l`/`r`
 * tables (width 3), so the right columns are registers 3 and 4.
 */
fn assert_strip_matches_reference(
    session: &mut StorageSession,
    cat: &CatalogSnapshot,
    jt: JoinType,
    full_on: EvalExpr,
    strategy: JoinStrategy,
    residual_on: Option<EvalExpr>,
) {
    let reference = run(
        &plan(join_node(
            seqscan("l", 2),
            2,
            seqscan("r", 2),
            2,
            jt.clone(),
            Some(full_on),
            JoinStrategy::NestedLoop,
        )),
        cat,
        session,
    );
    let stripped = run(
        &plan(join_node(
            seqscan("l", 2),
            2,
            seqscan("r", 2),
            2,
            jt.clone(),
            residual_on,
            strategy,
        )),
        cat,
        session,
    );
    assert_eq!(
        norm_sorted(&stripped),
        norm_sorted(&reference),
        "Hash with the equi-key stripped ({jt:?}) must equal NestedLoop with the full ON",
    );
}

#[test]
fn strip_pure_equijoin_to_none_matches_full_predicate() {
    // (a) A pure equijoin `l.id = r.id` is fully consumed → the planner stores `on = None`
    // and the executor's `on_keeps` fast path keeps every hash-matched pair. Must equal the
    // full-predicate NestedLoop for INNER and every OUTER flavor (also covers case (e) with
    // no residual).
    let (mut session, cat) = standard_lr();
    for jt in [
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
    ] {
        assert_strip_matches_reference(&mut session, &cat, jt, eq(0, 2), hash_strategy(), None);
    }
}

#[test]
fn strip_leaves_residual_matches_full_predicate() {
    // (b)+(e) `on = (l.id=r.id) AND (l.name <> r.val)`: the equi-key is stripped, the `<>`
    // residual is retained and must still filter — for INNER and every OUTER flavor. The
    // fixture is chosen so the residual ACTUALLY FIRES on a hash-matched pair: the id=4 rows
    // have name "z" == val "z", so a correct residual DROPS that pair (INNER) or leaves that
    // row null-extended (LEFT/RIGHT/FULL — the riskiest OUTER path: a bucket hit rejected by
    // the residual must NOT count as a match). `standard_lr` cannot test this: there every
    // matched pair passes `<>`, so the residual is a no-op and a dropped residual would be
    // indistinguishable from a kept one.
    let (mut session, cat) = residual_filters_db();
    let full = EvalExpr::And(Box::new(eq(0, 2)), Box::new(ne(1, 3)));
    for jt in [
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
    ] {
        assert_strip_matches_reference(
            &mut session,
            &cat,
            jt,
            full.clone(),
            hash_strategy(),
            Some(ne(1, 3)),
        );
    }

    // Load-bearing for every OUTER flavor: dropping the residual (on = None) diverges,
    // because the residual-rejected id=4 pair would then survive as a match instead of being
    // filtered (INNER) or null-extended (outer). `keep` is the correct (full-predicate) row
    // count; `drop` is the wrong (no-residual) one — pinned so a silently-empty or
    // over-emitting run can't pass the set comparison. For LEFT/RIGHT the counts coincide
    // (2 == 2) but the CONTENT differs (id=4 null-extended vs id=4 paired), which the
    // `assert_ne!` on the normalized sets catches.
    for (jt, keep, drop) in [
        (JoinType::Inner, 1usize, 2usize),
        (JoinType::Left, 2, 2),
        (JoinType::Right, 2, 2),
        (JoinType::Full, 3, 2),
    ] {
        let reference = run(
            &plan(join_node(
                seqscan("l", 2),
                2,
                seqscan("r", 2),
                2,
                jt.clone(),
                Some(full.clone()),
                JoinStrategy::NestedLoop,
            )),
            &cat,
            &mut session,
        );
        let wrongly_stripped = run(
            &plan(join_node(
                seqscan("l", 2),
                2,
                seqscan("r", 2),
                2,
                jt.clone(),
                None,
                hash_strategy(),
            )),
            &cat,
            &mut session,
        );
        assert_eq!(
            reference.len(),
            keep,
            "residual filters the id=4 pair ({jt:?})"
        );
        assert_eq!(
            wrongly_stripped.len(),
            drop,
            "without the residual the id=4 pair survives ({jt:?})"
        );
        assert_ne!(
            norm_sorted(&wrongly_stripped),
            norm_sorted(&reference),
            "dropping the `<>` residual changes the {jt:?} result → it must be retained",
        );
    }
}

#[test]
fn strip_multi_key_equijoin_to_none_matches_full_predicate() {
    // (d) `l.k1=r.k1 AND l.k2=r.k2`: BOTH equalities are hash keys → `on = None`. The
    // two-key hash join must reproduce the full two-conjunct NestedLoop.
    let (mut session, cat) = two_key_db();
    let full = EvalExpr::And(Box::new(eq(0, 2)), Box::new(eq(1, 3)));
    for jt in [
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
    ] {
        assert_strip_matches_reference(
            &mut session,
            &cat,
            jt,
            full.clone(),
            hash_strategy_2key(),
            None,
        );
    }
    // Pin the concrete count so a silently-empty result can't pass the set comparison.
    let inner = run(
        &plan(join_node(
            seqscan("l", 2),
            2,
            seqscan("r", 2),
            2,
            JoinType::Inner,
            None,
            hash_strategy_2key(),
        )),
        &cat,
        &mut session,
    );
    assert_eq!(inner.len(), 2, "two rows match on BOTH keys");
}

#[test]
fn is_null_safe_residual_is_kept_and_load_bearing() {
    // (c) `IS` (null-safe `=`) is never a hash key (the hash's NULL-excludes-match path
    // can't yield `NULL IS NULL = true`), so it stays in the residual `on`. Model that:
    // Hash keyed on `l.id=r.id`, residual = `l.name IS r.val`.
    let (mut session, cat) = is_residual_db();
    let full = EvalExpr::And(Box::new(eq(0, 2)), Box::new(is_eq(1, 3)));

    assert_strip_matches_reference(
        &mut session,
        &cat,
        JoinType::Inner,
        full.clone(),
        hash_strategy(),
        Some(is_eq(1, 3)),
    );
    assert_strip_matches_reference(
        &mut session,
        &cat,
        JoinType::Left,
        full.clone(),
        hash_strategy(),
        Some(is_eq(1, 3)),
    );

    // Load-bearing: the surviving pair is the NULL/NULL one (id=2), which ONLY `IS` keeps
    // (a plain `=` yields NULL there). Dropping the residual (on=None) would also emit id=3.
    let reference = run(
        &plan(join_node(
            seqscan("l", 2),
            2,
            seqscan("r", 2),
            2,
            JoinType::Inner,
            Some(full),
            JoinStrategy::NestedLoop,
        )),
        &cat,
        &mut session,
    );
    let wrongly_stripped = run(
        &plan(join_node(
            seqscan("l", 2),
            2,
            seqscan("r", 2),
            2,
            JoinType::Inner,
            None,
            hash_strategy(),
        )),
        &cat,
        &mut session,
    );
    assert_ne!(
        norm_sorted(&wrongly_stripped),
        norm_sorted(&reference),
        "wrongly stripping the IS changes the result → it must stay in the residual",
    );
    assert_eq!(
        reference.len(),
        1,
        "the IS residual keeps only the NULL/NULL id=2 pair"
    );
    assert_eq!(
        wrongly_stripped.len(),
        2,
        "without the residual, both id buckets emit"
    );
}

/**
 * `l(k1,k2)` and `r(k1,k2)` for the two-key equijoin: two rows match on BOTH keys,
 * while `l.(1,20)` and `r.(1,99)` share only `k1` and must NOT match.
 */
fn two_key_db() -> (StorageSession, CatalogSnapshot) {
    let (mut session, cat) = db_with_two_tables(
        "CREATE TABLE l(k1 Int64 NULL, k2 Int64 NULL)",
        "CREATE TABLE r(k1 Int64 NULL, k2 Int64 NULL)",
    );
    seed(
        &mut session,
        &cat,
        table_id(&cat, "l"),
        &[
            (1, vec![v_i(1), v_i(10)]),
            (2, vec![v_i(1), v_i(20)]),
            (3, vec![v_i(2), v_i(10)]),
        ],
    );
    seed(
        &mut session,
        &cat,
        table_id(&cat, "r"),
        &[
            (1, vec![v_i(1), v_i(10)]),
            (2, vec![v_i(1), v_i(99)]),
            (3, vec![v_i(2), v_i(10)]),
        ],
    );
    (session, cat)
}

/**
 * `l(id, name String NULL)` and `r(id, val String NULL)` where the `l.name <> r.val` residual DISCRIMINATES
 * among hash-matched pairs: id=2 matches with name "b" <> val "x" (kept), while id=4 matches
 * with name "z" == val "z" (dropped). Unlike `standard_lr` — where every matched pair passes
 * `<>` and the residual is a no-op — this makes a run that ignored the residual over-emit the
 * id=4 pair, so a strip that wrongly discarded the residual is detectable, including on the
 * OUTER null-extension path (the residual-rejected id=4 row must be null-extended, not paired).
 */
fn residual_filters_db() -> (StorageSession, CatalogSnapshot) {
    let (mut session, cat) = db_with_two_tables(
        "CREATE TABLE l(id Int64 NULL, name String NULL)",
        "CREATE TABLE r(id Int64 NULL, val String NULL)",
    );
    seed(
        &mut session,
        &cat,
        table_id(&cat, "l"),
        &[(1, vec![v_i(2), v_t("b")]), (2, vec![v_i(4), v_t("z")])],
    );
    seed(
        &mut session,
        &cat,
        table_id(&cat, "r"),
        &[(1, vec![v_i(2), v_t("x")]), (2, vec![v_i(4), v_t("z")])],
    );
    (session, cat)
}

/**
 * `l(id, name String NULL)` and `r(id, val String NULL)` for the IS-residual case: the id=2 rows both
 * carry NULL (so `name IS val` is TRUE and the pair is kept), while id=3 carries `'c'`
 * vs `'d'` (dropped). A plain `=` would instead yield NULL for the id=2 pair and drop it.
 */
fn is_residual_db() -> (StorageSession, CatalogSnapshot) {
    let (mut session, cat) = db_with_two_tables(
        "CREATE TABLE l(id Int64 NULL, name String NULL)",
        "CREATE TABLE r(id Int64 NULL, val String NULL)",
    );
    seed(
        &mut session,
        &cat,
        table_id(&cat, "l"),
        &[(1, vec![v_i(2), Value::Null]), (2, vec![v_i(3), v_t("c")])],
    );
    seed(
        &mut session,
        &cat,
        table_id(&cat, "r"),
        &[(1, vec![v_i(2), Value::Null]), (2, vec![v_i(3), v_t("d")])],
    );
    (session, cat)
}

// ----- helpers -------------------------------------------------------------

/** The `Int64` payload of `v`; panics on any other value. */
fn as_int(v: &Value) -> i64 {
    match v {
        Value::Int64(i) => *i,
        other => panic!("expected Int64, got {other:?}"),
    }
}
