mod support;
use coordinator_storage::StorageSession;
/*
 * Integration tests for the `Aggregate` (GROUP BY / aggregation) operator, driven
 * through the real [`Executor`]/[`RowCursor`] seam over a real [`StorageSession`] +
 * [`CatalogSnapshot`] seeded with real records.
 *
 * Instead of the real function library, these tests define TINY stub
 * [`AggregateFunction`]s inline — a `CountStar` (counts every step), a `SumAgg`
 * (folds `Int64` args; NULL if it never stepped), a `ConcatAgg` (order-sensitive, to
 * exercise aggregate `ORDER BY`), plus `min`/`max` and subtype-witness stubs. The stubs
 * are the reference model: they let the
 * tests pin the OPERATOR's job — grouping, first-appearance order, `DISTINCT`,
 * `FILTER`, aggregate `ORDER BY`, `HAVING`, and the implicit single group over an
 * empty input — independent of any real function library.
 */

use std::sync::Arc;

use coordinator_catalog::{Catalog, CatalogSnapshot};
use coordinator_exec::Runtime;
use coordinator_expr::{
    AggregateAccumulator, AggregateCall, AggregateFunction, AggregateKernel, BoundAggregate,
    EvalExpr, FnContext,
};
use coordinator_plan::{Aggregate, Plan, PlanNode, SeqScan};
use coordinator_types::DatabaseId;
use coordinator_types::{ArgType, Collation, CompareSource, ComparisonOp, DataType, Result, Value};

// ----- stub aggregate functions (the reference model) ----------------------

/**
 * `count(*)` / `count(<arg>)`: the accumulator counts every `step` it is handed,
 * regardless of the argument values. Combined with the operator's `DISTINCT` /
 * `FILTER` it becomes `count(DISTINCT x)` / `count(*) FILTER (WHERE …)`.
 */
#[derive(Debug)]
struct CountStar;

impl AggregateFunction for CountStar {
    fn bind(
        &self,
        _name: &str,
        _args: &[DataType],
        _collation: Collation,
    ) -> Result<BoundAggregate> {
        Ok(BoundAggregate {
            return_type: DataType::UInt64,
            kernel: Arc::new(CountStar),
        })
    }
}

impl AggregateKernel for CountStar {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(CountAcc { n: 0 })
    }
}

/** Running count for [`CountStar`]. */
struct CountAcc {
    n: u64,
}

impl AggregateAccumulator for CountAcc {
    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(&self.n.to_le_bytes());
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let mut buf = [0u8; 8];
        buf.copy_from_slice(&input[..8]);
        *input = &input[8..];
        self.n = self.n.saturating_add(u64::from_le_bytes(buf));
        Ok(())
    }

    fn step(&mut self, _args: &[Value], _ctx: &mut dyn FnContext) -> Result<()> {
        self.n += 1;
        Ok(())
    }
    fn finalize(&mut self, _ctx: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::UInt64(self.n))
    }

    fn heap_bytes(&self) -> usize {
        0
    }
}

/**
 * `sum(<arg>)` over an `Int64 NULL` argument: folds the non-NULL values; finalizes to
 * NULL if it never folded one (a `Nullable` sum over only NULLs, or no rows, is NULL),
 * else their `Int64` sum.
 */
#[derive(Debug)]
struct SumAgg;

impl AggregateFunction for SumAgg {
    fn bind(
        &self,
        _name: &str,
        _args: &[DataType],
        _collation: Collation,
    ) -> Result<BoundAggregate> {
        Ok(BoundAggregate {
            return_type: DataType::Int64.make_nullable(),
            kernel: Arc::new(SumAgg),
        })
    }
}

impl AggregateKernel for SumAgg {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(SumAcc { sum: None })
    }
}

/** Running sum for [`SumAgg`]; `None` until the first non-NULL value. */
struct SumAcc {
    sum: Option<i64>,
}

impl AggregateAccumulator for SumAcc {
    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        match self.sum {
            None => out.push(0),
            Some(v) => {
                out.push(1);
                out.extend_from_slice(&v.to_le_bytes());
            }
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let tag = input[0];
        *input = &input[1..];
        if tag == 1 {
            let mut buf = [0u8; 8];
            buf.copy_from_slice(&input[..8]);
            *input = &input[8..];
            let v = i64::from_le_bytes(buf);
            self.sum = Some(self.sum.unwrap_or(0) + v);
        }
        Ok(())
    }

    fn step(&mut self, args: &[Value], _ctx: &mut dyn FnContext) -> Result<()> {
        for v in args {
            match v {
                Value::Null => {}
                Value::Int64(i) => self.sum = Some(self.sum.unwrap_or(0) + i),
                other => panic!("sum stub folds Int64 values, got {other:?}"),
            }
        }
        Ok(())
    }
    fn finalize(&mut self, _ctx: &mut dyn FnContext) -> Result<Value> {
        Ok(self.sum.map_or(Value::Null, Value::Int64))
    }

    fn heap_bytes(&self) -> usize {
        0
    }
}

// ----- fixtures / helpers (copied from tests/exec.rs) ----------------------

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

/** Drain a plan to completion and collect the result rows. */
fn run(plan: &Plan, cat: &CatalogSnapshot, session: &mut StorageSession) -> Vec<Vec<Value>> {
    support::execute(session, cat, plan, &mut Runtime::new()).unwrap()
}

/** An expression reading register `i` of the current row. */
fn col(i: usize) -> EvalExpr {
    EvalExpr::Column(i)
}

/** A literal expression. */
fn lit(v: Value) -> EvalExpr {
    EvalExpr::Literal(v)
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

/**
 * The integer `v` holds: an `Int64` column value or sum, or the `UInt64` of a count.
 * Panics on any other value.
 */
fn int(v: &Value) -> i64 {
    match v {
        Value::Int64(i) => *i,
        Value::UInt64(u) => i64::try_from(*u).expect("a small count"),
        other => panic!("expected an integer, got {other:?}"),
    }
}

// ----- aggregate-call / plan builders --------------------------------------

/** The type of the tables' `Int64 NULL` columns. */
fn int_column() -> DataType {
    DataType::Int64.make_nullable()
}

/**
 * `left > value` (three-valued) for an `left` of an integer type `left_ty`, used for
 * `HAVING` (over a `UInt64` count) and `FILTER` (over an `Int64 NULL` column).
 */
fn gt(left: EvalExpr, left_ty: &DataType, value: i64) -> EvalExpr {
    let right_ty = DataType::Int64;
    let call = CompareSource::dispatch(
        ComparisonOp::Greater,
        Collation::Binary,
        ArgType::column(left_ty),
        ArgType::constant(&right_ty),
    )
    .expect("comparable types");
    EvalExpr::Compare {
        op: ComparisonOp::Greater,
        null_safe: false,
        call: Arc::new(call),
        left: Box::new(left),
        right: Box::new(lit(Value::Int64(value))),
    }
}

/**
 * The call of `func` over `args` of types `arg_types`, bound as the planner binds it
 * (under BINARY): no `DISTINCT`, `FILTER`, or `ORDER BY`, which a caller sets with a
 * struct update.
 */
fn call(
    func: Arc<dyn AggregateFunction>,
    args: Vec<EvalExpr>,
    arg_types: Vec<DataType>,
) -> AggregateCall {
    let bound = func
        .bind("stub", &arg_types, Collation::Binary)
        .expect("the stub binds");
    AggregateCall {
        func,
        bound,
        params: vec![],
        distinct: false,
        args,
        arg_types,
        filter: None,
        order_by: Vec::new(),
        arg_collations: Vec::new(),
    }
}

/** A `count(*)` call (no args), optionally `DISTINCT` and with a `FILTER` predicate. */
fn count_star(distinct: bool, filter: Option<EvalExpr>) -> AggregateCall {
    AggregateCall {
        distinct,
        filter,
        ..call(Arc::new(CountStar), Vec::new(), Vec::new())
    }
}

/** A `count(<arg>)` call over an argument of type `ty`, optionally `DISTINCT`. */
fn count_of(arg: EvalExpr, ty: DataType, distinct: bool) -> AggregateCall {
    AggregateCall {
        distinct,
        ..call(Arc::new(CountStar), vec![arg], vec![ty])
    }
}

/** A plain `sum(<arg>)` call over an `Int64 NULL` argument. */
fn sum_of(arg: EvalExpr) -> AggregateCall {
    call(Arc::new(SumAgg), vec![arg], vec![int_column()])
}

/**
 * Build an [`Aggregate`] plan node from its parts. Every group key is an `Int64 NULL`
 * column, as in every table these tests group.
 */
fn agg(
    input: PlanNode,
    group_by: Vec<EvalExpr>,
    group_collations: Vec<Collation>,
    aggregates: Vec<AggregateCall>,
    having: Option<EvalExpr>,
) -> PlanNode {
    PlanNode::Aggregate(Aggregate {
        phase: coordinator_plan::AggregatePhase::Single,
        key_limit: None,
        input: Box::new(input),
        group_types: vec![int_column(); group_by.len()],
        group_by,
        group_collations,
        grouping_sets: Vec::new(),
        totals_set_id: None,
        aggregates,
        having,
    })
}

// ----- (1) GROUP BY: per-group count(*) and sum(a) -------------------------

#[test]
fn group_by_counts_and_sums_in_first_appearance_order() {
    // SELECT b, count(*), sum(a) FROM t GROUP BY b
    let (mut session, cat) = db_with_table("CREATE TABLE t(a Int64 NULL, b Int64 NULL)");
    let root = table_id(&cat, "t");
    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(10), Value::Int64(1)]),
            (2, vec![Value::Int64(20), Value::Int64(1)]),
            (3, vec![Value::Int64(30), Value::Int64(2)]),
            (4, vec![Value::Int64(40), Value::Int64(2)]),
            (5, vec![Value::Int64(50), Value::Int64(3)]),
        ],
    );

    let tree = agg(
        seqscan("t", 2),
        vec![col(1)],
        vec![Collation::Binary],
        vec![count_star(false, None), sum_of(col(0))],
        None,
    );
    let rows = run(&plan(tree, &["b", "n", "s"]), &cat, &mut session);

    // One row per group, in the order the groups first appeared (b = 1, 2, 3).
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].len(), 3, "width = G(1) + A(2)");
    assert_eq!(
        (int(&rows[0][0]), int(&rows[0][1]), int(&rows[0][2])),
        (1, 2, 30)
    );
    assert_eq!(
        (int(&rows[1][0]), int(&rows[1][1]), int(&rows[1][2])),
        (2, 2, 70)
    );
    assert_eq!(
        (int(&rows[2][0]), int(&rows[2][1]), int(&rows[2][2])),
        (3, 1, 50)
    );
}

// ----- (2) implicit single group over an EMPTY input -----------------------

#[test]
fn no_group_by_over_empty_input_emits_one_row() {
    // SELECT count(*), sum(a) FROM t  -- t is empty
    // The implicit single group still emits exactly one row: count = 0, sum = NULL.
    let (mut session, cat) = db_with_table("CREATE TABLE t(a Int64 NULL)");

    let tree = agg(
        seqscan("t", 1),
        Vec::new(),
        Vec::new(),
        vec![count_star(false, None), sum_of(col(0))],
        None,
    );
    let rows = run(&plan(tree, &["n", "s"]), &cat, &mut session);

    assert_eq!(
        rows.len(),
        1,
        "empty input + empty GROUP BY still yields one row"
    );
    assert_eq!(rows[0].len(), 2, "width = G(0) + A(2)");
    assert_eq!(int(&rows[0][0]), 0, "count over zero rows is 0");
    assert!(rows[0][1].is_null(), "sum over zero rows is NULL");
}

#[test]
fn group_by_over_empty_input_emits_no_rows() {
    // With a non-empty GROUP BY, an empty input yields ZERO rows (no group appears).
    let (mut session, cat) = db_with_table("CREATE TABLE t(a Int64 NULL, b Int64 NULL)");
    let tree = agg(
        seqscan("t", 2),
        vec![col(1)],
        vec![Collation::Binary],
        vec![count_star(false, None)],
        None,
    );
    let rows = run(&plan(tree, &["b", "n"]), &cat, &mut session);
    assert!(
        rows.is_empty(),
        "non-empty GROUP BY over empty input emits nothing"
    );
}

// ----- (3) HAVING drops a group --------------------------------------------

#[test]
fn having_drops_a_group() {
    // SELECT b, count(*) FROM t GROUP BY b HAVING count(*) > 1
    // Groups b=1 (n=2) and b=2 (n=2) survive; b=3 (n=1) is dropped.
    let (mut session, cat) = db_with_table("CREATE TABLE t(a Int64 NULL, b Int64 NULL)");
    let root = table_id(&cat, "t");
    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(10), Value::Int64(1)]),
            (2, vec![Value::Int64(20), Value::Int64(1)]),
            (3, vec![Value::Int64(30), Value::Int64(2)]),
            (4, vec![Value::Int64(40), Value::Int64(2)]),
            (5, vec![Value::Int64(50), Value::Int64(3)]),
        ],
    );

    // HAVING binds against the emitted [b, n] row: n is col(1).
    let tree = agg(
        seqscan("t", 2),
        vec![col(1)],
        vec![Collation::Binary],
        vec![count_star(false, None)],
        Some(gt(col(1), &DataType::UInt64, 1)),
    );
    let rows = run(&plan(tree, &["b", "n"]), &cat, &mut session);

    assert_eq!(rows.len(), 2, "the count=1 group is filtered out by HAVING");
    assert_eq!((int(&rows[0][0]), int(&rows[0][1])), (1, 2));
    assert_eq!((int(&rows[1][0]), int(&rows[1][1])), (2, 2));
}

// ----- (4) count(DISTINCT a) -----------------------------------------------

#[test]
fn count_distinct_dedups_arguments() {
    // SELECT count(*), count(DISTINCT a) FROM t
    // a = [1,1,2,2,3]: 5 rows total, 3 distinct values.
    let (mut session, cat) = db_with_table("CREATE TABLE t(a Int64 NULL)");
    let root = table_id(&cat, "t");
    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(1)]),
            (2, vec![Value::Int64(1)]),
            (3, vec![Value::Int64(2)]),
            (4, vec![Value::Int64(2)]),
            (5, vec![Value::Int64(3)]),
        ],
    );

    let tree = agg(
        seqscan("t", 1),
        Vec::new(),
        Vec::new(),
        vec![
            count_star(false, None),
            count_of(col(0), int_column(), true),
        ],
        None,
    );
    let rows = run(&plan(tree, &["n", "nd"]), &cat, &mut session);

    assert_eq!(rows.len(), 1);
    assert_eq!(int(&rows[0][0]), 5, "count(*) sees every row");
    assert_eq!(
        int(&rows[0][1]),
        3,
        "count(DISTINCT a) dedups to three values"
    );
}

#[test]
fn count_distinct_keys_floats_as_reference_groups() {
    // count(DISTINCT a) over {0.0, -0.0, nan, -nan, 1.0}: every NaN is one value while
    // 0.0 and -0.0 stay apart (as the engine groups), so the distinct count is 4.
    let (mut session, cat) = db_with_table("CREATE TABLE t(a Float64 NULL)");
    let root = table_id(&cat, "t");
    let rows: Vec<(i64, Vec<Value>)> = [0.0, -0.0, f64::NAN, -f64::NAN, 1.0]
        .into_iter()
        .zip(1..)
        .map(|(x, ordinal)| (ordinal, vec![Value::Float64(x)]))
        .collect();
    seed(&mut session, &cat, root, &rows);

    let ty = DataType::Float64.make_nullable();
    let tree = agg(
        seqscan("t", 1),
        Vec::new(),
        Vec::new(),
        vec![count_of(col(0), ty, true)],
        None,
    );
    let rows = run(&plan(tree, &["nd"]), &cat, &mut session);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        int(&rows[0][0]),
        4,
        "nan and -nan are one value; 0.0 and -0.0 are two"
    );
}

// ----- (5) count(*) FILTER (WHERE a > 0) -----------------------------------

#[test]
fn count_star_with_filter() {
    // SELECT count(*), count(*) FILTER (WHERE a > 0) FROM t
    // a = [-1, 0, 5, 10, -3]: 5 rows, 2 of them with a > 0.
    let (mut session, cat) = db_with_table("CREATE TABLE t(a Int64 NULL)");
    let root = table_id(&cat, "t");
    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(-1)]),
            (2, vec![Value::Int64(0)]),
            (3, vec![Value::Int64(5)]),
            (4, vec![Value::Int64(10)]),
            (5, vec![Value::Int64(-3)]),
        ],
    );

    let tree = agg(
        seqscan("t", 1),
        Vec::new(),
        Vec::new(),
        vec![
            count_star(false, None),
            count_star(false, Some(gt(col(0), &int_column(), 0))),
        ],
        None,
    );
    let rows = run(&plan(tree, &["n", "nf"]), &cat, &mut session);

    assert_eq!(rows.len(), 1);
    assert_eq!(int(&rows[0][0]), 5, "unfiltered count sees every row");
    assert_eq!(int(&rows[0][1]), 2, "FILTER keeps only a > 0 (5 and 10)");
}

// ----- (7) group ordering / key composition --------------------------------

#[test]
fn group_by_preserves_first_appearance_order_out_of_key_order() {
    // order — so a sorted or hash-iteration implementation would reorder them. The
    // output must be [2, 1, 3], pinning FIRST-APPEARANCE order specifically.
    let (mut session, cat) = db_with_table("CREATE TABLE t(a Int64 NULL, b Int64 NULL)");
    let root = table_id(&cat, "t");
    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(10), Value::Int64(2)]),
            (2, vec![Value::Int64(20), Value::Int64(1)]),
            (3, vec![Value::Int64(30), Value::Int64(3)]),
            (4, vec![Value::Int64(40), Value::Int64(1)]),
        ],
    );

    let tree = agg(
        seqscan("t", 2),
        vec![col(1)],
        vec![Collation::Binary],
        vec![count_star(false, None)],
        None,
    );
    let rows = run(&plan(tree, &["b", "n"]), &cat, &mut session);

    assert_eq!(rows.len(), 3);
    let order: Vec<i64> = rows.iter().map(|r| int(&r[0])).collect();
    assert_eq!(
        order,
        vec![2, 1, 3],
        "groups emit in first-appearance (ordinal) order, not sorted"
    );
    assert_eq!(int(&rows[1][1]), 2, "b=1 (2nd group) counts its two rows");
}

#[test]
fn group_by_collapses_null_keys_into_one_group() {
    // NULL group keys group together (one NULL group), distinct from the non-NULL key.
    let (mut session, cat) = db_with_table("CREATE TABLE t(a Int64 NULL, b Int64 NULL)");
    let root = table_id(&cat, "t");
    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(10), Value::Null]),
            (2, vec![Value::Int64(20), Value::Int64(1)]),
            (3, vec![Value::Int64(30), Value::Null]),
            (4, vec![Value::Int64(40), Value::Int64(1)]),
        ],
    );

    let tree = agg(
        seqscan("t", 2),
        vec![col(1)],
        vec![Collation::Binary],
        vec![count_star(false, None), sum_of(col(0))],
        None,
    );
    let rows = run(&plan(tree, &["b", "n", "s"]), &cat, &mut session);

    assert_eq!(rows.len(), 2, "the two NULL rows collapse into one group");
    assert!(
        rows[0][0].is_null(),
        "NULL group appears first (first-seen)"
    );
    assert_eq!(
        (int(&rows[0][1]), int(&rows[0][2])),
        (2, 40),
        "NULL group: 2 rows, sum 10+30"
    );
    assert_eq!(
        (int(&rows[1][0]), int(&rows[1][1]), int(&rows[1][2])),
        (1, 2, 60)
    );
}

#[test]
fn multi_column_group_by_composes_the_key() {
    // GROUP BY b, c: rows sharing BOTH b and c collapse; differing on either split.
    // A key that used only the first column would wrongly merge (1,1) with (1,2).
    let (mut session, cat) =
        db_with_table("CREATE TABLE t(a Int64 NULL, b Int64 NULL, c Int64 NULL)");
    let root = table_id(&cat, "t");
    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(10), Value::Int64(1), Value::Int64(1)]),
            (2, vec![Value::Int64(20), Value::Int64(1), Value::Int64(2)]),
            (3, vec![Value::Int64(30), Value::Int64(1), Value::Int64(1)]),
            (4, vec![Value::Int64(40), Value::Int64(2), Value::Int64(1)]),
        ],
    );

    let tree = agg(
        seqscan("t", 3),
        vec![col(1), col(2)],
        vec![Collation::Binary, Collation::Binary],
        vec![count_star(false, None), sum_of(col(0))],
        None,
    );
    let rows = run(&plan(tree, &["b", "c", "n", "s"]), &cat, &mut session);

    // Groups in first-appearance order: (1,1), (1,2), (2,1).
    assert_eq!(rows.len(), 3, "three distinct (b,c) pairs");
    assert_eq!(rows[0].len(), 4, "width = G(2) + A(2)");
    assert_eq!(
        (
            int(&rows[0][0]),
            int(&rows[0][1]),
            int(&rows[0][2]),
            int(&rows[0][3])
        ),
        (1, 1, 2, 40)
    );
    assert_eq!(
        (
            int(&rows[1][0]),
            int(&rows[1][1]),
            int(&rows[1][2]),
            int(&rows[1][3])
        ),
        (1, 2, 1, 20)
    );
    assert_eq!(
        (
            int(&rows[2][0]),
            int(&rows[2][1]),
            int(&rows[2][2]),
            int(&rows[2][3])
        ),
        (2, 1, 1, 40)
    );
}

#[test]
fn having_drops_a_non_last_group() {
    // HAVING count(*) > 1 drops the FIRST group (b=1 has one row) while keeping later
    // ones — exercises the `continue` skip on a non-terminal group, not just the tail.
    let (mut session, cat) = db_with_table("CREATE TABLE t(a Int64 NULL, b Int64 NULL)");
    let root = table_id(&cat, "t");
    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(10), Value::Int64(1)]),
            (2, vec![Value::Int64(20), Value::Int64(2)]),
            (3, vec![Value::Int64(30), Value::Int64(2)]),
            (4, vec![Value::Int64(40), Value::Int64(3)]),
            (5, vec![Value::Int64(50), Value::Int64(3)]),
        ],
    );

    let tree = agg(
        seqscan("t", 2),
        vec![col(1)],
        vec![Collation::Binary],
        vec![count_star(false, None)],
        Some(gt(col(1), &DataType::UInt64, 1)),
    );
    let rows = run(&plan(tree, &["b", "n"]), &cat, &mut session);

    assert_eq!(rows.len(), 2, "the first group (b=1, count 1) is dropped");
    assert_eq!((int(&rows[0][0]), int(&rows[0][1])), (2, 2));
    assert_eq!((int(&rows[1][0]), int(&rows[1][1])), (3, 2));
}

// ----- (8) multi-set grouping (GROUPING SETS / WITH TOTALS) & ORDER BY -----

/** Order-sensitive integer list joiner (`"1,2,3"`) for testing per-group `ORDER BY`. */
#[derive(Debug)]
struct JoinIntAgg;

impl AggregateFunction for JoinIntAgg {
    fn bind(
        &self,
        _name: &str,
        _args: &[DataType],
        _collation: Collation,
    ) -> Result<BoundAggregate> {
        Ok(BoundAggregate {
            return_type: DataType::String,
            kernel: Arc::new(JoinIntAgg),
        })
    }

    fn merges_in_any_order_with_params(
        &self,
        _params: &[coordinator_types::AggregateParam],
        _args: &[DataType],
        _collation: Collation,
    ) -> bool {
        false
    }
}

impl AggregateKernel for JoinIntAgg {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(JoinIntAcc { items: Vec::new() })
    }
}

struct JoinIntAcc {
    items: Vec<String>,
}

impl AggregateAccumulator for JoinIntAcc {
    fn write_state(&self, _: &mut Vec<u8>) -> Result<()> {
        Ok(())
    }

    fn merge_state(&mut self, _: &mut &[u8]) -> Result<()> {
        Ok(())
    }

    fn step(&mut self, args: &[Value], _ctx: &mut dyn FnContext) -> Result<()> {
        if let Value::Int64(v) = args[0] {
            self.items.push(v.to_string());
        }
        Ok(())
    }

    fn finalize(&mut self, _ctx: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::string(self.items.join(",")))
    }

    fn heap_bytes(&self) -> usize {
        self.items.iter().map(String::len).sum()
    }
}

#[test]
fn grouping_sets_and_totals_emit_grouping_id_and_bypass_having() {
    let (mut session, cat) = db_with_table("CREATE TABLE t(a Int64 NULL, b Int64 NULL)");
    let root = table_id(&cat, "t");
    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(10), Value::Int64(1)]),
            (2, vec![Value::Int64(20), Value::Int64(1)]),
            (3, vec![Value::Int64(5), Value::Int64(2)]),
        ],
    );

    // Output layout for multi-set Aggregate: [b, __grouping_id, count(*), sum(a)].
    // HAVING filters on count(*) (register 2) > 1, dropping b=2 while keeping totals row last.
    let tree = PlanNode::Aggregate(Aggregate {
        phase: coordinator_plan::AggregatePhase::Single,
        key_limit: None,
        input: Box::new(seqscan("t", 2)),
        group_by: vec![col(1)],
        group_types: vec![int_column()],
        group_collations: vec![Collation::Binary],
        grouping_sets: vec![
            coordinator_plan::GroupingSet { keys: vec![0] },
            coordinator_plan::GroupingSet { keys: Vec::new() },
        ],
        totals_set_id: Some(1),
        aggregates: vec![count_star(false, None), sum_of(col(0))],
        having: Some(gt(col(2), &DataType::UInt64, 1)),
    });
    let rows = run(
        &plan(tree, &["b", "__grouping_id", "n", "s"]),
        &cat,
        &mut session,
    );

    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows[0],
        vec![
            Value::Int64(1),
            Value::UInt64(0),
            Value::UInt64(2),
            Value::Int64(30),
        ]
    );
    assert_eq!(
        rows[1],
        vec![
            Value::Null,
            Value::UInt64(1),
            Value::UInt64(3),
            Value::Int64(35),
        ]
    );
}

#[test]
fn ordered_aggregate_sorts_within_each_group() {
    let (mut session, cat) =
        db_with_table("CREATE TABLE t(grp Int64 NULL, val Int64 NULL, ord Int64 NULL)");
    let root = table_id(&cat, "t");
    seed(
        &mut session,
        &cat,
        root,
        &[
            (1, vec![Value::Int64(1), Value::Int64(30), Value::Int64(3)]),
            (2, vec![Value::Int64(1), Value::Int64(10), Value::Int64(1)]),
            (3, vec![Value::Int64(1), Value::Int64(20), Value::Int64(2)]),
            (4, vec![Value::Int64(2), Value::Int64(90), Value::Int64(2)]),
            (5, vec![Value::Int64(2), Value::Int64(80), Value::Int64(1)]),
        ],
    );

    let ordered_call = AggregateCall {
        order_by: vec![coordinator_expr::SortKey {
            expr: col(2),
            ty: int_column(),
            desc: true,
            nulls_first: Some(false),
            collation: Collation::Binary,
        }],
        ..call(Arc::new(JoinIntAgg), vec![col(1)], vec![int_column()])
    };
    let tree = agg(
        seqscan("t", 3),
        vec![col(0)],
        vec![Collation::Binary],
        vec![ordered_call],
        None,
    );
    let rows = run(&plan(tree, &["grp", "joined"]), &cat, &mut session);
    assert_eq!(
        rows,
        vec![
            vec![Value::Int64(1), Value::string("30,20,10")],
            vec![Value::Int64(2), Value::string("90,80")],
        ]
    );
}

#[test]
fn two_phase_partial_and_final_aggregate_via_exchange_scan_matches_single_phase() {
    use coordinator_columns::{Block, BlockSchema};
    use coordinator_plan::AggregatePhase;
    use coordinator_storage::{ExchangeSource, ScanCursor};
    use std::collections::VecDeque;
    use std::sync::Mutex;

    struct VecExchangeSource {
        blocks: Mutex<VecDeque<Block>>,
    }
    struct VecScanCursor {
        blocks: VecDeque<Block>,
    }
    impl ScanCursor for VecScanCursor {
        fn next_row(&mut self) -> coordinator_types::Result<Option<coordinator_types::Row>> {
            Ok(None)
        }
        fn next_block(
            &mut self,
            _schema: &Arc<BlockSchema>,
        ) -> coordinator_types::Result<Option<Block>> {
            Ok(self.blocks.pop_front())
        }
    }
    impl ExchangeSource for VecExchangeSource {
        fn open_exchange(
            &self,
            _input_idx: u16,
            _memory: coordinator_memory::MemoryTracker,
        ) -> coordinator_types::Result<Box<dyn ScanCursor>> {
            let blocks = self.blocks.lock().unwrap().clone();
            Ok(Box::new(VecScanCursor { blocks }))
        }
    }

    let mut partial_blocks = VecDeque::new();
    let partial_schema = Arc::new(BlockSchema::new(vec![
        int_column(),
        DataType::String,
        DataType::String,
    ]));
    for shard_rows in [
        vec![
            vec![Value::Int64(10), Value::Int64(1)],
            vec![Value::Int64(20), Value::Int64(2)],
        ],
        vec![
            vec![Value::Int64(30), Value::Int64(1)],
            vec![Value::Int64(5), Value::Int64(3)],
        ],
        vec![],
    ] {
        let (mut session, cat) = db_with_table("CREATE TABLE t(a Int64 NULL, b Int64 NULL)");
        if !shard_rows.is_empty() {
            support::seed(&mut session, &cat, "t", shard_rows);
        }
        let partial_tree = PlanNode::Aggregate(Aggregate {
            phase: AggregatePhase::Partial,
            key_limit: None,
            input: Box::new(seqscan("t", 2)),
            group_by: vec![col(1)],
            group_types: vec![int_column()],
            group_collations: vec![Collation::Binary],
            grouping_sets: Vec::new(),
            totals_set_id: None,
            aggregates: vec![count_star(false, None), sum_of(col(0))],
            having: None,
        });
        let rows = run(
            &plan(partial_tree, &["b", "c_state", "s_state"]),
            &cat,
            &mut session,
        );
        if !rows.is_empty() {
            partial_blocks.push_back(Block::from_rows(Arc::clone(&partial_schema), rows).unwrap());
        }
    }

    let (mut final_session, final_cat) =
        db_with_table("CREATE TABLE t(a Int64 NULL, b Int64 NULL)");
    final_session.set_exchange_source(Some(Arc::new(VecExchangeSource {
        blocks: Mutex::new(partial_blocks),
    })));
    let final_tree = PlanNode::Aggregate(Aggregate {
        phase: AggregatePhase::Final,
        key_limit: None,
        input: Box::new(PlanNode::ExchangeScan {
            input_idx: 0,
            types: vec![int_column(), DataType::String, DataType::String],
        }),
        group_by: vec![col(0)],
        group_types: vec![int_column()],
        group_collations: vec![Collation::Binary],
        grouping_sets: Vec::new(),
        totals_set_id: None,
        aggregates: vec![count_star(false, None), sum_of(col(2))],
        having: Some(gt(col(1), &DataType::UInt64, 1)),
    });
    let final_rows = run(
        &plan(final_tree, &["b", "n", "s"]),
        &final_cat,
        &mut final_session,
    );
    assert_eq!(
        final_rows,
        vec![vec![Value::Int64(1), Value::UInt64(2), Value::Int64(40)]]
    );
}
