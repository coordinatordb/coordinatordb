mod support;

use std::sync::Arc;

use coordinator_exec::Runtime;
use coordinator_expr::{
    AggregateAccumulator, AggregateCall, AggregateFunction, AggregateKernel, BoundAggregate,
    EvalExpr, FnContext, SortKey,
};
use coordinator_plan::{
    FrameBound, FrameUnits, Plan, PlanNode, Window, WindowFrame, WindowFunc, WindowFuncKind,
};
use coordinator_types::{ArgType, Collation, CompareSource, ComparisonOp, DataType, Result, Value};

// ----- stub aggregate functions (the reference model) -----------------------

/** `count(*)`: counts every `step` regardless of arguments. */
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
    fn write_state(&self, _: &mut Vec<u8>) -> Result<()> {
        Ok(())
    }

    fn merge_state(&mut self, _: &mut &[u8]) -> Result<()> {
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
 * `sum(<arg>)` over an `Int64 NULL` argument: folds the non-NULL values; NULL if it never
 * folded one. `finalize` does NOT consume the accumulator, so the operator can read a
 * running snapshot per peer group.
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
    fn write_state(&self, _: &mut Vec<u8>) -> Result<()> {
        Ok(())
    }

    fn merge_state(&mut self, _: &mut &[u8]) -> Result<()> {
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

#[derive(Debug)]
struct GroupConcatAgg;

impl AggregateFunction for GroupConcatAgg {
    fn bind(
        &self,
        _name: &str,
        _args: &[DataType],
        _collation: Collation,
    ) -> Result<BoundAggregate> {
        Ok(BoundAggregate {
            return_type: DataType::String.make_nullable(),
            kernel: Arc::new(GroupConcatAgg),
        })
    }
}

impl AggregateKernel for GroupConcatAgg {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(GcAcc {
            parts: Vec::new(),
            sep: ".".to_string(),
        })
    }
}

/** Collected parts and separator for [`GroupConcatAgg`]. */
struct GcAcc {
    parts: Vec<String>,
    sep: String,
}

impl AggregateAccumulator for GcAcc {
    fn write_state(&self, _: &mut Vec<u8>) -> Result<()> {
        Ok(())
    }

    fn merge_state(&mut self, _: &mut &[u8]) -> Result<()> {
        Ok(())
    }

    fn step(&mut self, args: &[Value], _ctx: &mut dyn FnContext) -> Result<()> {
        if let Some(v) = args.first()
            && !v.is_null()
        {
            self.parts.push(value_text(v));
        }
        if let Some(Value::String(s)) = args.get(1) {
            self.sep = String::from_utf8_lossy(s).into_owned();
        }
        Ok(())
    }
    fn finalize(&mut self, _ctx: &mut dyn FnContext) -> Result<Value> {
        if self.parts.is_empty() {
            Ok(Value::Null)
        } else {
            Ok(Value::string(self.parts.join(&self.sep)))
        }
    }

    fn heap_bytes(&self) -> usize {
        self.parts.iter().map(String::capacity).sum::<usize>() + self.sep.capacity()
    }
}

/** The text rendering of `v` that [`GcAcc`] concatenates (NULL renders empty). */
fn value_text(v: &Value) -> String {
    match v {
        Value::String(s) => String::from_utf8_lossy(s).into_owned(),
        Value::Int64(i) => i.to_string(),
        Value::Null => String::new(),
        other => panic!("group_concat stub renders Int64 and String values, got {other:?}"),
    }
}

// ----- value / plan helpers -------------------------------------------------

/** An `Int64` value. */
fn vint(n: i64) -> Value {
    Value::Int64(n)
}
/** A `String` value. */
fn vtext(s: &str) -> Value {
    Value::string(s)
}

/** An expression reading register `i` of the current row. */
fn col(i: usize) -> EvalExpr {
    EvalExpr::Column(i)
}
/** A literal expression. */
fn lit(v: Value) -> EvalExpr {
    EvalExpr::Literal(v)
}

/** A `VALUES` leaf from literal rows (each inner slice is one row of values). */
fn values_node(rows: &[Vec<Value>]) -> PlanNode {
    PlanNode::Values {
        rows: rows
            .iter()
            .map(|r| r.iter().cloned().map(lit).collect())
            .collect(),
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

/** A plain `count(*)` call. */
fn count_star() -> AggregateCall {
    call(Arc::new(CountStar), Vec::new(), Vec::new())
}
/** A plain `sum(<arg>)` call over an `Int64 NULL` argument. */
fn sum_of(arg: EvalExpr) -> AggregateCall {
    call(
        Arc::new(SumAgg),
        vec![arg],
        vec![DataType::Int64.make_nullable()],
    )
}
/** A `sum(<arg>) FILTER (WHERE <filter>)` call. */
fn sum_filtered(arg: EvalExpr, filter: EvalExpr) -> AggregateCall {
    AggregateCall {
        filter: Some(filter),
        ..sum_of(arg)
    }
}
/** `group_concat(value, '.')` over the given `String` value expression. */
fn group_concat(value: EvalExpr) -> AggregateCall {
    call(
        Arc::new(GroupConcatAgg),
        vec![value, lit(vtext("."))],
        vec![DataType::String, DataType::String],
    )
}

/** An ascending BINARY sort key on the `Int64` column `col_idx`. */
fn asc(col_idx: usize) -> SortKey {
    SortKey {
        expr: col(col_idx),
        ty: DataType::Int64,
        desc: false,
        nulls_first: None,
        collation: Collation::Binary,
    }
}
/** An ascending BINARY sort key on the `String` column `col_idx`. */
fn asc_text(col_idx: usize) -> SortKey {
    SortKey {
        expr: col(col_idx),
        ty: DataType::String,
        desc: false,
        nulls_first: None,
        collation: Collation::Binary,
    }
}
/** A descending BINARY sort key on the `Int64` column `col_idx`. */
fn desc(col_idx: usize) -> SortKey {
    SortKey {
        expr: col(col_idx),
        ty: DataType::Int64,
        desc: true,
        nulls_first: None,
        collation: Collation::Binary,
    }
}

// Frame constructors mirroring the plan vocab.
/** The default frame (`RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`). */
fn default_frame() -> WindowFrame {
    WindowFrame::default_frame()
}
/** An explicit frame from its units, bounds, and `EXCLUDE` mode. */
fn frame(units: FrameUnits, start: FrameBound, end: FrameBound) -> WindowFrame {
    WindowFrame {
        units,
        start,
        end,
        exclude: coordinator_plan::FrameExclude::NoOthers,
    }
}
/** The `UNBOUNDED PRECEDING` frame bound. */
fn unbounded_preceding() -> FrameBound {
    FrameBound::UnboundedPreceding
}
/** The `UNBOUNDED FOLLOWING` frame bound. */
fn unbounded_following() -> FrameBound {
    FrameBound::UnboundedFollowing
}
/** The `CURRENT ROW` frame bound. */
fn current_row() -> FrameBound {
    FrameBound::CurrentRow
}
/** The `<n> PRECEDING` frame bound. */
fn preceding(n: i64) -> FrameBound {
    FrameBound::Preceding(lit(vint(n)))
}
/** The `<n> FOLLOWING` frame bound. */
fn following(n: i64) -> FrameBound {
    FrameBound::Following(lit(vint(n)))
}

/** The aggregate window-function kind for `call`. */
fn agg(call: AggregateCall) -> WindowFuncKind {
    WindowFuncKind::Aggregate(call)
}

/**
 * A window function over BINARY partitions with the given ordering and frame. Every
 * partition key is an `Int64` column, as in every input these tests partition.
 */
fn wfunc(
    kind: WindowFuncKind,
    partition_by: Vec<EvalExpr>,
    order_by: Vec<SortKey>,
    frame: WindowFrame,
) -> WindowFunc {
    // These builders exercise BINARY partitioning; the collation-aware path is pinned by
    // the plan-level test and the facade conformance suite.
    let partition_collations = vec![Collation::Binary; partition_by.len()];
    let partition_types = vec![DataType::Int64; partition_by.len()];
    WindowFunc {
        kind,
        return_type: DataType::Int64,
        partition_by,
        partition_types,
        partition_collations,
        order_by,
        frame,
    }
}

/** A [`Plan`] with a `Window` node computing `functions` over `input`. */
fn window_plan(input: PlanNode, functions: Vec<WindowFunc>) -> Plan {
    Plan {
        root: PlanNode::Window(Window {
            input: Box::new(input),
            functions,
        }),
        result_columns: Vec::new(),
        result_types: Vec::new(),
        ctes: Vec::new(),
        subqueries: Vec::new(),
        mutates: false,
        generated: Vec::new(),
        triggers: Vec::new(),
    }
}

/** `col > value` (three-valued) over an `Int64 NULL` column, used for `FILTER` predicates. */
fn gt(left: EvalExpr, value: i64) -> EvalExpr {
    let (left_ty, right_ty) = (DataType::Int64.make_nullable(), DataType::Int64);
    let call = CompareSource::dispatch(
        ComparisonOp::Greater,
        Collation::Binary,
        ArgType::column(&left_ty),
        ArgType::constant(&right_ty),
    )
    .expect("comparable types");
    EvalExpr::Compare {
        op: ComparisonOp::Greater,
        null_safe: false,
        call: Arc::new(call),
        left: Box::new(left),
        right: Box::new(lit(vint(value))),
    }
}

/** Run a window plan over a fresh empty in-memory database (Values needs no storage). */
fn run_result(plan: &Plan) -> Result<Vec<Vec<Value>>> {
    let (mut session, cat) = support::database("");
    support::execute(&mut session, &cat, plan, &mut Runtime::new())
}

/** Like [`run_result`], panicking on error. */
fn run(plan: &Plan) -> Vec<Vec<Value>> {
    run_result(plan).expect("window plan runs without error")
}

/**
 * Run a plan expected to FAIL with `INVALID_ARGUMENT` (every runtime window error these
 * tests provoke is a bad argument or frame-offset value), returning its message.
 */
fn run_err(plan: &Plan) -> String {
    run_result(plan).unwrap_err().message().to_owned()
}

/** The `Int64` payload of `v`; panics on any other value. */
fn int(v: &Value) -> i64 {
    match v {
        Value::Int64(i) => *i,
        other => panic!("expected Int64, got {other:?}"),
    }
}

/** The `UInt64` payload of a `count` result; panics on any other value. */
fn count(v: &Value) -> u64 {
    match v {
        Value::UInt64(n) => *n,
        other => panic!("expected UInt64, got {other:?}"),
    }
}

/** The group_concat result as `Option<String>` (NULL over an empty frame → `None`). */
fn gc(v: &Value) -> Option<String> {
    match v {
        Value::Null => None,
        Value::String(s) => Some(String::from_utf8(s.to_vec()).expect("UTF-8 text")),
        other => panic!("expected String or Null, got {other:?}"),
    }
}

// ===========================================================================
// (1) DEFAULT frame — whole partition (no ORDER BY) and running-through-peers
// ===========================================================================

#[test]
fn count_star_over_empty_window_appends_partition_count() {
    // COUNT(*) OVER () over 3 rows: every row gets 3. Width = input(1) + function(1).
    let input = values_node(&[vec![vint(10)], vec![vint(20)], vec![vint(30)]]);
    let rows = run(&window_plan(
        input,
        vec![wfunc(agg(count_star()), vec![], vec![], default_frame())],
    ));

    assert_eq!(rows.len(), 3);
    for r in &rows {
        assert_eq!(r.len(), 2, "width = input(1) + functions(1)");
        assert_eq!(count(&r[1]), 3, "COUNT(*) OVER () = whole-partition count");
    }
    assert_eq!(int(&rows[0][0]), 10);
    assert_eq!(int(&rows[2][0]), 30);
}

#[test]
fn sum_over_partition_by_appends_group_total() {
    // rows (g=1,x=10),(g=1,x=20),(g=2,x=5) → 30,30,5, in input order.
    let input = values_node(&[
        vec![vint(1), vint(10)],
        vec![vint(1), vint(20)],
        vec![vint(2), vint(5)],
    ]);
    let mut f = wfunc(agg(sum_of(col(1))), vec![col(0)], vec![], default_frame());
    f.partition_types = vec![DataType::Int64.make_nullable()];
    let rows = run(&window_plan(input, vec![f]));

    assert_eq!(int(&rows[0][2]), 30);
    assert_eq!(int(&rows[1][2]), 30);
    assert_eq!(int(&rows[2][2]), 5);
}

#[test]
fn running_sum_over_order_by_x() {
    // x = 1,2,3 → running sums 1,3,6 (unique key ⇒ no peers).
    let input = values_node(&[vec![vint(1)], vec![vint(2)], vec![vint(3)]]);
    let f = wfunc(agg(sum_of(col(0))), vec![], vec![asc(0)], default_frame());
    let rows = run(&window_plan(input, vec![f]));
    assert_eq!(
        (int(&rows[0][1]), int(&rows[1][1]), int(&rows[2][1])),
        (1, 3, 6)
    );
}

#[test]
fn running_sum_sorts_then_re_emits_in_input_order() {
    // Stored OUT of order (x = 3,1,2): running frame by SORTED x, output by INPUT order.
    let input = values_node(&[vec![vint(3)], vec![vint(1)], vec![vint(2)]]);
    let f = wfunc(agg(sum_of(col(0))), vec![], vec![asc(0)], default_frame());
    let rows = run(&window_plan(input, vec![f]));
    assert_eq!((int(&rows[0][0]), int(&rows[0][1])), (3, 6));
    assert_eq!((int(&rows[1][0]), int(&rows[1][1])), (1, 1));
    assert_eq!((int(&rows[2][0]), int(&rows[2][1])), (2, 3));
}

#[test]
fn running_sum_over_order_by_includes_peers() {
    // ORDER BY g with g=1(10),g=1(20),g=2(5): the two g=1 peers both get 30, g=2 → 35.
    let input = values_node(&[
        vec![vint(1), vint(10)],
        vec![vint(1), vint(20)],
        vec![vint(2), vint(5)],
    ]);
    let f = wfunc(agg(sum_of(col(1))), vec![], vec![asc(0)], default_frame());
    let rows = run(&window_plan(input, vec![f]));
    assert_eq!(int(&rows[0][2]), 30);
    assert_eq!(int(&rows[1][2]), 30);
    assert_eq!(int(&rows[2][2]), 35);
}

#[test]
fn running_sum_desc_order_by_with_peers() {
    // ORDER BY g DESC with g=1,2,2 (x=5,10,20): g=2 peers → 30 each, g=1 last → 35.
    let input = values_node(&[
        vec![vint(1), vint(5)],
        vec![vint(2), vint(10)],
        vec![vint(2), vint(20)],
    ]);
    let f = wfunc(agg(sum_of(col(1))), vec![], vec![desc(0)], default_frame());
    let rows = run(&window_plan(input, vec![f]));
    assert_eq!(int(&rows[0][2]), 35);
    assert_eq!(int(&rows[1][2]), 30);
    assert_eq!(int(&rows[2][2]), 30);
}

#[test]
fn running_sum_partition_by_with_order_by_is_isolated_per_partition() {
    // SUM(x) OVER (PARTITION BY g ORDER BY h): each partition its own running accumulator.
    let input = values_node(&[
        vec![vint(1), vint(1), vint(10)],
        vec![vint(2), vint(1), vint(100)],
        vec![vint(1), vint(2), vint(20)],
        vec![vint(2), vint(2), vint(200)],
    ]);
    let f = wfunc(
        agg(sum_of(col(2))),
        vec![col(0)],
        vec![asc(1)],
        default_frame(),
    );
    let rows = run(&window_plan(input, vec![f]));
    assert_eq!(int(&rows[0][3]), 10);
    assert_eq!(int(&rows[1][3]), 100);
    assert_eq!(int(&rows[2][3]), 30);
    assert_eq!(int(&rows[3][3]), 300);
}

// ===========================================================================
// (2) per-function partitioning / NULL partition / FILTER / empty input
// ===========================================================================

#[test]
fn multiple_functions_each_append_a_column_with_own_partitioning() {
    // f0 = SUM(x) OVER (PARTITION BY g); f1 = COUNT(*) OVER (). Input [g,x] scattered.
    let input = values_node(&[
        vec![vint(1), vint(10)],
        vec![vint(2), vint(20)],
        vec![vint(1), vint(30)],
    ]);
    let f0 = wfunc(agg(sum_of(col(1))), vec![col(0)], vec![], default_frame());
    let f1 = wfunc(agg(count_star()), vec![], vec![], default_frame());
    let rows = run(&window_plan(input, vec![f0, f1]));

    assert_eq!(rows[0].len(), 4, "width = input(2) + functions(2)");
    assert_eq!((int(&rows[0][2]), count(&rows[0][3])), (40, 3));
    assert_eq!((int(&rows[1][2]), count(&rows[1][3])), (20, 3));
    assert_eq!((int(&rows[2][2]), count(&rows[2][3])), (40, 3));
}

#[test]
fn partition_by_groups_null_keys_together() {
    // g = NULL, 1, NULL: the two NULL rows share a partition (40), g=1 its own (20).
    let input = values_node(&[
        vec![Value::Null, vint(10)],
        vec![vint(1), vint(20)],
        vec![Value::Null, vint(30)],
    ]);
    let mut f = wfunc(agg(sum_of(col(1))), vec![col(0)], vec![], default_frame());
    f.partition_types = vec![DataType::Int64.make_nullable()];
    let rows = run(&window_plan(input, vec![f]));
    assert_eq!(int(&rows[0][2]), 40);
    assert_eq!(int(&rows[1][2]), 20);
    assert_eq!(int(&rows[2][2]), 40);
}

#[test]
fn filter_excludes_rows_from_aggregate_but_not_from_output() {
    // SUM(x) FILTER (WHERE x > 15) OVER (PARTITION BY g): only x>15 contribute; 20+30=50.
    let input = values_node(&[
        vec![vint(1), vint(10)],
        vec![vint(1), vint(20)],
        vec![vint(1), vint(30)],
    ]);
    let f = wfunc(
        agg(sum_filtered(col(1), gt(col(1), 15))),
        vec![col(0)],
        vec![],
        default_frame(),
    );
    let rows = run(&window_plan(input, vec![f]));
    assert_eq!(rows.len(), 3, "FILTER does not drop output rows");
    for r in &rows {
        assert_eq!(int(&r[2]), 50);
    }
}

#[test]
fn empty_input_yields_no_rows() {
    let input = values_node(&[]);
    let rows = run(&window_plan(
        input,
        vec![wfunc(agg(count_star()), vec![], vec![], default_frame())],
    ));
    assert!(rows.is_empty());
}

// ===========================================================================
// (3) EXPLICIT ROWS frames — running total, sliding, current..unbounded following
// ===========================================================================

#[test]
fn rows_unbounded_preceding_to_current_row_running_total() {
    // ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW over unique x = 1,2,3 ⇒ 1,3,6.
    let input = values_node(&[vec![vint(1)], vec![vint(2)], vec![vint(3)]]);
    let fr = frame(FrameUnits::Rows, unbounded_preceding(), current_row());
    let f = wfunc(agg(sum_of(col(0))), vec![], vec![asc(0)], fr);
    let rows = run(&window_plan(input, vec![f]));
    assert_eq!(
        (int(&rows[0][1]), int(&rows[1][1]), int(&rows[2][1])),
        (1, 3, 6)
    );
}

#[test]
fn rows_does_not_group_peers() {
    // ROWS counts individual rows, so the two v=20 peers get DIFFERENT running sums.
    // Sorted by v: 5,10,20,20,30 ⇒ prefix sums 5,15,35,55,85. Emitted in input order;
    // ids 3,4 are the two v=20 rows and get 35 and 55 respectively (stable within peers).
    let input = values_node(&[
        vec![vint(10)], // id1
        vec![vint(30)], // id2
        vec![vint(20)], // id3
        vec![vint(20)], // id4
        vec![vint(5)],  // id5
    ]);
    let fr = frame(FrameUnits::Rows, unbounded_preceding(), current_row());
    let f = wfunc(agg(sum_of(col(0))), vec![], vec![asc(0)], fr);
    let rows = run(&window_plan(input, vec![f]));
    // sorted order 5(id5),10(id1),20(id3),20(id4),30(id2) ⇒ 5,15,35,55,85
    assert_eq!(int(&rows[0][1]), 15, "id1 v=10 is 2nd ⇒ 5+10");
    assert_eq!(int(&rows[1][1]), 85, "id2 v=30 is last ⇒ 85");
    assert_eq!(
        int(&rows[2][1]),
        35,
        "id3 v=20 (first of the peers) ⇒ 5+10+20"
    );
    assert_eq!(int(&rows[3][1]), 55, "id4 v=20 (second of the peers) ⇒ +20");
    assert_eq!(int(&rows[4][1]), 5, "id5 v=5 is first ⇒ 5");
}

#[test]
fn rows_sliding_one_preceding_one_following() {
    // ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING over ids 1..5 with v=10,30,20,20,5.
    // Clamped at edges: 40,60,70,45,25.
    let input = values_node(&[
        vec![vint(1), vint(10)],
        vec![vint(2), vint(30)],
        vec![vint(3), vint(20)],
        vec![vint(4), vint(20)],
        vec![vint(5), vint(5)],
    ]);
    let fr = frame(FrameUnits::Rows, preceding(1), following(1));
    let f = wfunc(agg(sum_of(col(1))), vec![], vec![asc(0)], fr);
    let rows = run(&window_plan(input, vec![f]));
    assert_eq!(int(&rows[0][2]), 40);
    assert_eq!(int(&rows[1][2]), 60);
    assert_eq!(int(&rows[2][2]), 70);
    assert_eq!(int(&rows[3][2]), 45);
    assert_eq!(int(&rows[4][2]), 25);
}

#[test]
fn rows_following_only_is_null_at_partition_end() {
    // ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING over x=1..5: the last row's frame is empty
    // ⇒ sum over zero rows ⇒ NULL. Emitted in input order.
    let input = values_node(&[
        vec![vint(1)],
        vec![vint(2)],
        vec![vint(3)],
        vec![vint(4)],
        vec![vint(5)],
    ]);
    let fr = frame(FrameUnits::Rows, following(1), following(2));
    let f = wfunc(agg(sum_of(col(0))), vec![], vec![asc(0)], fr);
    let rows = run(&window_plan(input, vec![f]));
    assert_eq!(int(&rows[0][1]), 5, "x=1: sum of x in [2,3]");
    assert_eq!(int(&rows[1][1]), 7, "x=2: sum of x in [3,4]");
    assert_eq!(int(&rows[2][1]), 9, "x=3: sum of x in [4,5]");
    assert_eq!(int(&rows[3][1]), 5, "x=4: sum of x in [5]");
    assert!(matches!(rows[4][1], Value::Null), "x=5: empty frame ⇒ NULL");
}

// ===========================================================================

// ===========================================================================

fn t1_input() -> PlanNode {
    values_node(&[
        vec![vint(1), vtext("A"), vtext("one")],
        vec![vint(2), vtext("B"), vtext("two")],
        vec![vint(3), vtext("C"), vtext("three")],
        vec![vint(4), vtext("D"), vtext("one")],
        vec![vint(5), vtext("E"), vtext("two")],
        vec![vint(6), vtext("F"), vtext("three")],
        vec![vint(7), vtext("G"), vtext("one")],
    ])
}

#[test]
fn default_frame_group_concat_over_order_by_c() {
    // group_concat(b, '.') OVER (ORDER BY c) — default RANGE frame includes peers.
    // Ordered by c ('one'<'three'<'two'): A,D,G | C,F | B,E. Output in input order (a=1..7).
    let f = wfunc(
        agg(group_concat(col(1))),
        vec![],
        vec![asc_text(2)],
        default_frame(),
    );
    let rows = run(&window_plan(t1_input(), vec![f]));
    let got: Vec<Option<String>> = rows.iter().map(|r| gc(&r[3])).collect();
    assert_eq!(
        got,
        vec![
            Some("A.D.G".into()),         // a1 (one)
            Some("A.D.G.C.F.B.E".into()), // a2 (two)
            Some("A.D.G.C.F".into()),     // a3 (three)
            Some("A.D.G".into()),         // a4 (one)
            Some("A.D.G.C.F.B.E".into()), // a5 (two)
            Some("A.D.G.C.F".into()),     // a6 (three)
            Some("A.D.G".into()),         // a7 (one)
        ]
    );
}

#[test]
fn rows_current_to_unbounded_following_group_concat() {
    // group_concat(b, '.') OVER (ORDER BY c, a ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)
    // Ordered by (c,a): A,D,G,C,F,B,E. Output in input order (a=1..7).
    let fr = frame(FrameUnits::Rows, current_row(), unbounded_following());
    let f = wfunc(
        agg(group_concat(col(1))),
        vec![],
        vec![asc_text(2), asc(0)],
        fr,
    );
    let rows = run(&window_plan(t1_input(), vec![f]));
    let got: Vec<Option<String>> = rows.iter().map(|r| gc(&r[3])).collect();
    assert_eq!(
        got,
        vec![
            Some("A.D.G.C.F.B.E".into()), // a1=A
            Some("B.E".into()),           // a2=B
            Some("C.F.B.E".into()),       // a3=C
            Some("D.G.C.F.B.E".into()),   // a4=D
            Some("E".into()),             // a5=E
            Some("F.B.E".into()),         // a6=F
            Some("G.C.F.B.E".into()),     // a7=G
        ]
    );
}

#[test]
fn rows_one_preceding_one_following_group_concat() {
    // §2 intro: group_concat(b, '.') OVER (ORDER BY a ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING).
    let fr = frame(FrameUnits::Rows, preceding(1), following(1));
    let f = wfunc(agg(group_concat(col(1))), vec![], vec![asc(0)], fr);
    let rows = run(&window_plan(t1_input(), vec![f]));
    let got: Vec<Option<String>> = rows.iter().map(|r| gc(&r[3])).collect();
    assert_eq!(
        got,
        vec![
            Some("A.B".into()),
            Some("A.B.C".into()),
            Some("B.C.D".into()),
            Some("C.D.E".into()),
            Some("D.E.F".into()),
            Some("E.F.G".into()),
            Some("F.G".into()),
        ]
    );
}

// ===========================================================================
// (5) RANGE explicit frame
// ===========================================================================

#[test]
fn range_unbounded_preceding_current_row_matches_default() {
    // Explicit RANGE UNBOUNDED PRECEDING .. CURRENT ROW == the default frame: peers share.
    // v = 5,10,20,20,30 (input order) ⇒ 5,15,55,55,85 sorted; emitted in input order.
    let input = values_node(&[
        vec![vint(5)],
        vec![vint(10)],
        vec![vint(20)],
        vec![vint(20)],
        vec![vint(30)],
    ]);
    let fr = frame(FrameUnits::Range, unbounded_preceding(), current_row());
    let f = wfunc(agg(sum_of(col(0))), vec![], vec![asc(0)], fr);
    let rows = run(&window_plan(input, vec![f]));
    assert_eq!(int(&rows[0][1]), 5);
    assert_eq!(int(&rows[1][1]), 15);
    assert_eq!(int(&rows[2][1]), 55, "peer group of the two 20s");
    assert_eq!(int(&rows[3][1]), 55);
    assert_eq!(int(&rows[4][1]), 85);
}

#[test]
fn range_numeric_band_one_preceding_one_following() {
    // RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING over v = 1,2,3,10.
    // bands: v1→{1,2}=3, v2→{1,2,3}=6, v3→{2,3}=5, v10→{10}=10.
    let input = values_node(&[vec![vint(1)], vec![vint(2)], vec![vint(3)], vec![vint(10)]]);
    let fr = frame(FrameUnits::Range, preceding(1), following(1));
    let f = wfunc(agg(sum_of(col(0))), vec![], vec![asc(0)], fr);
    let rows = run(&window_plan(input, vec![f]));
    assert_eq!(int(&rows[0][1]), 3);
    assert_eq!(int(&rows[1][1]), 6);
    assert_eq!(int(&rows[2][1]), 5);
    assert_eq!(int(&rows[3][1]), 10);
}

// ===========================================================================
// (5b) BOUNDED edges — huge offsets clamp (no overflow panic), malformed offsets
//      and NULL-truth FILTER, and the ordered-set aggregate-internal-ORDER-BY fold
// ===========================================================================

#[test]
fn rows_huge_following_offset_must_not_panic() {
    // offset to the partition end: row0 → {1,2}=3, row1 → {2}=2. Without saturating
    // arithmetic `c + i64::MAX` overflows and panics under the (default) test profile.
    let input = values_node(&[vec![vint(1)], vec![vint(2)]]);
    let fr = frame(FrameUnits::Rows, current_row(), following(i64::MAX));
    let f = wfunc(agg(sum_of(col(0))), vec![], vec![asc(0)], fr);
    let rows = run(&window_plan(input, vec![f]));
    assert_eq!(int(&rows[0][1]), 3);
    assert_eq!(int(&rows[1][1]), 2);
}

#[test]
fn groups_huge_following_offset_must_not_panic() {
    // Same shape, GROUPS units: `group_index(c) + i64::MAX` must saturate then clamp to the
    // last group. Unique keys ⇒ one row per group ⇒ same answers as ROWS: 3, 2.
    let input = values_node(&[vec![vint(1)], vec![vint(2)]]);
    let fr = frame(FrameUnits::Groups, current_row(), following(i64::MAX));
    let f = wfunc(agg(sum_of(col(0))), vec![], vec![asc(0)], fr);
    let rows = run(&window_plan(input, vec![f]));
    assert_eq!(int(&rows[0][1]), 3);
    assert_eq!(int(&rows[1][1]), 2);
}

#[test]
fn negative_rows_offset_is_loud_error() {
    // A negative ROWS offset is malformed: eval_offset returns an Error, never a wrong
    // frame and never a panic (a malformed plan must return an Error, never panic).
    let input = values_node(&[vec![vint(1)], vec![vint(2)]]);
    let fr = frame(FrameUnits::Rows, preceding(-1), current_row());
    let f = wfunc(agg(sum_of(col(0))), vec![], vec![asc(0)], fr);
    let msg = run_err(&window_plan(input, vec![f]));
    assert!(msg.contains("non-negative integer"), "got: {msg}");
}

#[test]
fn non_numeric_range_offset_is_loud_error() {
    // A RANGE offset must be numeric; a text offset is rejected loudly.
    let input = values_node(&[vec![vint(1)], vec![vint(2)]]);
    let fr = frame(
        FrameUnits::Range,
        current_row(),
        FrameBound::Following(lit(vtext("x"))),
    );
    let f = wfunc(agg(sum_of(col(0))), vec![], vec![asc(0)], fr);
    let msg = run_err(&window_plan(input, vec![f]));
    assert!(msg.contains("non-negative number"), "got: {msg}");
}

#[test]
fn filter_null_predicate_skips_row_like_false() {
    // FILTER (WHERE f > 15) with f=NULL on the 3rd row: the predicate is NULL (three-valued,
    // not TRUE) so the row is skipped exactly like FALSE. The summed column is non-NULL, so
    // wrongly treating NULL-truth as TRUE would change the total (200 → 300).
    let input = values_node(&[
        vec![vint(1), vint(10), vint(100)],    // f=10 FALSE  → skip
        vec![vint(1), vint(20), vint(100)],    // f=20 TRUE   → +100
        vec![vint(1), Value::Null, vint(100)], // f=NULL NULL → skip
        vec![vint(1), vint(30), vint(100)],    // f=30 TRUE   → +100
    ]);
    let f = wfunc(
        agg(sum_filtered(col(2), gt(col(1), 15))),
        vec![col(0)],
        vec![],
        default_frame(),
    );
    let rows = run(&window_plan(input, vec![f]));
    for r in &rows {
        assert_eq!(
            int(&r[3]),
            200,
            "NULL-truth FILTER row must be skipped like FALSE"
        );
    }
}

#[test]
fn distinct_dedups_repeated_values_within_the_frame() {
    // drives the operator's DEFENSIVE dedup path directly: sum(DISTINCT x) folds each distinct
    // value ONCE. x = 2,2,3 over the whole partition (no ORDER BY) → 2+3 = 5, not 2+2+3 = 7.
    // Also guards the passed-up shared-agg-step refactor from silently dropping DISTINCT.
    let input = values_node(&[vec![vint(2)], vec![vint(2)], vec![vint(3)]]);
    let call = AggregateCall {
        distinct: true,
        ..sum_of(col(0))
    };
    let f = wfunc(agg(call), vec![], vec![], default_frame());
    let rows = run(&window_plan(input, vec![f]));
    for r in &rows {
        assert_eq!(
            int(&r[1]),
            5,
            "DISTINCT must fold each value once (2+3), not 2+2+3"
        );
    }
}

// The FILTER/DISTINCT tests above use default_frame(), which routes to the O(p) running
// `eval_default_frame`. The `eval_general_frame` rebuild path threads FILTER and the DISTINCT
// `seen` set SEPARATELY (a fresh accumulator + seen per row's frame), so these two variants
// force the general path with an EXPLICIT ROWS frame — a break confined to that branch (e.g. a
// mis-wired per-frame FILTER skip or dedup) would slip past the default-path tests. FILTER over
// an explicit frame is a genuinely reachable path now that the binder emits explicit frames.

#[test]
fn filter_null_predicate_skips_row_on_general_frame_path_too() {
    // Same NULL-truth FILTER skip as filter_null_predicate_skips_row_like_false, but through an
    // explicit ROWS whole-partition frame ⇒ eval_general_frame. f=NULL must be skipped (200,
    // not 300) on the general path too.
    let input = values_node(&[
        vec![vint(1), vint(10), vint(100)],    // f=10 FALSE  → skip
        vec![vint(1), vint(20), vint(100)],    // f=20 TRUE   → +100
        vec![vint(1), Value::Null, vint(100)], // f=NULL NULL → skip
        vec![vint(1), vint(30), vint(100)],    // f=30 TRUE   → +100
    ]);
    let fr = frame(
        FrameUnits::Rows,
        unbounded_preceding(),
        unbounded_following(),
    );
    let f = wfunc(
        agg(sum_filtered(col(2), gt(col(1), 15))),
        vec![col(0)],
        vec![],
        fr,
    );
    let rows = run(&window_plan(input, vec![f]));
    for r in &rows {
        assert_eq!(
            int(&r[3]),
            200,
            "NULL-truth FILTER row must be skipped on the general path too"
        );
    }
}

#[test]
fn distinct_dedups_on_general_frame_path_too() {
    // Same DISTINCT dedup as distinct_dedups_repeated_values_within_the_frame, but through an
    // explicit ROWS whole-partition frame ⇒ eval_general_frame (fresh `seen` per frame).
    // sum(DISTINCT 2,2,3) over the whole frame = 5, not 7.
    let input = values_node(&[vec![vint(2)], vec![vint(2)], vec![vint(3)]]);
    let call = AggregateCall {
        distinct: true,
        ..sum_of(col(0))
    };
    let fr = frame(
        FrameUnits::Rows,
        unbounded_preceding(),
        unbounded_following(),
    );
    let f = wfunc(agg(call), vec![], vec![], fr);
    let rows = run(&window_plan(input, vec![f]));
    for r in &rows {
        assert_eq!(
            int(&r[1]),
            5,
            "DISTINCT must dedup on the general path too (2+3), not 2+2+3"
        );
    }
}

// ===========================================================================
// (6) the other window kinds live (and are tested) in their own modules
// ===========================================================================
//
// Every window kind is now implemented: the AGGREGATE kind here, the RANKING kinds
// (`row_number`/`rank`/…) in `ops/window/ranking.rs` (tests in `tests/window_ranking.rs`),
// and the NAVIGATION kinds (`lag`/`first_value`/…) in `ops/window/navigation.rs` (tests in
// `tests/window_navigation.rs`). This file pins the aggregate-over-frame kind and the shared
// frame/partition machinery, so there is no longer a "not yet implemented" stub to assert.
