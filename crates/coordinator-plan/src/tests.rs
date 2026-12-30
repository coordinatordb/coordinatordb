/*!
 * Behavioral tests for the binder + planner: name resolution, access-path choice,
 * projection / DISTINCT / ORDER BY / LIMIT assembly, the rejection of query
 * parameters, VALUES, typed comparisons and their collations, and the aggregate plan
 * shape. Most go end-to-end through the real SQL parser and [`QueryPlanner`]; a few
 * reach the internal [`compile_select`] entrypoint with a bespoke
 * [`FunctionRegistry`] so the aggregate shape is exercised independently of which
 * aggregates the built-in registry provides.
 */

use std::sync::Arc;

use coordinator_catalog::{Catalog, ColumnDef, StorageBinding, TableDef};
use coordinator_expr::{
    AggregateAccumulator, AggregateFunction, AggregateKernel, BoundAggregate, EvalExpr, LikeKind,
};
use coordinator_functions::{Arity, FunctionRegistry};
use coordinator_sql::{Statement, parse};
use coordinator_types::{
    Collation, CompareCollation, CompareSource, ComparisonOp, DataType, Dispatch, ErrorCode,
    Result, Value,
};

use crate::access::SeqScan;
use crate::compile::compile_select;
use crate::limit::{RowBound, RowCount};
use crate::plan::{CtePlan, Plan, PlanNode};
use crate::plan_ctx::PlanCtx;
use crate::{Planner, QueryPlanner};

use coordinator_catalog::CatalogSnapshot as TestCatalog;

/** The nullable 64-bit integer the tests use for an untyped-number column. */
const INT: &str = "Nullable(Int64)";
/** The nullable string the tests use for a text column. */
const TEXT: &str = "Nullable(String)";

/** A column `name` of the type named `ty`, with an optional `COLLATE` name. */
fn col(name: &str, ty: &str) -> ColumnDef {
    ColumnDef::new(name, coordinator_types::DataType::from_name(ty).unwrap())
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

/**
 * `m(i Nullable(Int64), t Nullable(String), r Nullable(Float64), b Dynamic)` — one column
 * of each kind of type the special-form lowering tests read, all BINARY.
 */
fn cat_m() -> TestCatalog {
    TestCatalog::single(
        coordinator_types::DatabaseId::DEFAULT,
        vec![tdef(
            "m",
            vec![
                col("i", INT),
                col("t", TEXT),
                col("r", "Nullable(Float64)"),
                col("b", "Dynamic"),
            ],
        )],
    )
}

fn cat_coll() -> TestCatalog {
    TestCatalog::single(
        coordinator_types::DatabaseId::DEFAULT,
        vec![tdef(
            "p",
            vec![col("u", TEXT), col("v", TEXT), col("w", TEXT)],
        )],
    )
}

/** Parse `sql` and plan its first statement against `cat`. */
fn plan_sql(sql: &str, cat: &dyn Catalog) -> Result<Plan> {
    let ast = parse(sql)?;
    let stmt = ast.statements.first().expect("expected one statement");
    QueryPlanner::new().plan(stmt, cat)
}

// ---------------------------------------------------------------------------
// Small structural matchers.
// ---------------------------------------------------------------------------

/** Unwrap a `Project` node into its input and projected expressions. */
fn expect_project(n: &PlanNode) -> (&PlanNode, &[EvalExpr]) {
    match n {
        PlanNode::Project { input, exprs, .. } => (input, exprs.as_slice()),
        other => panic!("expected Project, got {other:?}"),
    }
}

/** Unwrap a `SeqScan` leaf. */
fn expect_seqscan(n: &PlanNode) -> &SeqScan {
    match n {
        PlanNode::SeqScan(s) => s,
        other => panic!("expected SeqScan, got {other:?}"),
    }
}

/** The single projected expression of a one-column SELECT. */
fn projection_of(sql: &str, cat: &dyn Catalog) -> EvalExpr {
    let plan = plan_sql(sql, cat).expect("plan ok");
    let (_input, exprs) = expect_project(&plan.root);
    assert_eq!(exprs.len(), 1, "expected a single projected expr for {sql}");
    exprs[0].clone()
}

// ---------------------------------------------------------------------------
// Projection / scan / filter.
// ---------------------------------------------------------------------------

#[test]
fn select_literals_with_no_from_is_project_over_singlerow() {
    let cat = TestCatalog::single(coordinator_types::DatabaseId::DEFAULT, vec![]);
    let plan = plan_sql("SELECT 1, 'a'", &cat).unwrap();
    let (input, exprs) = expect_project(&plan.root);
    assert!(matches!(input, PlanNode::SingleRow));
    assert_eq!(exprs.len(), 2);
    assert_eq!(plan.result_columns.len(), 2);
}

#[test]
fn project_columns_over_seqscan() {
    let cat = cat_t();
    let plan = plan_sql("SELECT a, b FROM t", &cat).unwrap();
    let (input, exprs) = expect_project(&plan.root);
    assert!(matches!(exprs[0], EvalExpr::Column(0)));
    assert!(matches!(exprs[1], EvalExpr::Column(1)));
    assert_eq!(expect_seqscan(input).column_count, 3);
    assert_eq!(plan.result_columns, vec!["a".to_string(), "b".to_string()]);
}

#[test]
fn where_becomes_filter_over_seqscan() {
    let cat = cat_t();
    let plan = plan_sql("SELECT a FROM t WHERE b = 'x'", &cat).unwrap();
    let (input, _exprs) = expect_project(&plan.root);
    match input {
        PlanNode::Filter { input, predicate } => {
            assert!(
                matches!(
                    predicate,
                    EvalExpr::Compare {
                        op: ComparisonOp::Equals,
                        null_safe: false,
                        ..
                    }
                ),
                "plain `=` is a non-null-safe Eq compare"
            );
            expect_seqscan(input);
        }
        other => panic!("expected Filter over SeqScan, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// Three-valued logic / NULL binding.
//
// NULL predicates and DISTINCT comparisons use their dedicated null-handling nodes.
// Each form is pinned to its exact node so a three-valued logic regression cannot
// pass silently.
// ---------------------------------------------------------------------------

#[test]
fn plain_equality_is_a_non_null_safe_eq() {
    let cat = cat_t();
    match projection_of("SELECT a = 1 FROM t", &cat) {
        EvalExpr::Compare {
            op: ComparisonOp::Equals,
            null_safe,
            ..
        } => {
            assert!(!null_safe, "`=` must not be null-safe");
        }
        other => panic!("expected a Compare Eq, got {other:?}"),
    }
}

#[test]
fn is_null_is_a_null_safe_eq_against_null() {
    assert!(matches!(
        projection_of("SELECT a IS NULL FROM t", &cat_t()),
        EvalExpr::IsNull(_)
    ));
}

// ---------------------------------------------------------------------------
// Star expansion.
// ---------------------------------------------------------------------------

#[test]
fn star_expands_all_columns_in_schema_order() {
    let cat = cat_t();
    let plan = plan_sql("SELECT * FROM t", &cat).unwrap();
    let (_input, exprs) = expect_project(&plan.root);
    assert!(matches!(exprs[0], EvalExpr::Column(0)));
    assert!(matches!(exprs[1], EvalExpr::Column(1)));
    assert!(matches!(exprs[2], EvalExpr::Column(2)));
    assert_eq!(
        plan.result_columns,
        vec!["a".to_string(), "b".to_string(), "c".to_string()]
    );
}

// ---------------------------------------------------------------------------
// Unbound query parameters are rejected with UnknownQueryParameter.
// ---------------------------------------------------------------------------

#[test]
fn query_parameters_are_unsupported() {
    let cat = TestCatalog::single(coordinator_types::DatabaseId::DEFAULT, vec![]);
    for sql in ["SELECT ?", "SELECT $1", "SELECT :x"] {
        let err = plan_sql(sql, &cat).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::UnknownQueryParameter, "{sql}");
    }
    let err = plan_sql("SELECT ?5", &cat).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::SyntaxError, "SELECT ?5");
}

// ---------------------------------------------------------------------------
// ORDER BY / LIMIT / DISTINCT assembly.
// ---------------------------------------------------------------------------

#[test]
fn order_by_output_column_then_limit() {
    let cat = cat_t();
    let plan = plan_sql("SELECT a FROM t ORDER BY a LIMIT 5", &cat).unwrap();
    // Limit { Sort { Project { SeqScan } } }
    match &plan.root {
        PlanNode::Limit {
            input,
            limit,
            offset,
            ..
        } => {
            assert!(limit.is_some());
            assert!(offset.is_none());
            match input.as_ref() {
                PlanNode::Sort {
                    input, keys, limit, ..
                } => {
                    assert_eq!(keys.len(), 1);
                    assert!(matches!(keys[0].expr, EvalExpr::Column(0)));
                    assert!(!keys[0].desc);
                    // The known `LIMIT 5` is also pushed onto the Sort as its top-k
                    // retention bound, so it keeps only the first 5 rows instead of
                    // materializing the whole input; the Limit node above still does the
                    // real take.
                    match limit {
                        Some(sl) => assert_eq!(sl.retain, 5, "Sort retention keeps 5 rows"),
                        None => panic!("expected the Sort to carry the LIMIT retention bound"),
                    }
                    expect_project(input);
                }
                other => panic!("expected Sort under Limit, got {other:?}"),
            }
        }
        other => panic!("expected Limit at the root, got {other:?}"),
    }
}

#[test]
fn a_limit_that_is_not_known_first_rows_leaves_the_sort_unbounded() {
    // the clauses take first rows (`compile::select::sort_limit_from`): a bound read at
    // run time (a scalar subquery), or one that needs the last rows or a share of all of
    // them, leaves the Sort a FULL stable sort (`limit: None`), while the Limit node still
    // carries the bound and remains the single source of truth for skip/take.
    let cat = cat_t();
    for sql in [
        "SELECT a FROM t ORDER BY a LIMIT (SELECT 2)",
        "SELECT a FROM t ORDER BY a LIMIT -2",
        "SELECT a FROM t ORDER BY a LIMIT 5 OFFSET -1",
        "SELECT a FROM t ORDER BY a LIMIT 0.5",
        "SELECT a FROM t ORDER BY a OFFSET 1",
    ] {
        match &plan_sql(sql, &cat).unwrap().root {
            PlanNode::Limit { input, .. } => match input.as_ref() {
                PlanNode::Sort { limit, .. } => {
                    assert!(
                        limit.is_none(),
                        "{sql}: the sort must stay unbounded, got {limit:?}"
                    )
                }
                other => panic!("{sql}: expected a Sort directly under the Limit, got {other:?}"),
            },
            other => panic!("{sql}: expected Limit at the root, got {other:?}"),
        }
    }
}

#[test]
fn a_limit_must_be_a_numeric_constant() {
    //: a fresh draw per call, a column, a clock of a date type, NULL,
    // or a string is no LIMIT.
    let cat = cat_t();
    for sql in [
        "SELECT a FROM t LIMIT a",
        "SELECT a FROM t LIMIT 1 OFFSET a",
        "SELECT a FROM t LIMIT CURRENT_TIMESTAMP",
        "SELECT a FROM t LIMIT NULL",
        "SELECT a FROM t LIMIT '1'",
        "SELECT a FROM t LIMIT 1.5",
    ] {
        let err = plan_sql(sql, &cat).unwrap_err();
        assert_eq!(
            err.error_code(),
            ErrorCode::InvalidLimitExpression,
            "{sql}: {err:?}"
        );
    }
    // A known value is read at planning.
    match &plan_sql("SELECT a FROM t LIMIT -2 OFFSET 1", &cat)
        .unwrap()
        .root
    {
        PlanNode::Limit { limit, offset, .. } => {
            assert!(
                matches!(limit, Some(RowBound::Known(RowCount::Tail(2)))),
                "got {limit:?}"
            );
            assert!(
                matches!(offset, Some(RowBound::Known(RowCount::Head(1)))),
                "got {offset:?}"
            );
        }
        other => panic!("expected Limit at the root, got {other:?}"),
    }
}

#[test]
fn order_by_non_output_expr_appends_hidden_column_then_strips_it() {
    let cat = cat_t();
    // ORDER BY b (not selected): b is bound as a hidden projection column, sorted
    // on, then stripped back to just `a`.
    let plan = plan_sql("SELECT a FROM t ORDER BY b DESC", &cat).unwrap();
    let (strip_input, strip_exprs) = expect_project(&plan.root);
    assert_eq!(
        strip_exprs.len(),
        1,
        "outer strip keeps only the SELECT output"
    );
    assert!(matches!(strip_exprs[0], EvalExpr::Column(0)));
    match strip_input {
        PlanNode::Sort {
            input, keys, limit, ..
        } => {
            assert_eq!(keys.len(), 1);
            assert!(keys[0].desc);
            // No LIMIT on this query, so the Sort carries no retention bound: it stays a
            // full stable sort (the else-branch of the top-k optimization).
            assert!(
                limit.is_none(),
                "ORDER BY without LIMIT leaves the sort unbounded"
            );
            // The sort key reads the hidden column appended after the output (reg 1).
            assert!(matches!(keys[0].expr, EvalExpr::Column(1)));
            let (_scan, wide) = expect_project(input);
            assert_eq!(wide.len(), 2, "inner project carries the hidden column");
        }
        other => panic!("expected Sort under the strip Project, got {other:?}"),
    }
}

#[test]
fn distinct_wraps_the_projection() {
    let cat = cat_t();
    let plan = plan_sql("SELECT DISTINCT a FROM t", &cat).unwrap();
    match &plan.root {
        PlanNode::Distinct { input, .. } => {
            expect_project(input);
        }
        other => panic!("expected Distinct, got {other:?}"),
    }
}

#[test]
fn distinct_with_order_by_hidden_column_is_unsupported() {
    let cat = cat_t();
    let err = plan_sql("SELECT DISTINCT a FROM t ORDER BY b", &cat).unwrap_err();
    assert_eq!(
        err.error_code(),
        ErrorCode::UnsupportedFeature,
        "got {err:?}"
    );
}

// ---------------------------------------------------------------------------
// Typed comparisons: the engine's operand rules, and the engine's collation precedence
// (locale ORDER BY keys use explicit locale comparison; ordinary strings compare as bytes).
// ---------------------------------------------------------------------------

/** The planned kernel of a `Compare` expression. */
fn compare_call_of(expr: &EvalExpr) -> &Dispatch<CompareSource> {
    match expr {
        EvalExpr::Compare { call, .. } => call,
        other => panic!("expected a Compare, got {other:?}"),
    }
}

/** The collation a `Compare` expression compares strings under. */
fn compare_collation_of(expr: &EvalExpr) -> Collation {
    let collation = &compare_call_of(expr).source().collation;
    assert!(
        collation.elements.is_none(),
        "a scalar comparison has one collation"
    );
    collation.whole
}

#[test]
fn number_column_vs_string_literal_parses_the_literal_at_plan_time() {
    // The engine parses a string constant compared with a number into the number's type
    // when the query is planned: `a = '5'` over `Nullable(Int64)` compares with Int64 5.
    let cat = cat_t();
    match projection_of("SELECT a = '5' FROM t", &cat) {
        EvalExpr::Compare { right, .. } => {
            assert!(
                matches!(*right, EvalExpr::Literal(Value::Int64(5))),
                "got {right:?}"
            );
        }
        other => panic!("expected a Compare, got {other:?}"),
    }
}

#[test]
fn a_string_literal_that_is_no_number_is_a_type_mismatch() {
    let err = plan_sql("SELECT a = 'x' FROM t", &cat_t()).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::TypeMismatch, "got {err:?}");
}

#[test]
fn a_string_column_and_a_number_have_no_common_type() {
    // Two non-constant sides compare only through a common type, and String has none
    // with a number.
    let err = plan_sql("SELECT b = 5 FROM t", &cat_t()).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::NoCommonType, "got {err:?}");
}

#[test]
fn a_comparison_is_uint8_and_nullable_over_a_nullable_operand() {
    let plan = plan_sql("SELECT 1 = 2, a = 1 FROM t", &cat_t()).unwrap();
    let types: Vec<String> = plan.result_types.iter().map(DataType::to_string).collect();
    assert_eq!(types, ["UInt8", "Nullable(UInt8)"]);
}

#[test]
fn a_column_without_a_collation_compares_binary() {
    let cat = cat_t();
    assert_eq!(
        compare_collation_of(&projection_of("SELECT b = 'y' FROM t", &cat)),
        Collation::Binary
    );
}

#[test]
fn explicit_alias_names_the_column() {
    let cat = cat_t();
    let plan = plan_sql("SELECT a AS x FROM t", &cat).unwrap();
    assert_eq!(plan.result_columns, vec!["x".to_string()]);
}

#[test]
fn qualified_column_is_named_by_its_bare_column_name() {
    let cat = cat_t();

    let plan = plan_sql("SELECT t.b FROM t", &cat).unwrap();
    assert_eq!(plan.result_columns, vec!["b".to_string()]);
}

#[test]
fn table_star_expands_that_tables_columns() {
    let cat = cat_t();
    let plan = plan_sql("SELECT t.* FROM t", &cat).unwrap();
    let (_input, exprs) = expect_project(&plan.root);
    assert_eq!(exprs.len(), 3);
    assert!(matches!(exprs[0], EvalExpr::Column(0)));
    assert!(matches!(exprs[2], EvalExpr::Column(2)));
    assert_eq!(
        plan.result_columns,
        vec!["a".to_string(), "b".to_string(), "c".to_string()]
    );
}

// ---------------------------------------------------------------------------
// Resolution errors.
// ---------------------------------------------------------------------------

#[test]
fn unknown_table_is_a_loud_error() {
    let cat = cat_t();
    let err = plan_sql("SELECT * FROM missing", &cat).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnknownTable, "got {err:?}");
    let m = err.message();
    assert!(m.contains("missing"), "got {m:?}");
}

#[test]
fn unknown_column_is_a_loud_error() {
    let cat = cat_t();
    let err = plan_sql("SELECT nope FROM t", &cat).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnknownColumn, "got {err:?}");
    let m = err.message();
    assert!(m.contains("nope"), "got {m:?}");
}

// ---------------------------------------------------------------------------
// Subquery arity. A subquery used in a single-value context (a scalar `(SELECT …)`
// or the right side of a scalar `x IN (SELECT …)`) must return exactly one column,

// result columns, so any width is accepted there.
// ---------------------------------------------------------------------------

#[test]
fn multi_column_in_subquery_is_a_loud_error() {
    let cat = cat_t();
    let err = plan_sql("SELECT a FROM t WHERE a IN (SELECT a, b FROM t)", &cat).unwrap_err();
    assert_eq!(
        err.error_code(),
        ErrorCode::ColumnCountMismatch,
        "got {err:?}"
    );
    let m = err.message();
    assert!(m.contains("sub-select returns 2 columns"), "got {m:?}");
}

#[test]
fn multi_column_scalar_subquery_is_a_loud_error() {
    let cat = cat_t();
    let err = plan_sql("SELECT (SELECT a, b FROM t) FROM t", &cat).unwrap_err();
    assert_eq!(
        err.error_code(),
        ErrorCode::ColumnCountMismatch,
        "got {err:?}"
    );
    let m = err.message();
    assert!(m.contains("sub-select returns 2 columns"), "got {m:?}");
}

#[test]
fn single_column_in_subquery_is_accepted() {
    // The arity guard must not reject the valid one-column shape.
    let cat = cat_t();
    assert!(plan_sql("SELECT a FROM t WHERE a IN (SELECT a FROM t)", &cat).is_ok());
}

#[test]
fn exists_ignores_subquery_arity() {
    // EXISTS cares only whether a row exists, so a wide (even `SELECT *`) subquery
    // is accepted — the arity guard is scoped to value subqueries.
    let cat = cat_t();
    assert!(plan_sql("SELECT a FROM t WHERE EXISTS (SELECT a, b FROM t)", &cat).is_ok());
    assert!(plan_sql("SELECT a FROM t WHERE EXISTS (SELECT * FROM t)", &cat).is_ok());
}

// ---------------------------------------------------------------------------
// Aggregates. Function resolution goes straight through the registry, so an
// aggregate the registry does not know is an honest "no such function" (never a
// hidden stub). The plan SHAPE is then exercised with a bespoke registry. Both
// use an explicit registry via the internal entrypoint so they do not depend on
// which families `builtins()` happens to register (that set grows over time).
// ---------------------------------------------------------------------------

#[test]
fn unregistered_aggregate_is_an_honest_no_such_function() {
    // `count(*)` is always classified as an aggregate; against a registry with no
    // aggregates it must surface the registry's "no such function" verbatim,
    // rather than being papered over by a stub in the binder.
    let cat = cat_t();
    let reg = FunctionRegistry::empty();
    let ast = parse("SELECT count(*) FROM t").unwrap();
    let sel = select_of(&ast.statements[0]);
    let mut ctx = PlanCtx::new(&reg, &cat);
    let e = match compile_select(&mut ctx, sel) {
        Err(e) => e,
        other => panic!("expected a no-such-function error, got {other:?}"),
    };
    assert_eq!(e.error_code(), ErrorCode::UnknownFunction, "got {e:?}");
    assert!(e.message().contains("count"), "got {e:?}");
}

/**
 * A do-nothing aggregate: enough to bake a resolved handle into the plan without
 * depending on the built-in aggregate family. Never executed here.
 */
#[derive(Debug)]
struct StubAgg;
impl AggregateFunction for StubAgg {
    fn bind(
        &self,
        _name: &str,
        _args: &[DataType],
        _collation: Collation,
    ) -> Result<BoundAggregate> {
        Ok(BoundAggregate {
            return_type: DataType::UInt64,
            kernel: Arc::new(StubAgg),
        })
    }
}
impl AggregateKernel for StubAgg {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        unimplemented!("plan-shape test does not execute the aggregate")
    }
}

/** A registry whose only function is `count`, backed by [`StubAgg`]. */
fn stub_agg_registry() -> FunctionRegistry {
    let mut r = FunctionRegistry::empty();
    r.add_aggregate("count", Arity::Any, Arc::new(StubAgg));
    r
}

/** Unwrap a parsed `SELECT` statement. */
fn select_of(stmt: &Statement) -> &coordinator_sql::Select {
    match stmt {
        Statement::Select(s) => s,
        other => panic!("expected a SELECT, got {other:?}"),
    }
}

#[test]
fn count_star_makes_an_aggregate_node() {
    let cat = cat_t();
    let reg = stub_agg_registry();
    let ast = parse("SELECT count(*) FROM t").unwrap();
    let sel = select_of(&ast.statements[0]);
    let mut ctx = PlanCtx::new(&reg, &cat);
    let relation = compile_select(&mut ctx, sel).unwrap();

    let (input, exprs) = expect_project(&relation.node);
    assert_eq!(exprs.len(), 1);
    assert!(
        matches!(exprs[0], EvalExpr::Column(0)),
        "count result is the first output register"
    );
    match input {
        PlanNode::Aggregate(agg) => {
            assert!(agg.group_by.is_empty());
            assert_eq!(agg.aggregates.len(), 1);
        }
        other => panic!("expected an Aggregate under the Project, got {other:?}"),
    }
    assert_eq!(relation.names.len(), 1);
}

#[test]
fn group_by_key_then_aggregate_result_layout() {
    let cat = cat_t();
    let reg = stub_agg_registry();
    let ast = parse("SELECT a, count(*) FROM t GROUP BY a").unwrap();
    let mut ctx = PlanCtx::new(&reg, &cat);
    let relation = compile_select(&mut ctx, select_of(&ast.statements[0])).unwrap();
    let (input, exprs) = expect_project(&relation.node);
    assert!(matches!(exprs, [EvalExpr::Column(0), EvalExpr::Column(1)]));
    let PlanNode::Aggregate(aggregate) = input else {
        panic!("GROUP BY must not add a sort: {input:?}")
    };
    assert_eq!(aggregate.group_by.len(), 1);
    assert_eq!(aggregate.aggregates.len(), 1);
}

// ---------------------------------------------------------------------------
// Collation precedence across every comparison form. `p` gives a column of each
// built-in collation.
// ---------------------------------------------------------------------------

#[test]
fn every_comparison_operator_carries_its_operator_and_the_column_collation() {
    let cat = cat_coll();
    let ops = [
        ("<", ComparisonOp::Less, false),
        ("<=", ComparisonOp::LessOrEquals, false),
        (">", ComparisonOp::Greater, false),
        (">=", ComparisonOp::GreaterOrEquals, false),
        ("=", ComparisonOp::Equals, false),
        ("<>", ComparisonOp::NotEquals, false),
    ];
    for (sql_op, op, null_safe) in ops {
        let sql = format!("SELECT v {sql_op} 'x' FROM p");
        match projection_of(&sql, &cat) {
            EvalExpr::Compare {
                op: got,
                null_safe: got_null_safe,
                call,
                ..
            } => {
                assert_eq!((got, got_null_safe), (op, null_safe), "{sql}");
                assert_eq!(
                    call.source().op,
                    op,
                    "{sql}: the kernel is planned for the operator"
                );
                assert_eq!(
                    call.source().collation,
                    CompareCollation::from(Collation::Binary),
                    "{sql}"
                );
            }
            other => panic!("{sql}: expected a Compare, got {other:?}"),
        }
    }
}

#[test]
fn between_converts_both_bounds_and_carries_the_subjects_collation() {
    match projection_of("SELECT a BETWEEN '5' AND '9' FROM t", &cat_t()) {
        EvalExpr::Between { low, high, .. } => {
            assert!(
                matches!(*low, EvalExpr::Literal(Value::Int64(5))),
                "got {low:?}"
            );
            assert!(
                matches!(*high, EvalExpr::Literal(Value::Int64(9))),
                "got {high:?}"
            );
        }
        other => panic!("expected Between, got {other:?}"),
    }
    match projection_of("SELECT v BETWEEN 'a' AND 'b' FROM p", &cat_coll()) {
        EvalExpr::Between { ge, le, .. } => {
            assert_eq!(ge.source().op, ComparisonOp::GreaterOrEquals);
            assert_eq!(le.source().op, ComparisonOp::LessOrEquals);
            assert_eq!(
                ge.source().collation,
                CompareCollation::from(Collation::Binary)
            );
            assert_eq!(
                le.source().collation,
                CompareCollation::from(Collation::Binary)
            );
        }
        other => panic!("expected Between, got {other:?}"),
    }
}

#[test]
fn in_list_constants_are_planned_in_the_subjects_type() {
    // The constant items become a sorted set of the subject's type: `a IN ('6', '5', '5')`
    // over `Nullable(Int64)` probes the Int64 values [5, 6].
    match projection_of("SELECT a IN ('6', '5', '5') FROM t", &cat_t()) {
        EvalExpr::InList { set, items, .. } => {
            assert_eq!(set.ty, DataType::Int64);
            assert_eq!(&*set.values, &[Value::Int64(5), Value::Int64(6)]);
            assert!(items.is_empty(), "every item is a constant");
        }
        other => panic!("expected InList, got {other:?}"),
    }
}

#[test]
fn in_list_uses_the_subjects_collation_unless_an_explicit_one_wins() {
    let cat = cat_coll();
    for (sql, collation) in [("SELECT v IN ('a', 'b') FROM p", Collation::Binary)] {
        match projection_of(sql, &cat) {
            EvalExpr::InList { set, .. } => assert_eq!(set.collation, collation, "{sql}"),
            other => panic!("{sql}: expected InList, got {other:?}"),
        }
    }
}

#[test]
fn simple_case_arm_carries_its_equality() {
    // A simple `CASE x WHEN a ...` compares x = a per arm, under x's collation.
    let cat = cat_coll();
    let cmp = match projection_of("SELECT CASE v WHEN 'x' THEN 1 END FROM p", &cat) {
        EvalExpr::Case { whens, .. } => whens[0]
            .cmp
            .clone()
            .expect("a simple CASE arm carries its equality"),
        other => panic!("expected Case, got {other:?}"),
    };
    assert_eq!(cmp.source().op, ComparisonOp::Equals);
    assert_eq!(
        cmp.source().collation,
        CompareCollation::from(Collation::Binary)
    );
}

#[test]
fn searched_case_arm_has_no_comparison() {
    // A searched `CASE WHEN <cond> ...` evaluates each WHEN as a truth value.
    let cat = cat_m();
    match projection_of("SELECT CASE WHEN i = 1 THEN 1 END FROM m", &cat) {
        EvalExpr::Case { operand, whens, .. } => {
            assert!(operand.is_none(), "searched CASE has no operand");
            assert!(
                whens[0].cmp.is_none(),
                "searched CASE arm carries no comparison"
            );
        }
        other => panic!("expected Case, got {other:?}"),
    }
}

#[test]
fn nullif_carries_the_left_operands_collation() {
    let cat = cat_coll();
    match projection_of("SELECT nullif(v, 'x') FROM p", &cat) {
        EvalExpr::NullIf { call, .. } => assert_eq!(
            call.source().collation,
            CompareCollation::from(Collation::Binary)
        ),
        other => panic!("expected NullIf, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// Special-form lowering: coalesce / ifnull / nullif / like / glob lower to their
// dedicated IR nodes, never to a generic EvalExpr::Func. A silent fall-through to
// Func would evaluate them by the wrong path, so each is pinned to its IR node.
// ---------------------------------------------------------------------------

#[test]
fn coalesce_lowers_to_a_coalesce_node() {
    let cat = cat_m();
    match projection_of("SELECT coalesce(i, r, 0) FROM m", &cat) {
        EvalExpr::Coalesce(items) => assert_eq!(items.len(), 3),
        other => panic!("expected Coalesce, got {other:?}"),
    }
}

#[test]
fn ifnull_lowers_to_a_two_arg_coalesce() {
    // ifnull(a,b) is exactly coalesce(a,b).
    let cat = cat_m();
    match projection_of("SELECT ifnull(i, r) FROM m", &cat) {
        EvalExpr::Coalesce(items) => assert_eq!(items.len(), 2),
        other => panic!("expected Coalesce, got {other:?}"),
    }
}

#[test]
fn nullif_lowers_to_a_nullif_node_not_a_func() {
    let cat = cat_m();
    assert!(matches!(
        projection_of("SELECT nullif(i, 5) FROM m", &cat),
        EvalExpr::NullIf { .. }
    ));
}

#[test]
fn like_function_form_preserves_subject_and_pattern() {
    let cat = cat_m();
    match projection_of("SELECT like(t, 'abc') FROM m", &cat) {
        EvalExpr::Like {
            kind: LikeKind::Like,
            subject,
            pattern,
            call,
            escape,
            prepared: _,
        } => {
            assert!(!call.source().negated);
            assert!(escape.is_none());
            assert!(
                matches!(subject.as_ref(), EvalExpr::Column(_)),
                "subject is the column t"
            );
            assert!(
                matches!(pattern.as_ref(), EvalExpr::Literal(_)),
                "pattern is the literal"
            );
        }
        other => panic!("expected Like, got {other:?}"),
    }
}

#[test]
fn aliased_expression_takes_the_alias() {
    // An explicit alias overrides the source-text label even for a compound expression.
    let cat = cat_m();
    let plan = plan_sql("SELECT i + 1 AS s FROM m", &cat).unwrap();
    assert_eq!(plan.result_columns, vec!["s".to_string()]);
}

#[test]
fn unaliased_expression_is_named_by_its_source_text() {
    let cat = cat_m();
    // Arithmetic over a column renders back to `i+1`.
    assert_eq!(
        plan_sql("SELECT i + 1 FROM m", &cat)
            .unwrap()
            .result_columns,
        vec!["i+1".to_string()]
    );
    // A constant arithmetic expression renders its operands and operator.
    assert_eq!(
        plan_sql("SELECT 1 + 2 FROM m", &cat)
            .unwrap()
            .result_columns,
        vec!["1+2".to_string()]
    );
    // A text literal keeps its surrounding quotes.
    assert_eq!(
        plan_sql("SELECT 'hi' FROM m", &cat).unwrap().result_columns,
        vec!["'hi'".to_string()]
    );
}

// ---------------------------------------------------------------------------
// Delegation-seam routing. The planner dispatches DML (INSERT / UPDATE / DELETE),
// a compound set operation (UNION / INTERSECT / EXCEPT), and a leading WITH each to
// its OWN compiler module. These tests pin the top-level ROUTING: that a statement
// reaches the RIGHT compiler (not a copy-paste-wrong one) and yields the expected
// top-level plan node. The feature-specific plan shape lives in each module's own
// tests (compile/insert.rs, update.rs, delete.rs, compound.rs); here we assert
// only the routing plus the `mutates` flag.
// ---------------------------------------------------------------------------

#[test]
fn insert_compiles_to_an_insert_node() {
    // INSERT routes QueryPlanner::plan -> compile::compile_insert, which now compiles to a
    // mutating Insert plan (the feature landed). The Insert's internals are covered by
    // compile/insert.rs; here we pin only the routing + that the statement mutates.
    let cat = cat_t();
    let plan = plan_sql("INSERT INTO t VALUES (1, 'x', 'y')", &cat).expect("INSERT compiles");
    assert!(
        matches!(plan.root, PlanNode::Insert(_)),
        "expected an Insert root, got {:?}",
        plan.root
    );
    assert!(plan.mutates, "INSERT is a mutating statement");
}

#[test]
fn single_use_cte_inlines_its_body() {
    let cat = cat_t();
    let plan = plan_sql("WITH x AS (SELECT 1) SELECT * FROM x", &cat).expect("WITH compiles");
    assert_eq!(
        plan.ctes.len(),
        1,
        "the CTE `x` is registered, got {:?}",
        plan.ctes
    );
    let (input, projection) = expect_project(&plan.root);
    assert!(matches!(projection, [EvalExpr::Column(0)]));
    let (leaf, body) = expect_project(input);
    assert!(matches!(leaf, PlanNode::SingleRow));
    assert!(matches!(body, [EvalExpr::Literal(Value::UInt64(1))]));
}

/**
 * Walk a plan tree looking for a `RecursiveScan` leaf. Covers every child-bearing
 * `PlanNode` variant so a step's self-reference cannot hide behind a wrapper the walk
 * forgot (which would be a silent false-negative). DML/DDL/leaf nodes carry no
 * `RecursiveScan`.
 */
fn plan_contains_recursive_scan(node: &PlanNode) -> bool {
    match node {
        PlanNode::RecursiveScan { .. } => true,
        PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. } => plan_contains_recursive_scan(input),
        PlanNode::Aggregate(a) => plan_contains_recursive_scan(&a.input),
        PlanNode::Window(w) => plan_contains_recursive_scan(&w.input),
        PlanNode::Join(j) => {
            plan_contains_recursive_scan(&j.left) || plan_contains_recursive_scan(&j.right)
        }
        PlanNode::SetOp(s) => {
            plan_contains_recursive_scan(&s.left) || plan_contains_recursive_scan(&s.right)
        }
        _ => false,
    }
}

#[test]
fn recursive_cte_builds_a_recursive_plan_whose_step_reads_the_working_table() {
    // A self-referential compound CTE compiles to CtePlan::Recursive; the step's
    // self-reference lowers to a RecursiveScan (the working table), while the seed
    // (initial-select) does not — only the recursive-select may reference the table.
    let cat = cat_t();
    let plan = plan_sql(
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM c WHERE n<3) SELECT n FROM c",
        &cat,
    )
    .expect("recursive WITH compiles");
    assert_eq!(plan.ctes.len(), 1, "one CTE registered");
    match &plan.ctes[0] {
        CtePlan::Recursive {
            name,
            column_count,
            seed,
            step,
            ..
        } => {
            assert_eq!(name, "c");
            assert_eq!(*column_count, 1);
            assert!(
                !plan_contains_recursive_scan(seed),
                "the seed must not reference the working table, got {seed:?}"
            );
            assert!(
                plan_contains_recursive_scan(step),
                "the recursive step must read the working table via RecursiveScan, got {step:?}"
            );
        }
        other => panic!("expected a Recursive CTE, got {other:?}"),
    }
}

#[test]
fn a_recursive_cte_recurses_over_union_all_and_union_distinct() {
    // `UNION DISTINCT` compiles into a deduplicated recursive CTE; other set operators
    // (`EXCEPT`, `INTERSECT`) remain unsupported.
    let cat = cat_t();
    let plan = plan_sql(
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION DISTINCT SELECT n+1 FROM c WHERE n<3) SELECT n FROM c",
        &cat,
    )
    .expect("UNION DISTINCT recursive CTE must plan");
    match plan.ctes.first() {
        Some(CtePlan::Recursive { distinct: true, .. }) => {}
        other => panic!("expected Recursive CTE with distinct=true, got {other:?}"),
    }
    for sql in [
        "WITH RECURSIVE c(n) AS (SELECT 1 EXCEPT SELECT n FROM c) SELECT n FROM c",
        "WITH RECURSIVE c(n) AS (SELECT 1 INTERSECT DISTINCT SELECT n FROM c) SELECT n FROM c",
    ] {
        let err = plan_sql(sql, &cat).unwrap_err();
        assert_eq!(
            err.error_code(),
            ErrorCode::UnsupportedFeature,
            "{sql}: {err:?}"
        );
    }
}

#[test]
fn a_cte_sees_itself_only_under_recursive() {
    // Without RECURSIVE, `c` in its own body names a table, and there is none.
    let cat = cat_t();
    let err = plan_sql(
        "WITH c(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM c WHERE n<3) SELECT n FROM c",
        &cat,
    )
    .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnknownTable, "got {err:?}");
}

#[test]
fn the_recursive_part_is_every_operand_after_the_first() {
    //: `SELECT 1 UNION ALL SELECT 10 UNION ALL step` runs `SELECT 10`
    // in every round; the seed is the first operand alone.
    let cat = cat_t();
    let plan = plan_sql(
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT 10 UNION ALL SELECT n+1 FROM c WHERE n<3) SELECT n FROM c",
        &cat,
    )
    .unwrap();
    match &plan.ctes[0] {
        CtePlan::Recursive { seed, step, .. } => {
            assert!(
                !matches!(seed, PlanNode::SetOp(_)),
                "the seed is one select, got {seed:?}"
            );
            assert!(
                matches!(step, PlanNode::SetOp(_)),
                "the step is the UNION ALL of the rest, got {step:?}"
            );
        }
        other => panic!("expected a Recursive CTE, got {other:?}"),
    }
}

#[test]
fn ordinary_cte_under_recursive_keyword_is_still_materialized() {
    // §2/§5: RECURSIVE does not force recursion. A non-self-referential CTE under
    // WITH RECURSIVE is an ordinary materialized CTE, not a Recursive plan.
    let cat = cat_t();
    let plan = plan_sql("WITH RECURSIVE c(n) AS (SELECT 7) SELECT n FROM c", &cat)
        .expect("WITH RECURSIVE over a non-recursive body compiles");
    assert!(
        matches!(&plan.ctes[0], CtePlan::Materialized { name, .. } if name == "c"),
        "a non-self-referential CTE stays materialized, got {:?}",
        plan.ctes[0]
    );
}

#[test]
fn cte_column_name_list_arity_mismatch_is_a_loud_error() {
    // rejects the arity mismatch rather than silently truncating / padding.
    let cat = cat_t();
    let err = plan_sql("WITH c(a,b) AS (SELECT 1) SELECT * FROM c", &cat).unwrap_err();
    assert_eq!(
        err.error_code(),
        ErrorCode::ColumnCountMismatch,
        "got {err:?}"
    );
    let m = err.message();
    assert!(
        m.contains("values for") && m.contains("columns"),
        "got {m:?}"
    );
}

#[test]
fn recursive_cte_arm_limit_cuts_each_round_inside_the_step() {
    // the LIMIT after the recursive select belongs to it, so the step
    // applies it to the rows of every round. No second CTE wraps the fixpoint, and the
    // CTE name resolves to the fixpoint itself (`CteScan{id:0}`).
    let cat = cat_t();
    let plan = plan_sql(
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM c WHERE n<5 LIMIT 3) \
         SELECT n FROM c",
        &cat,
    )
    .expect("a recursive CTE whose recursive select has a LIMIT compiles");
    assert_eq!(plan.ctes.len(), 1, "only the fixpoint, got {:?}", plan.ctes);
    match &plan.ctes[0] {
        CtePlan::Recursive {
            name, seed, step, ..
        } => {
            assert_eq!(name, "c");
            assert!(
                !matches!(seed, PlanNode::Limit { .. }),
                "the seed has no LIMIT, got {seed:?}"
            );
            match step {
                PlanNode::Limit {
                    input,
                    limit,
                    offset,
                    ..
                } => {
                    assert!(
                        matches!(limit, Some(RowBound::Known(RowCount::Head(3)))),
                        "the step applies the exact LIMIT 3, got {limit:?}"
                    );
                    assert!(offset.is_none(), "no OFFSET in this query");
                    assert!(
                        plan_contains_recursive_scan(input),
                        "the LIMIT cuts the step's rows, got {input:?}"
                    );
                }
                other => panic!("expected the step to be a Limit, got {other:?}"),
            }
        }
        other => panic!("expected a Recursive CTE, got {other:?}"),
    }
    let (input, _e) = expect_project(&plan.root);
    assert!(
        matches!(input, PlanNode::CteScan { id: 0, .. }),
        "the outer FROM c scans the fixpoint (ctes[0]), got {input:?}"
    );
}

#[test]
fn recursive_cte_arm_order_by_with_limit_sorts_each_round() {
    // The ORDER BY and LIMIT of the recursive select sort and cut every round: the step
    // is a Limit over a Sort (under the Project that strips the hidden key `n`), and the
    // Sort keeps only the first 3 rows of the round.
    let cat = cat_t();
    let plan = plan_sql(
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM c WHERE n<5 \
         ORDER BY n DESC LIMIT 3) SELECT n FROM c",
        &cat,
    )
    .expect("ORDER BY with LIMIT on a recursive select compiles");
    match &plan.ctes[0] {
        CtePlan::Recursive {
            step: PlanNode::Limit { input, .. },
            ..
        } => match input.as_ref() {
            PlanNode::Project { input, .. } => match input.as_ref() {
                PlanNode::Sort {
                    input, keys, limit, ..
                } => {
                    assert_eq!(keys.len(), 1);
                    assert!(keys[0].desc, "the round is sorted by n DESC");
                    assert!(
                        limit.is_some(),
                        "the Sort keeps only the rows the LIMIT takes"
                    );
                    assert!(
                        plan_contains_recursive_scan(input),
                        "the Sort reads the round, got {input:?}"
                    );
                }
                other => panic!("expected a Sort under the strip Project, got {other:?}"),
            },
            other => panic!("expected a strip Project under the step's Limit, got {other:?}"),
        },
        other => panic!("expected a Recursive CTE whose step is a Limit, got {other:?}"),
    }
}

#[test]
fn later_cte_sees_earlier_cte_in_the_same_with() {
    // §2: a CTE is visible to the CTEs after it in the same WITH. c2 references c1, so
    // both register and c2's body compiles (a missing c1 would be "Unknown table").
    let cat = cat_t();
    let plan = plan_sql(
        "WITH c1 AS (SELECT 3 AS n), c2 AS (SELECT n+1 AS m FROM c1) SELECT m FROM c2",
        &cat,
    )
    .expect("a later CTE referencing an earlier one compiles");
    assert_eq!(
        plan.ctes.len(),
        2,
        "both CTEs registered, got {:?}",
        plan.ctes
    );
    assert!(
        matches!(&plan.ctes[0], CtePlan::Materialized { name, .. } if name == "c1"),
        "first registered CTE is c1"
    );
    assert!(
        matches!(&plan.ctes[1], CtePlan::Materialized { name, .. } if name == "c2"),
        "second registered CTE is c2"
    );
}

#[test]
fn a_non_cte_name_still_resolves_to_the_catalog() {
    // `lookup_cte` is consulted before the catalog, but only shadows a MATCHING name:
    // with no WITH in scope the check is inert and a plain table reference resolves to the
    // catalog (a SeqScan of `t`). (Scope-leak prevention is covered separately below.)
    let cat = cat_t();
    let plan = plan_sql("SELECT a FROM t", &cat).expect("a plain table query compiles");
    assert!(
        plan.ctes.is_empty(),
        "no WITH -> no CTEs, got {:?}",
        plan.ctes
    );
    let (input, _e) = expect_project(&plan.root);
    assert!(
        matches!(input, PlanNode::SeqScan(_)),
        "FROM t is a base-table SeqScan, got {input:?}"
    );
}

#[test]
fn cte_scope_does_not_leak_into_a_following_statement() {
    // The RAII CteScopeGuard pops a WITH's CTEs when compilation returns, so a CTE from
    // one statement must NOT be visible to the next statement planned on the same thread.
    // (This actually exercises the leak-prevention the guard exists for: if the scope
    // leaked, the second `FROM c` would resolve to a CteScan instead of erroring.)
    let cat = cat_t();
    plan_sql("WITH c(n) AS (SELECT 1) SELECT n FROM c", &cat).expect("the WITH statement compiles");
    let err = plan_sql("SELECT n FROM c", &cat).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnknownTable, "got {err:?}");
    let m = err.message();
    assert!(m.contains('c'), "expected a leaked-scope guard, got {m:?}");
}

#[test]
fn from_subquery_with_leading_with_resolves_its_own_cte() {
    // A WITH-bearing subquery in FROM: `FROM (WITH c AS … SELECT … FROM c) d`. The inner
    // CTE `c` must resolve when the OUTER query computes the subquery's schema (Phase 1),
    // not only during Phase-2 compilation — otherwise `FROM c` is rejected as "no such
    // table" before Phase 2 runs. Both `c` and the derived `d` register as CtePlans.
    let cat = cat_t();
    let plan = plan_sql(
        "SELECT n FROM (WITH c(n) AS (SELECT 2) SELECT n FROM c) d",
        &cat,
    )
    .expect("a WITH-bearing FROM subquery compiles");
    assert_eq!(
        plan.ctes.len(),
        2,
        "inner CTE `c` and derived subquery `d` both register, got {:?}",
        plan.ctes
    );
    let (derived, _) = expect_project(&plan.root);
    let (source, projection) = expect_project(derived);
    assert!(matches!(projection, [EvalExpr::Column(0)]));
    assert!(matches!(
        source,
        PlanNode::CteScan {
            id: 0,
            column_count: 1
        }
    ));
}

#[test]
fn cte_shadows_a_base_table_of_the_same_name() {
    // The inlined input must produce the literal from the CTE that shadows table c.
    let cat = TestCatalog::single(
        coordinator_types::DatabaseId::DEFAULT,
        vec![tdef("c", vec![col("a", INT)])],
    );
    let plan = plan_sql("WITH c(n) AS (SELECT 9) SELECT n FROM c", &cat)
        .expect("a CTE shadowing a base table compiles");
    let (input, _) = expect_project(&plan.root);
    let (leaf, body) = expect_project(input);
    assert!(matches!(leaf, PlanNode::SingleRow));
    assert!(matches!(body, [EvalExpr::Literal(Value::UInt64(9))]));
}

#[test]
fn nested_with_inside_a_cte_body_compiles() {
    // A CTE body may itself carry a leading WITH; `compile_select` re-enters the WITH
    // dispatch for the inner body, extending the scope stack for that body only. The
    // inner `d` is visible to the inner body but not to the outer body.
    let cat = cat_t();
    let plan = plan_sql(
        "WITH outer_cte AS (WITH d(n) AS (SELECT 5) SELECT n FROM d) SELECT n FROM outer_cte",
        &cat,
    )
    .expect("a nested WITH inside a CTE body compiles");
    assert!(
        plan.ctes
            .iter()
            .any(|c| matches!(c, CtePlan::Materialized { name, .. } if name == "outer_cte")),
        "the outer CTE registers, got {:?}",
        plan.ctes
    );
}

#[test]
fn recursive_cte_with_intersect_connector_is_a_loud_error() {
    // a recursive CTE recurses only over UNION ALL. A self-reference
    // under INTERSECT or EXCEPT is rejected rather than run as some other recursion.
    let cat = cat_t();
    let err = plan_sql(
        "WITH RECURSIVE c(n) AS (SELECT 1 INTERSECT ALL SELECT n+1 FROM c) SELECT n FROM c",
        &cat,
    )
    .unwrap_err();
    assert_eq!(
        err.error_code(),
        ErrorCode::UnsupportedFeature,
        "got {err:?}"
    );
    let m = err.message();
    assert!(
        m.contains("UNION ALL") && m.contains("INTERSECT"),
        "got {m:?}"
    );
}

#[test]
fn a_recursive_step_may_read_the_working_table_twice() {
    // the step may name the CTE more than once; every reference reads
    // the rows the previous round produced.
    let cat = cat_t();
    let plan = plan_sql(
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT a.n+1 FROM c a, c b) SELECT n FROM c",
        &cat,
    )
    .expect("a step with two self-references compiles");
    match &plan.ctes[0] {
        CtePlan::Recursive {
            step: PlanNode::Project { input, .. },
            ..
        } => match input.as_ref() {
            PlanNode::Join(j) => assert!(
                plan_contains_recursive_scan(&j.left) && plan_contains_recursive_scan(&j.right),
                "both sides of the join read the working table, got {j:?}"
            ),
            other => panic!("expected the join of the two references, got {other:?}"),
        },
        other => panic!("expected a Recursive CTE over a projection, got {other:?}"),
    }
}

#[test]
fn a_subquery_reading_the_working_table_is_marked() {
    // A subquery in the step that reads the CTE, directly, through a derived table or
    // through a nested subquery, has a different result in every round, so the plan marks
    // it; a subquery over a table only keeps one result for the whole statement.
    let cat = cat_t();
    let step = |cond: &str| {
        format!(
            "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT a FROM t WHERE {cond}) SELECT n FROM c"
        )
    };
    for (cond, expected) in [
        ("a - 1 IN (SELECT n FROM c)", vec![true]),
        ("a - 1 IN (SELECT n FROM (SELECT n FROM c))", vec![true]),
        (
            "a IN (SELECT a FROM t WHERE a - 1 IN (SELECT n FROM c))",
            vec![true, true],
        ),
        ("a = (SELECT max(n) FROM c) + 1", vec![true]),
        ("a IN (SELECT a FROM t) AND a < 3", vec![false]),
    ] {
        let sql = step(cond);
        let plan = plan_sql(&sql, &cat).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let marks: Vec<bool> = plan
            .subqueries
            .iter()
            .map(|s| s.reads_working_table)
            .collect();
        assert_eq!(marks, expected, "{sql}");
    }
}

#[test]
fn union_compiles_to_a_setop_node() {
    // A UNION / INTERSECT / EXCEPT body routes compile_body -> compile::compound::compile_compound,
    // which compiles to a SetOp (internals covered by compile/compound.rs).
    // nothing sorts a compound as a whole, so the SetOp is the root. A compound SELECT is a
    // pure read: no mutation.
    let cat = cat_t();
    let plan = plan_sql("SELECT 1 UNION DISTINCT SELECT 2", &cat).expect("UNION DISTINCT compiles");
    assert!(
        matches!(&plan.root, PlanNode::SetOp(_)),
        "expected a SetOp root, got {:?}",
        plan.root
    );
    assert!(!plan.mutates, "a compound SELECT is a read, not a mutation");
}

#[test]
fn conditional_sum_uses_a_filtered_argument_only_for_zero_else() {
    let non_null_cat = TestCatalog::single(
        coordinator_types::DatabaseId::DEFAULT,
        vec![tdef("t", vec![col("a", "Int64")])],
    );
    let plan = plan_sql(
        "SELECT sum(CASE WHEN a > 0 THEN a ELSE 0 END) FROM t",
        &non_null_cat,
    )
    .expect("conditional sum plans");
    let PlanNode::Project { input, .. } = &plan.root else {
        panic!("expected projection, got {:?}", plan.root)
    };
    let PlanNode::Aggregate(aggregate) = input.as_ref() else {
        panic!("expected aggregate, got {input:?}")
    };
    let call = &aggregate.aggregates[0];
    assert!(matches!(&call.args[0], EvalExpr::Column(0)));
    assert!(call.filter.is_some());
    let direct = plan_sql("SELECT sum(a) FILTER (WHERE a > 0) FROM t", &non_null_cat)
        .expect("direct filtered sum plans");
    let PlanNode::Project {
        input: direct_input,
        ..
    } = &direct.root
    else {
        panic!("expected direct projection")
    };
    let PlanNode::Aggregate(direct_aggregate) = direct_input.as_ref() else {
        panic!("expected direct aggregate")
    };
    assert_eq!(
        call.bound.return_type,
        direct_aggregate.aggregates[0].bound.return_type
    );

    let plan = plan_sql(
        "SELECT sum(CASE WHEN a > 0 THEN a ELSE 1 END) FROM t",
        &non_null_cat,
    )
    .expect("nonzero ELSE keeps its case");
    let PlanNode::Project { input, .. } = &plan.root else {
        panic!("expected projection")
    };
    let PlanNode::Aggregate(aggregate) = input.as_ref() else {
        panic!("expected aggregate")
    };
    assert!(matches!(
        aggregate.aggregates[0].args[0],
        EvalExpr::Case { .. }
    ));
    assert!(aggregate.aggregates[0].filter.is_none());

    // A Nullable THEN branch keeps its CASE so an all-false group yields 0 instead of NULL.
    let nullable_cat = cat_t();
    let nullable_plan = plan_sql(
        "SELECT sum(CASE WHEN a > 0 THEN a ELSE 0 END) FROM t",
        &nullable_cat,
    )
    .expect("nullable conditional sum plans");
    let PlanNode::Project { input, .. } = &nullable_plan.root else {
        panic!("expected projection")
    };
    let PlanNode::Aggregate(aggregate) = input.as_ref() else {
        panic!("expected aggregate")
    };
    assert!(matches!(
        aggregate.aggregates[0].args[0],
        EvalExpr::Case { .. }
    ));
    assert!(aggregate.aggregates[0].filter.is_none());
}

#[test]
fn only_a_single_reference_inlines_an_ordinary_cte() {
    let cat = cat_t();
    let single = plan_sql("WITH c AS (SELECT a FROM t) SELECT sum(a) FROM c", &cat)
        .expect("single CTE plans");
    assert_eq!(cte_scans(&single.root), 0);

    let shared = plan_sql(
        "WITH c AS (SELECT a FROM t) SELECT sum(c1.a) + sum(c2.a) FROM c AS c1, c AS c2",
        &cat,
    )
    .expect("shared CTE plans");
    assert_eq!(cte_scans(&shared.root), 2);
}

fn cte_scans(node: &PlanNode) -> usize {
    match node {
        PlanNode::CteScan { .. } => 1,
        PlanNode::Filter { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => cte_scans(input),
        PlanNode::Aggregate(aggregate) => cte_scans(&aggregate.input),
        PlanNode::Window(window) => cte_scans(&window.input),
        PlanNode::DistinctOn(distinct_on) => cte_scans(&distinct_on.input),
        PlanNode::LimitBy(limit_by) => cte_scans(&limit_by.input),
        PlanNode::Fill(fill) => cte_scans(&fill.input),
        PlanNode::Unpivot(unpivot) => cte_scans(&unpivot.input),
        PlanNode::Join(join) => cte_scans(&join.left) + cte_scans(&join.right),
        PlanNode::LateralJoin(lj) => {
            cte_scans(&lj.left)
                + match &lj.right {
                    crate::LateralRight::Subquery(sub) => cte_scans(sub),
                    crate::LateralRight::TableFunction { .. } => 0,
                }
        }
        PlanNode::SetOp(set) => cte_scans(&set.left) + cte_scans(&set.right),
        PlanNode::Insert(insert) => cte_scans(&insert.source),
        PlanNode::InsertFunction(insert) => cte_scans(&insert.source),
        PlanNode::Update(update) => cte_scans(&update.input),
        PlanNode::Delete(delete) => cte_scans(&delete.input),
        PlanNode::Merge(merge) => cte_scans(&merge.input),
        PlanNode::Explain { probes, .. } => probes.iter().map(cte_scans).sum(),
        PlanNode::ExplainAnalyze(ea) => cte_scans(&ea.inner),
        PlanNode::SeqScan(_)
        | PlanNode::SortingKeyScan(_)
        | PlanNode::SystemTableScan(_)
        | PlanNode::TableFunctionScan(_)
        | PlanNode::Input { .. }
        | PlanNode::InsertedBatch { .. }
        | PlanNode::ExchangeScan { .. }
        | PlanNode::Values { .. }
        | PlanNode::SingleRow
        | PlanNode::RecursiveScan { .. } => 0,
    }
}

fn contains_node(node: &PlanNode, pred: &dyn Fn(&PlanNode) -> bool) -> bool {
    if pred(node) {
        return true;
    }
    match node {
        PlanNode::Filter { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => contains_node(input, pred),
        PlanNode::Aggregate(a) => contains_node(&a.input, pred),
        PlanNode::Window(w) => contains_node(&w.input, pred),
        PlanNode::DistinctOn(d) => contains_node(&d.input, pred),
        PlanNode::LimitBy(lb) => contains_node(&lb.input, pred),
        PlanNode::Fill(fill) => contains_node(&fill.input, pred),
        PlanNode::Unpivot(u) => contains_node(&u.input, pred),
        PlanNode::Join(j) => contains_node(&j.left, pred) || contains_node(&j.right, pred),
        PlanNode::LateralJoin(lj) => {
            contains_node(&lj.left, pred)
                || match &lj.right {
                    crate::LateralRight::Subquery(sub) => contains_node(sub, pred),
                    crate::LateralRight::TableFunction { .. } => false,
                }
        }
        PlanNode::SetOp(s) => contains_node(&s.left, pred) || contains_node(&s.right, pred),
        PlanNode::Insert(i) => contains_node(&i.source, pred),
        PlanNode::InsertFunction(i) => contains_node(&i.source, pred),
        PlanNode::Update(u) => contains_node(&u.input, pred),
        PlanNode::Delete(d) => contains_node(&d.input, pred),
        PlanNode::Merge(m) => contains_node(&m.input, pred),
        PlanNode::Explain { probes, .. } => probes.iter().any(|p| contains_node(p, pred)),
        PlanNode::ExplainAnalyze(ea) => contains_node(&ea.inner, pred),
        PlanNode::SeqScan(_)
        | PlanNode::SortingKeyScan(_)
        | PlanNode::SystemTableScan(_)
        | PlanNode::TableFunctionScan(_)
        | PlanNode::CteScan { .. }
        | PlanNode::Input { .. }
        | PlanNode::InsertedBatch { .. }
        | PlanNode::ExchangeScan { .. }
        | PlanNode::Values { .. }
        | PlanNode::SingleRow
        | PlanNode::RecursiveScan { .. } => false,
    }
}

#[test]
fn qualify_places_filter_immediately_after_window() {
    let cat = cat_t();
    let plan = plan_sql(
        "SELECT a, row_number() OVER (PARTITION BY a ORDER BY b) AS rn FROM t QUALIFY rn = 1",
        &cat,
    )
    .expect("QUALIFY query plans");
    assert!(
        contains_node(&plan.root, &|n| matches!(
            n,
            PlanNode::Filter { input, .. } if matches!(input.as_ref(), PlanNode::Window(_))
        )),
        "expected Filter immediately over Window, got {:?}",
        plan.root
    );
}

#[test]
fn distinct_on_validates_order_by_prefix_and_builds_node() {
    let cat = cat_t();
    let ok = plan_sql(
        "SELECT DISTINCT ON (a) a, b FROM t ORDER BY a, b DESC",
        &cat,
    )
    .expect("DISTINCT ON with matching ORDER BY prefix plans");
    assert!(contains_node(&ok.root, &|n| matches!(
        n,
        PlanNode::DistinctOn(d) if d.sorted && d.keys.len() == 1
    )));

    let err = plan_sql("SELECT DISTINCT ON (a) a, b FROM t ORDER BY b, a", &cat).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::InvalidArgument);

    // Duplicate ORDER BY key in prefix cannot cover a missing DISTINCT ON key.
    let dup_err = plan_sql(
        "SELECT DISTINCT ON (a, b) a, b, c FROM t ORDER BY a, a, c",
        &cat,
    )
    .unwrap_err();
    assert_eq!(dup_err.error_code(), ErrorCode::InvalidArgument);
}

#[test]
fn limit_by_sets_sorted_flag_when_order_by_prefixes_by_keys() {
    let cat = cat_t();
    let sorted_plan = plan_sql("SELECT a, b FROM t ORDER BY a, b LIMIT 2 BY a", &cat)
        .expect("sorted LIMIT BY plans");
    assert!(contains_node(&sorted_plan.root, &|n| matches!(
        n,
        PlanNode::LimitBy(lb) if lb.sorted && lb.keys.len() == 1
    )));

    let unsorted_plan = plan_sql("SELECT a, b FROM t ORDER BY b LIMIT 2 BY a", &cat)
        .expect("unsorted LIMIT BY plans");
    assert!(contains_node(&unsorted_plan.root, &|n| matches!(
        n,
        PlanNode::LimitBy(lb) if !lb.sorted && lb.keys.len() == 1
    )));

    // Duplicate ORDER BY key in prefix does not falsely mark multi-key LIMIT BY as sorted.
    let dup_unsorted = plan_sql(
        "SELECT a, b, c FROM t ORDER BY a, a, c LIMIT 1 BY a, b",
        &cat,
    )
    .expect("duplicate prefix LIMIT BY plans as unsorted");
    assert!(contains_node(&dup_unsorted.root, &|n| matches!(
        n,
        PlanNode::LimitBy(lb) if !lb.sorted && lb.keys.len() == 2
    )));
}

#[test]
fn fetch_with_ties_requires_order_by_and_propagates_tie_keys() {
    let cat = cat_t();
    let err = plan_sql("SELECT a FROM t FETCH FIRST 2 ROWS WITH TIES", &cat).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::InvalidArgument);

    let plan = plan_sql(
        "SELECT a, b FROM t ORDER BY a FETCH FIRST 2 ROWS WITH TIES",
        &cat,
    )
    .expect("WITH TIES plans");
    assert!(contains_node(&plan.root, &|n| matches!(
        n,
        PlanNode::Limit { tie_keys, .. } if tie_keys.len() == 1
    )));
    assert!(contains_node(&plan.root, &|n| matches!(
        n,
        PlanNode::Sort { limit: Some(sl), .. } if sl.with_ties && sl.retain == 2
    )));
}

#[test]
fn star_exclude_and_replace_projections_and_errors() {
    let cat = cat_t();
    let plan = plan_sql("SELECT * EXCLUDE (c) REPLACE (a + 1 AS a) FROM t", &cat)
        .expect("star modifiers plan");
    assert_eq!(plan.result_columns, vec!["a", "b"]);

    let unknown = plan_sql("SELECT * EXCLUDE (nope) FROM t", &cat).unwrap_err();
    assert_eq!(unknown.error_code(), ErrorCode::UnknownColumn);

    let overlap = plan_sql("SELECT * EXCLUDE (a) REPLACE (a + 1 AS a) FROM t", &cat).unwrap_err();
    assert_eq!(overlap.error_code(), ErrorCode::InvalidArgument);

    let empty = plan_sql("SELECT * EXCLUDE (a, b, c) FROM t", &cat).unwrap_err();
    assert_eq!(empty.error_code(), ErrorCode::InvalidArgument);
}

#[test]
fn pivot_and_unpivot_planning() {
    let cat = TestCatalog::single(
        coordinator_types::DatabaseId::DEFAULT,
        vec![tdef(
            "sales",
            vec![col("region", TEXT), col("q1", INT), col("q2", INT)],
        )],
    );
    let pivot = plan_sql(
        "SELECT * FROM sales PIVOT (sum(q1) FOR region IN ('eu' AS eu, 'us' AS us))",
        &cat,
    )
    .expect("PIVOT plans");
    assert_eq!(pivot.result_columns, vec!["q2", "eu", "us"]);

    let unpivot = plan_sql(
        "SELECT * FROM sales UNPIVOT (val FOR quarter IN (q1, q2))",
        &cat,
    )
    .expect("UNPIVOT plans");
    assert_eq!(unpivot.result_columns, vec!["region", "quarter", "val"]);
    assert!(
        unpivot.ctes.iter().any(|c| match c {
            CtePlan::Materialized { body, .. } => matches!(body, PlanNode::Unpivot(_)),
            _ => false,
        }),
        "expected materialized Unpivot node"
    );
}

#[test]
fn sample_on_primary_key_generates_sorting_key_range() {
    use coordinator_catalog::{SampleKey, SortingKey};

    let mut td = tdef("events", vec![col("id", "UInt64"), col("v", INT)]);
    td.storage.sorting_key = Some(SortingKey {
        columns: vec![0],
        primary_len: 1,
    });
    td.storage.sample_key = Some(SampleKey {
        expr: coordinator_sql::Expr::Column {
            schema: None,
            table: None,
            name: "id".to_string(),
        },
        data_type: DataType::UInt64,
        columns: vec![0],
        primary_key_column: Some((0, 0)),
    });
    let cat = TestCatalog::single(coordinator_types::DatabaseId::DEFAULT, vec![td]);

    let plan = plan_sql("SELECT id, v FROM events SAMPLE 0.1", &cat)
        .expect("SAMPLE on SAMPLE BY table plans");
    assert!(
        contains_node(&plan.root, &|n| matches!(
            n,
            PlanNode::SortingKeyScan(scan) if !scan.key.is_empty()
        )),
        "expected SortingKeyScan with primary-key range for SAMPLE, got {:?}",
        plan.root
    );

    // Table without SAMPLE BY fails with UnsupportedFeature.
    let plain_cat = cat_t();
    let err = plan_sql("SELECT a FROM t SAMPLE 0.1", &plain_cat).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnsupportedFeature);
}

#[test]
fn with_fill_builds_fill_node_after_sort_and_disables_sort_limit() {
    let cat = TestCatalog::single(
        coordinator_types::DatabaseId::DEFAULT,
        vec![tdef(
            "ts_data",
            vec![col("g", TEXT), col("ts", INT), col("v", INT)],
        )],
    );
    let plan = plan_sql(
        "SELECT g, ts, v FROM ts_data ORDER BY g ASC, ts ASC WITH FILL FROM 0 TO 10 STEP 2 STALENESS 4 INTERPOLATE (v AS LOCF) LIMIT 5",
        &cat,
    )
    .expect("WITH FILL query plans");

    assert!(
        contains_node(&plan.root, &|n| matches!(
            n,
            PlanNode::Fill(fill)
                if fill.keys.len() == 2
                    && fill.keys[0].fill.is_none()
                    && fill.keys[1].fill.is_some()
                    && matches!(fill.interpolations.as_slice(), [(2, crate::FillInterpolate::Locf)])
        )),
        "expected PlanNode::Fill with partition key + fill key + LOCF, got {:?}",
        plan.root
    );
    // Sort under Fill must not carry a retention bound so Fill sees all sorted rows.
    assert!(
        contains_node(&plan.root, &|n| matches!(
            n,
            PlanNode::Sort { limit: None, .. }
        )),
        "Sort under Fill must disable retention bound"
    );
}

#[test]
fn explain_analyze_plans_select_and_dml_with_mutates_flag_and_estimates() {
    let mut td = tdef("t", vec![col("a", INT), col("b", INT), col("c", INT)]);
    td.storage.capabilities = td
        .storage
        .capabilities
        .with(coordinator_catalog::Capability::LightweightUpdate)
        .with(coordinator_catalog::Capability::LightweightDelete);
    let cat = TestCatalog::single(coordinator_types::DatabaseId::DEFAULT, vec![td]);
    let sel_plan = plan_sql("EXPLAIN ANALYZE SELECT a, b FROM t WHERE a > 5", &cat)
        .expect("EXPLAIN ANALYZE SELECT plans");
    assert!(!sel_plan.mutates);
    assert_eq!(sel_plan.result_columns, vec!["explain"]);
    let PlanNode::ExplainAnalyze(ea) = &sel_plan.root else {
        panic!("expected PlanNode::ExplainAnalyze, got {:?}", sel_plan.root);
    };
    assert!(ea.options.analyze);
    assert_eq!(ea.output_columns, vec!["a", "b"]);
    let mut node_count = 0usize;
    crate::walk_plan_nodes(&ea.inner, &mut |_| node_count += 1);
    assert_eq!(ea.estimated_rows.len(), node_count);

    let ins_plan = plan_sql("EXPLAIN ANALYZE INSERT INTO t VALUES (1, 2, 3)", &cat)
        .expect("EXPLAIN ANALYZE INSERT plans");
    assert!(ins_plan.mutates, "EXPLAIN ANALYZE INSERT must set mutates");
    assert!(matches!(
        &ins_plan.root,
        PlanNode::ExplainAnalyze(ea) if matches!(ea.inner, PlanNode::Insert(_))
    ));

    let del_plan = plan_sql("EXPLAIN ANALYZE DELETE FROM t WHERE a = 1", &cat)
        .expect("EXPLAIN ANALYZE DELETE plans");
    assert!(del_plan.mutates, "EXPLAIN ANALYZE DELETE must set mutates");
    assert!(matches!(
        &del_plan.root,
        PlanNode::ExplainAnalyze(ea) if matches!(ea.inner, PlanNode::Delete(_))
    ));

    let upd_plan = plan_sql("EXPLAIN ANALYZE UPDATE t SET b = 9 WHERE a = 1", &cat)
        .expect("EXPLAIN ANALYZE UPDATE plans");
    assert!(upd_plan.mutates, "EXPLAIN ANALYZE UPDATE must set mutates");
    assert!(matches!(
        &upd_plan.root,
        PlanNode::ExplainAnalyze(ea) if matches!(ea.inner, PlanNode::Update(_))
    ));

    let static_json = plan_sql("EXPLAIN (FORMAT JSON) SELECT a FROM t", &cat)
        .expect("EXPLAIN (FORMAT JSON) plans");
    assert!(!static_json.mutates);
    let PlanNode::Explain { text, format, .. } = &static_json.root else {
        panic!("expected PlanNode::Explain");
    };
    assert_eq!(*format, Some(coordinator_sql::ExplainFormat::Json));
    assert!(text.contains("\"mode\":\"explain\""), "{text}");
    assert!(text.contains("\"output_columns\":[\"a\"]"), "{text}");

    let view_explain = plan_sql("SELECT * FROM (EXPLAIN ANALYZE SELECT a FROM t)", &cat)
        .expect("FROM (EXPLAIN ANALYZE ...) plans");
    assert!(contains_node(&view_explain.root, &|n| matches!(
        n,
        PlanNode::ExplainAnalyze(_)
    )));
}

#[test]
fn dml_statements_enforce_full_rbac_privileges() {
    use crate::{Privilege, SelectAccess, StatementAccess};
    use std::sync::Arc;

    struct GrantSet {
        allow_select: bool,
        allow_insert: bool,
        allow_update: bool,
        allow_delete: bool,
    }
    impl SelectAccess for GrantSet {
        fn table_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
            self.allow_select
        }
        fn dictionary_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
            self.allow_select
        }
        fn statement_allowed(
            &self,
            _user: &str,
            privilege: Privilege,
            _database: &str,
            _object: &str,
        ) -> bool {
            match privilege {
                Privilege::Select => self.allow_select,
                Privilege::Insert => self.allow_insert,
                Privilege::Update => self.allow_update,
                Privilege::Delete => self.allow_delete,
                _ => false,
            }
        }
    }

    let mut td = tdef("t", vec![col("id", "Int64"), col("v", "Int64")]);
    td.storage.capabilities = td
        .storage
        .capabilities
        .with(coordinator_catalog::Capability::LightweightUpdate)
        .with(coordinator_catalog::Capability::LightweightDelete);
    td.storage.relational_constraints = true;
    td.constraints.uniques.push(coordinator_catalog::UniqueDef {
        name: Some("u_id".to_owned()),
        columns: vec![0],
    });
    let cat = TestCatalog::single(coordinator_types::DatabaseId::DEFAULT, vec![td]);

    let plan_as = |sql: &str, grants: GrantSet| -> Result<Plan> {
        let ast = parse(sql)?;
        let stmt = ast.statements.first().expect("one statement");
        let resources = Arc::new(coordinator_functions::TableFunctionBindResources::default());
        let access = StatementAccess::new("bob", &grants);
        QueryPlanner::new().plan_with_access(stmt, &cat, resources, access)
    };

    // INSERT-only user must NOT bypass UPDATE/DELETE/SELECT via ON CONFLICT DO UPDATE, REPLACE, or RETURNING.
    let insert_only = || GrantSet {
        allow_select: false,
        allow_insert: true,
        allow_update: false,
        allow_delete: false,
    };
    assert!(plan_as("INSERT INTO t VALUES (1, 2)", insert_only()).is_ok());
    assert_eq!(
        plan_as("REPLACE INTO t VALUES (1, 2)", insert_only())
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );
    assert_eq!(
        plan_as(
            "INSERT INTO t VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
            insert_only()
        )
        .unwrap_err()
        .error_code(),
        ErrorCode::AccessDenied
    );
    assert_eq!(
        plan_as("INSERT INTO t VALUES (1, 2) RETURNING v", insert_only())
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );

    // INSERT+UPDATE user without SELECT still cannot read existing target rows via ON CONFLICT DO UPDATE.
    let ins_upd_no_sel = || GrantSet {
        allow_select: false,
        allow_insert: true,
        allow_update: true,
        allow_delete: false,
    };
    assert!(
        plan_as(
            "INSERT INTO t VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
            ins_upd_no_sel()
        )
        .is_ok()
    );
    assert_eq!(
        plan_as(
            "INSERT INTO t VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET v = t.v + 1",
            ins_upd_no_sel()
        )
        .unwrap_err()
        .error_code(),
        ErrorCode::AccessDenied
    );

    // Zero-privilege user must NOT run DO-NOTHING MERGE, and INSERT-only user must NOT probe target via MERGE ON.
    let no_grants = GrantSet {
        allow_select: false,
        allow_insert: false,
        allow_update: false,
        allow_delete: false,
    };
    assert_eq!(
        plan_as(
            "MERGE INTO t USING (SELECT 1 AS id) s ON t.id = s.id WHEN MATCHED THEN DO NOTHING",
            no_grants
        )
        .unwrap_err()
        .error_code(),
        ErrorCode::AccessDenied
    );
    assert_eq!(
        plan_as(
            "MERGE INTO t USING (SELECT 1 AS id, 2 AS v) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v)",
            insert_only()
        )
        .unwrap_err()
        .error_code(),
        ErrorCode::AccessDenied
    );

    // UPDATE/DELETE without SELECT may run unconditional writes, but reading target columns requires SELECT.
    let upd_only = || GrantSet {
        allow_select: false,
        allow_insert: false,
        allow_update: true,
        allow_delete: false,
    };
    assert!(plan_as("UPDATE t SET v = 0", upd_only()).is_ok());
    assert_eq!(
        plan_as("UPDATE t SET v = 0 WHERE id = 1", upd_only())
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );
    let del_only = || GrantSet {
        allow_select: false,
        allow_insert: false,
        allow_update: false,
        allow_delete: true,
    };
    assert!(plan_as("DELETE FROM t", del_only()).is_ok());
    assert_eq!(
        plan_as("DELETE FROM t WHERE id = 1", del_only())
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );
}

#[test]
fn with_fill_nullable_from_to_preserves_null_through_cast() {
    let td = tdef("t", vec![col("ts", "Int64"), col("v", "Int64")]);
    let cat = TestCatalog::single(coordinator_types::DatabaseId::DEFAULT, vec![td]);
    let plan = plan_sql(
        "SELECT ts, v FROM t ORDER BY ts WITH FILL FROM CAST(NULL AS Nullable(Int32)) TO CAST(NULL AS Nullable(Int64)) STEP 1",
        &cat,
    )
    .expect("WITH FILL with Nullable FROM/TO must plan cleanly");

    fn find_fill(node: &PlanNode) -> Option<&crate::Fill> {
        match node {
            PlanNode::Fill(f) => Some(f),
            PlanNode::Project { input, .. }
            | PlanNode::Filter { input, .. }
            | PlanNode::Sort { input, .. }
            | PlanNode::Limit { input, .. }
            | PlanNode::Parallel { input } => find_fill(input),
            _ => None,
        }
    }

    let fill = find_fill(&plan.root).expect("PlanNode::Fill must exist");
    let spec = fill.keys[0].fill.as_ref().expect("FillSpec must exist");
    // `FROM CAST(NULL AS Nullable(Int32))` must cast NULL -> NULL cleanly instead of throwing.
    if let Some(EvalExpr::Cast { caster, .. }) = &spec.from {
        assert_eq!(
            caster.cast(Value::Null).unwrap(),
            Value::Null,
            "FROM cast must preserve NULL so it becomes unbounded None at runtime"
        );
    }
    // `TO CAST(NULL AS Nullable(Int64))` already matches `Int64` base type and must preserve NULL.
    if let Some(EvalExpr::Cast { caster, .. }) = &spec.to {
        assert_eq!(
            caster.cast(Value::Null).unwrap(),
            Value::Null,
            "TO cast must preserve NULL so it becomes unbounded None at runtime"
        );
    }
}
