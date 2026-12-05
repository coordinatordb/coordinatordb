/*!
 * The evaluator's own rules: evaluation order, three-valued logic, the `IN` probes,
 * `CASE`, and the subquery callbacks. The operator
 * kernels themselves are tested in `coordinator-types` against the reference engine (26.8); these
 * tests plan them the way the binder does and check what the evaluator does with them.
 */

use std::sync::Arc;

use coordinator_types::{
    ArgType, ArithSource, ArithmeticOp, CastMode, Caster, Collation, CompareSource, ComparisonOp,
    DataType, Dispatch, LikeSource, LogicSource, LogicalOp, UnaryOp, UnarySource,
};

use super::*;
use crate::FnContext;
use crate::function::{BoundScalar, ScalarFunction, ScalarKernel};
use crate::ir::{CaseWhen, NowKind, SubqueryId};

/** A stub [`EvalContext`] whose answers are canned per test. */
struct TestCtx {
    now_ms: i64,
    scalar_sub: Value,
    exists: bool,
    in_result: Option<bool>,
    in_row_result: Option<bool>,
    in_probe: Option<Value>,
}

impl Default for TestCtx {
    fn default() -> Self {
        TestCtx {
            now_ms: 1_234_567_890_000, // 2009-02-13 23:31:30 UTC
            scalar_sub: Value::Null,
            exists: false,
            in_result: Some(false),
            in_row_result: Some(false),
            in_probe: None,
        }
    }
}

impl FnContext for TestCtx {
    fn now_unix_millis(&self) -> i64 {
        self.now_ms
    }
    fn random_i64(&mut self) -> i64 {
        4
    }
    fn fill_random(&mut self, buf: &mut [u8]) {
        buf.fill(4);
    }
}

impl EvalContext for TestCtx {
    fn eval_scalar_subquery(&mut self, _id: SubqueryId, _regs: &[Value]) -> Result<Value> {
        Ok(self.scalar_sub.clone())
    }
    fn eval_exists(&mut self, _id: SubqueryId, _regs: &[Value]) -> Result<bool> {
        Ok(self.exists)
    }
    fn eval_in_subquery(
        &mut self,
        _id: SubqueryId,
        probe: &Value,
        _regs: &[Value],
    ) -> Result<Option<bool>> {
        self.in_probe = Some(probe.clone());
        Ok(self.in_result)
    }
    fn eval_in_subquery_row(
        &mut self,
        _id: SubqueryId,
        probe: &[Value],
        _regs: &[Value],
    ) -> Result<Option<bool>> {
        self.in_probe = Some(Value::Tuple(probe.into()));
        Ok(self.in_row_result)
    }
}

fn ty(name: &str) -> DataType {
    DataType::from_name(name).unwrap_or_else(|e| panic!("{name}: {}", e.message()))
}

fn lit(v: Value) -> EvalExpr {
    EvalExpr::Literal(v)
}

fn col(i: usize) -> Box<EvalExpr> {
    Box::new(EvalExpr::Column(i))
}

fn s(text: &str) -> Value {
    Value::string(text)
}

const TRUE: Value = Value::UInt64(1);
const FALSE: Value = Value::UInt64(0);

/** Evaluate `e` on `regs` with a default [`TestCtx`]; panics on error. */
fn run(e: &EvalExpr, regs: &[Value]) -> Value {
    eval(e, regs, &mut TestCtx::default()).unwrap_or_else(|err| panic!("{e:?}: {}", err.message()))
}

/** The comparison kernel the binder plans for two columns of types `a` and `b`. */
fn compare(op: ComparisonOp, a: &str, b: &str) -> Arc<Dispatch<CompareSource>> {
    let (a, b) = (ty(a), ty(b));
    Arc::new(
        CompareSource::dispatch(
            op,
            Collation::Binary,
            ArgType::column(&a),
            ArgType::column(&b),
        )
        .unwrap(),
    )
}

/** `regs[0] op regs[1]` over columns of types `a` and `b`, `IS`-style when `null_safe`. */
fn compare_columns(op: ComparisonOp, null_safe: bool, a: &str, b: &str) -> EvalExpr {
    EvalExpr::Compare {
        op,
        null_safe,
        call: compare(op, a, b),
        left: col(0),
        right: col(1),
    }
}

const TRUTHS: [Option<bool>; 3] = [Some(true), Some(false), None];

#[test]
fn arithmetic_runs_the_planned_kernel() {
    // UInt8 + UInt8 is UInt16 in the engine, so 200 + 100 does not wrap at 255.
    let (a, b) = (ty("Nullable(UInt8)"), ty("UInt8"));
    let call = Arc::new(
        ArithSource::dispatch(ArithmeticOp::Plus, ArgType::column(&a), ArgType::column(&b))
            .unwrap(),
    );
    assert_eq!(call.result_type().to_string(), "Nullable(UInt16)");
    let plus = EvalExpr::Arith {
        op: ArithmeticOp::Plus,
        call,
        left: col(0),
        right: col(1),
    };
    assert_eq!(
        run(&plus, &[Value::UInt64(200), Value::UInt64(100)]),
        Value::UInt64(300)
    );
    assert!(run(&plus, &[Value::Null, Value::UInt64(1)]).is_null());

    // An integer division by zero is the kernel's error, returned unchanged.
    let (a, b) = (ty("Int32"), ty("Int32"));
    let call = Arc::new(
        ArithSource::dispatch(
            ArithmeticOp::Modulo,
            ArgType::column(&a),
            ArgType::column(&b),
        )
        .unwrap(),
    );
    let modulo = EvalExpr::Arith {
        op: ArithmeticOp::Modulo,
        call,
        left: col(0),
        right: col(1),
    };
    let err = eval(
        &modulo,
        &[Value::Int64(7), Value::Int64(0)],
        &mut TestCtx::default(),
    )
    .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::IllegalDivision);

    let a = ty("Int8");
    let call = Arc::new(UnarySource::dispatch(UnaryOp::Negate, ArgType::column(&a)).unwrap());
    let negate = EvalExpr::Unary {
        op: UnaryOp::Negate,
        call,
        operand: col(0),
    };
    assert_eq!(run(&negate, &[Value::Int64(-128)]), Value::Int64(-128)); // Int8 negates to Int8, wrapping
}

#[test]
fn block_unsigned_modulo_matches_constant_divisor_semantics() {
    use coordinator_columns::{Block, BlockSchema, RowSelection};

    let inputs = [0, 1, 2, 17, u64::MAX];
    let block = Block::from_rows(
        Arc::new(BlockSchema::new(vec![DataType::UInt64])),
        inputs
            .into_iter()
            .map(|value| vec![Value::UInt64(value)])
            .collect(),
    )
    .unwrap();
    let (left, right) = (ty("UInt64"), ty("UInt64"));
    for divisor in [1, 2, 3, 17, 100, u64::MAX] {
        let call = Arc::new(
            ArithSource::dispatch(
                ArithmeticOp::Modulo,
                ArgType::column(&left),
                ArgType::constant(&right),
            )
            .unwrap(),
        );
        let result_type = call.result_type().clone();
        let expression = EvalExpr::Arith {
            op: ArithmeticOp::Modulo,
            call,
            left: col(0),
            right: Box::new(lit(Value::UInt64(divisor))),
        };
        for selection in [
            RowSelection::All,
            RowSelection::Range { start: 1, end: 4 },
            RowSelection::indices(vec![0, 3, 4]),
        ] {
            let selected = block.selected(selection).unwrap();
            let expected = (0..selected.rows())
                .map(|row| {
                    Value::UInt64(selected.column(0).unwrap().as_u64(row).unwrap() % divisor)
                })
                .collect::<Vec<_>>();
            let result = crate::eval_block(
                &expression,
                &result_type,
                &selected,
                &mut TestCtx::default(),
            )
            .unwrap();
            let actual = (0..result.len())
                .map(|row| result.value(row).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(actual, expected, "divisor {divisor}");
        }
    }

    let call = Arc::new(
        ArithSource::dispatch(
            ArithmeticOp::Modulo,
            ArgType::column(&left),
            ArgType::constant(&right),
        )
        .unwrap(),
    );
    let result_type = call.result_type().clone();
    let error = crate::eval_block(
        &EvalExpr::Arith {
            op: ArithmeticOp::Modulo,
            call,
            left: col(0),
            right: Box::new(lit(Value::UInt64(0))),
        },
        &result_type,
        &block,
        &mut TestCtx::default(),
    )
    .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::IllegalDivision);
}

#[test]
fn block_float_compare_accepts_exact_integer_constant() {
    use coordinator_columns::{Block, BlockSchema};

    let block = Block::from_rows(
        Arc::new(BlockSchema::new(vec![DataType::Float64])),
        [499_999.5, 500_000.0, 500_000.5]
            .into_iter()
            .map(|value| vec![Value::Float64(value)])
            .collect(),
    )
    .unwrap();
    let (left, right) = (ty("Float64"), ty("UInt64"));
    let call = Arc::new(
        CompareSource::dispatch(
            ComparisonOp::Greater,
            Collation::Binary,
            ArgType::column(&left),
            ArgType::constant(&right),
        )
        .unwrap(),
    );
    let result_type = call.result_type().clone();
    let result = crate::eval_block(
        &EvalExpr::Compare {
            op: ComparisonOp::Greater,
            null_safe: false,
            call,
            left: col(0),
            right: Box::new(lit(Value::UInt64(500_000))),
        },
        &result_type,
        &block,
        &mut TestCtx::default(),
    )
    .unwrap();
    let values = (0..result.len())
        .map(|row| result.value(row).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(values, [FALSE, FALSE, TRUE]);
}

#[test]
fn and_or_follow_three_valued_logic() {
    let and = EvalExpr::And(col(0), col(1));
    let or = EvalExpr::Or(col(0), col(1));
    for a in TRUTHS {
        for b in TRUTHS {
            let regs = [truth_value(a), truth_value(b)];
            assert_eq!(run(&and, &regs), truth_value(and3(a, b)), "{a:?} AND {b:?}");
            assert_eq!(run(&or, &regs), truth_value(or3(a, b)), "{a:?} OR {b:?}");
        }
    }
    // Truth is the engine's: NaN is true, -0.0 false.
    assert_eq!(
        run(&and, &[Value::Float64(f64::NAN), Value::Int64(-3)]),
        TRUE
    );
    assert_eq!(run(&or, &[Value::Float64(-0.0), Value::UInt64(0)]), FALSE);
}

#[test]
fn and_or_stop_at_the_deciding_operand() {
    // The right operand reads a register that does not exist, so evaluating it errors.
    let and = EvalExpr::And(Box::new(lit(FALSE)), col(9));
    assert_eq!(run(&and, &[]), FALSE);
    let or = EvalExpr::Or(Box::new(lit(TRUE)), col(9));
    assert_eq!(run(&or, &[]), TRUE);
    let undecided = EvalExpr::And(Box::new(lit(Value::Null)), col(9));
    assert!(eval(&undecided, &[], &mut TestCtx::default()).is_err());
}

#[test]
fn not_and_xor_run_the_planned_kernel() {
    let a = ty("Nullable(UInt8)");
    let call = Arc::new(LogicSource::dispatch(LogicalOp::Not, &[ArgType::column(&a)]).unwrap());
    let not = EvalExpr::Logic {
        op: LogicalOp::Not,
        call,
        args: vec![EvalExpr::Column(0)],
    };
    assert_eq!(run(&not, &[Value::UInt64(5)]), FALSE);
    assert!(run(&not, &[Value::Null]).is_null());

    let call = Arc::new(
        LogicSource::dispatch(LogicalOp::Xor, &[ArgType::column(&a), ArgType::column(&a)]).unwrap(),
    );
    let xor = EvalExpr::Logic {
        op: LogicalOp::Xor,
        call,
        args: vec![EvalExpr::Column(0), EvalExpr::Column(1)],
    };
    assert_eq!(run(&xor, &[TRUE, FALSE]), TRUE);
    assert!(run(&xor, &[TRUE, Value::Null]).is_null());
}

#[test]
fn a_comparison_is_null_when_an_operand_is() {
    let less = compare_columns(ComparisonOp::Less, false, "Nullable(Int32)", "UInt8");
    assert_eq!(run(&less, &[Value::Int64(-1), Value::UInt64(1)]), TRUE);
    assert!(run(&less, &[Value::Null, Value::UInt64(1)]).is_null());
}

#[test]
fn is_and_is_not_treat_null_as_a_value() {
    let is = compare_columns(
        ComparisonOp::Equals,
        true,
        "Nullable(Int32)",
        "Nullable(Int32)",
    );
    let is_not = compare_columns(
        ComparisonOp::NotEquals,
        true,
        "Nullable(Int32)",
        "Nullable(Int32)",
    );
    let cases = [
        ([Value::Null, Value::Null], true),
        ([Value::Null, Value::Int64(1)], false),
        ([Value::Int64(1), Value::Null], false),
        ([Value::Int64(1), Value::Int64(1)], true),
        ([Value::Int64(1), Value::Int64(2)], false),
    ];
    for (regs, same) in cases {
        assert_eq!(run(&is, &regs), truth_value(Some(same)), "{regs:?} IS");
        assert_eq!(
            run(&is_not, &regs),
            truth_value(Some(!same)),
            "{regs:?} IS NOT"
        );
    }
}

#[test]
fn is_null_and_is_not_null_are_never_null() {
    assert_eq!(run(&EvalExpr::IsNull(col(0)), &[Value::Null]), TRUE);
    assert_eq!(run(&EvalExpr::IsNull(col(0)), &[Value::UInt64(0)]), FALSE);
    assert_eq!(run(&EvalExpr::NotNull(col(0)), &[Value::Null]), FALSE);
    assert_eq!(run(&EvalExpr::NotNull(col(0)), &[s("")]), TRUE);
}

#[test]
fn between_is_inclusive_and_three_valued() {
    let between = |negated| EvalExpr::Between {
        negated,
        subject: col(0),
        low: col(1),
        high: col(2),
        ge: compare(
            ComparisonOp::GreaterOrEquals,
            "Nullable(Int64)",
            "Nullable(Int64)",
        ),
        le: compare(
            ComparisonOp::LessOrEquals,
            "Nullable(Int64)",
            "Nullable(Int64)",
        ),
    };
    let i = Value::Int64;
    assert_eq!(run(&between(false), &[i(1), i(1), i(3)]), TRUE);
    assert_eq!(run(&between(false), &[i(3), i(1), i(3)]), TRUE);
    assert_eq!(run(&between(false), &[i(4), i(1), i(3)]), FALSE);
    assert_eq!(run(&between(true), &[i(4), i(1), i(3)]), TRUE);
    // A NULL bound leaves the result unknown unless the other bound already decides.
    assert!(run(&between(false), &[i(2), Value::Null, i(3)]).is_null());
    assert_eq!(run(&between(false), &[i(4), Value::Null, i(3)]), FALSE);
    assert!(run(&between(true), &[i(2), Value::Null, i(3)]).is_null());
}

/** `regs[0] [NOT] IN (set…, items…)` over `Int32`, the set already sorted and distinct. */
fn in_list(negated: bool, set: &[i64], items: Vec<EvalExpr>) -> EvalExpr {
    let values: Vec<Value> = set.iter().map(|&n| Value::Int64(n)).collect();
    let set = InSet {
        ty: ty("Int32"),
        collation: Collation::Binary,
        values: values.into(),
    };
    EvalExpr::InList {
        return_type: DataType::UInt8.make_nullable(),
        negated,
        subject: col(0),
        set,
        items,
    }
}

#[test]
fn in_list_finds_the_subject_among_the_constants() {
    let e = in_list(false, &[-5, 2, 7, 40], vec![]);
    for (n, want) in [(-5, TRUE), (7, TRUE), (40, TRUE), (3, FALSE), (41, FALSE)] {
        assert_eq!(run(&e, &[Value::Int64(n)]), want, "{n} IN");
    }
    assert_eq!(
        run(&in_list(true, &[-5, 2], vec![]), &[Value::Int64(2)]),
        FALSE
    );
    assert_eq!(run(&in_list(false, &[], vec![]), &[Value::Int64(2)]), FALSE); // `x IN ()`
}

#[test]
fn in_list_is_null_only_for_a_null_subject() {
    // NULL list members match nothing: `1 IN (2, NULL)` is 0 and
    // `1 NOT IN (2, NULL)` is 1, but `NULL IN (1)` is NULL.
    let items = || vec![lit(Value::Null)];
    assert_eq!(
        run(&in_list(false, &[2], items()), &[Value::Int64(1)]),
        FALSE
    );
    assert_eq!(run(&in_list(true, &[2], items()), &[Value::Int64(1)]), TRUE);
    assert!(run(&in_list(false, &[1], items()), &[Value::Null]).is_null());
    assert!(run(&in_list(true, &[1], items()), &[Value::Null]).is_null());
}

#[test]
fn in_list_compares_items_and_stops_at_a_match() {
    // The items after a match are not evaluated: the last one would read a missing register.
    let e = in_list(false, &[], vec![EvalExpr::Column(1), EvalExpr::Column(9)]);
    assert_eq!(run(&e, &[Value::Int64(3), Value::Int64(3)]), TRUE);
    assert!(
        eval(
            &e,
            &[Value::Int64(3), Value::Int64(4)],
            &mut TestCtx::default()
        )
        .is_err()
    );
}

#[test]
fn searched_case_takes_the_first_true_arm() {
    let arm = |when, then| CaseWhen {
        when,
        cmp: None,
        then,
    };
    let e = EvalExpr::Case {
        return_type: DataType::String,
        operand: None,
        whens: vec![
            arm(EvalExpr::Column(0), lit(s("first"))),
            arm(EvalExpr::Column(1), lit(s("second"))),
        ],
        else_expr: Some(Box::new(lit(s("else")))),
    };
    assert_eq!(run(&e, &[TRUE, TRUE]), s("first"));
    // NULL is not true; nor is 0.
    assert_eq!(run(&e, &[Value::Null, Value::UInt64(3)]), s("second"));
    assert_eq!(run(&e, &[FALSE, Value::Null]), s("else"));
}

#[test]
fn simple_case_compares_the_operand_with_each_arm() {
    let equals = compare(ComparisonOp::Equals, "Nullable(Int64)", "Nullable(Int64)");
    let arm = |n: i64, then: &str| CaseWhen {
        when: lit(Value::Int64(n)),
        cmp: Some(equals.clone()),
        then: lit(s(then)),
    };
    let e = EvalExpr::Case {
        return_type: DataType::String.make_nullable(),
        operand: Some(col(0)),
        whens: vec![arm(1, "one"), arm(2, "two")],
        else_expr: None,
    };
    assert_eq!(run(&e, &[Value::Int64(2)]), s("two"));
    assert!(run(&e, &[Value::Int64(3)]).is_null());

    // `CASE NULL WHEN NULL` does not match: the arm is `NULL = NULL`, which is NULL.
    let null_arm = CaseWhen {
        when: lit(Value::Null),
        cmp: Some(equals.clone()),
        then: lit(s("null")),
    };
    let e = EvalExpr::Case {
        return_type: DataType::String,
        operand: Some(col(0)),
        whens: vec![null_arm],
        else_expr: Some(Box::new(lit(s("else")))),
    };
    assert_eq!(run(&e, &[Value::Null]), s("else"));

    // A simple-CASE arm on a CASE without an operand is a malformed plan.
    let orphan = CaseWhen {
        when: lit(Value::Int64(1)),
        cmp: Some(equals),
        then: lit(TRUE),
    };
    let e = EvalExpr::Case {
        return_type: DataType::UInt8.make_nullable(),
        operand: None,
        whens: vec![orphan],
        else_expr: None,
    };
    let err = eval(&e, &[], &mut TestCtx::default()).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::InternalError);
}

#[test]
fn block_case_preserves_first_match_null_and_else() {
    use coordinator_columns::{Block, BlockSchema};

    let block = Block::from_rows(
        Arc::new(BlockSchema::new(vec![DataType::UInt8.make_nullable()])),
        vec![vec![TRUE], vec![FALSE], vec![Value::Null], vec![TRUE]],
    )
    .unwrap();
    let e = EvalExpr::Case {
        return_type: DataType::String,
        operand: None,
        whens: vec![CaseWhen {
            when: EvalExpr::Column(0),
            cmp: None,
            then: lit(s("matched")),
        }],
        else_expr: Some(Box::new(lit(s("other")))),
    };
    let result = crate::eval_block(&e, &DataType::String, &block, &mut TestCtx::default()).unwrap();
    let values = (0..result.len())
        .map(|row| result.value(row).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(values, [s("matched"), s("other"), s("other"), s("matched")]);
}

#[test]
fn block_scalar_subquery_becomes_a_constant_column() {
    use coordinator_columns::{Block, BlockSchema};

    let block = Block::from_rows(
        Arc::new(BlockSchema::new(vec![DataType::Int64])),
        vec![vec![Value::Int64(1)], vec![Value::Int64(2)]],
    )
    .unwrap();
    let mut ctx = TestCtx {
        scalar_sub: Value::Int64(42),
        ..TestCtx::default()
    };
    let result = crate::eval_block(
        &EvalExpr::ScalarSubquery(0),
        &DataType::Int64,
        &block,
        &mut ctx,
    )
    .unwrap();
    assert_eq!(result.len(), 2);
    assert_eq!(result.value(0).unwrap(), Value::Int64(42));
    assert_eq!(result.value(1).unwrap(), Value::Int64(42));
}

#[test]
fn coalesce_takes_the_first_value_that_is_not_null() {
    let e = EvalExpr::Coalesce(vec![
        EvalExpr::Column(0),
        EvalExpr::Column(1),
        EvalExpr::Column(9),
    ]);
    assert_eq!(run(&e, &[Value::Null, Value::Int64(4)]), Value::Int64(4)); // stops before col 9
    assert!(run(&EvalExpr::Coalesce(vec![lit(Value::Null)]), &[]).is_null());
}

#[test]
fn nullif_is_null_when_its_operands_are_equal() {
    let e = EvalExpr::NullIf {
        left: col(0),
        right: col(1),
        call: compare(ComparisonOp::Equals, "Int64", "Int64"),
    };
    assert!(run(&e, &[Value::Int64(3), Value::Int64(3)]).is_null());
    assert_eq!(
        run(&e, &[Value::Int64(3), Value::Int64(4)]),
        Value::Int64(3)
    );
}

#[test]
fn cast_runs_the_planned_caster() {
    let to = ty("Int32");
    let strict = Arc::new(Caster::new(&DataType::String, &to, CastMode::Cast).unwrap());
    let e = EvalExpr::Cast {
        caster: strict,
        operand: col(0),
    };
    assert_eq!(run(&e, &[s("-12")]), Value::Int64(-12));
    let err = eval(&e, &[s("x")], &mut TestCtx::default()).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::CannotParseText);

    let or_null = Arc::new(Caster::new(&DataType::String, &to, CastMode::OrNull).unwrap());
    assert!(
        run(
            &EvalExpr::Cast {
                caster: or_null,
                operand: col(0)
            },
            &[s("x")]
        )
        .is_null()
    );
}

#[test]
fn concat_joins_bytes() {
    let e = EvalExpr::Concat {
        left: col(0),
        right: col(1),
    };
    assert_eq!(
        run(&e, &[s("ab"), Value::string([0xff, 0])]),
        Value::string([b'a', b'b', 0xff, 0])
    );
    assert!(run(&e, &[s("ab"), Value::Null]).is_null());
}

/** A pattern match over `Nullable(String)` operands, with optional negation and escape. */
fn like(kind: LikeKind, negated: bool, escape: bool) -> EvalExpr {
    like_over("Nullable(String)", kind, negated, escape)
}

/** A pattern match with a subject of type `subject`. */
fn like_over(subject: &str, kind: LikeKind, negated: bool, escape: bool) -> EvalExpr {
    let (subject, pattern) = (
        DataType::from_name(subject).unwrap(),
        DataType::from_name("Nullable(String)").unwrap(),
    );
    let call = Arc::new(
        LikeSource::dispatch(
            negated,
            ArgType::column(&subject),
            ArgType::column(&pattern),
        )
        .unwrap(),
    );
    EvalExpr::Like {
        prepared: None,
        call,
        kind,
        subject: col(0),
        pattern: col(1),
        escape: escape.then(|| col(2)),
    }
}

#[test]
fn like_and_glob_match_the_string_bytes() {
    assert_eq!(
        run(&like(LikeKind::Like, false, false), &[s("Hello"), s("h%O")]),
        FALSE
    ); // LIKE ignores ASCII case
    assert_eq!(
        run(&like(LikeKind::Like, true, false), &[s("Hello"), s("h_")]),
        TRUE
    );
    assert!(run(&like(LikeKind::Like, false, false), &[Value::Null, s("%")]).is_null());
    // Bytes that are not UTF-8 are one character each.
    assert_eq!(
        run(
            &like(LikeKind::Like, false, false),
            &[Value::string([b'a', 0xff]), s("a_")]
        ),
        TRUE
    );
}

#[test]
fn like_reads_the_text_of_enum_variant_and_dynamic_subjects() {
    // An Enum is matched by its element name.
    let e = like_over("Enum8('red' = 1, 'blue' = 2)", LikeKind::Like, false, false);
    assert_eq!(run(&e, &[Value::Int64(2), s("b%")]), TRUE);
    // A Variant value by the string member it holds; a row of another member fails.
    let v = like_over("Variant(String, UInt8)", LikeKind::Like, false, false);
    assert_eq!(
        run(&v, &[Value::Variant(Box::new((0, s("ab")))), s("a%")]),
        TRUE
    );
    let err = eval(
        &v,
        &[Value::Variant(Box::new((1, Value::UInt64(5)))), s("a%")],
        &mut TestCtx::default(),
    )
    .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::IllegalTypeOfArgument);
    // A Dynamic value by the string it holds, here under NOT LIKE.
    let d = like_over("Dynamic", LikeKind::Like, true, false);
    let held = |v: Value| Value::Dynamic(Box::new((DataType::String, v)));
    assert_eq!(run(&d, &[held(s("704-1")), s("704-%")]), FALSE);
    assert_eq!(run(&d, &[held(s("212-1")), s("704-%")]), TRUE);
}

#[test]
fn like_escape_is_one_character() {
    let e = like(LikeKind::Like, false, true);
    assert_eq!(run(&e, &[s("10%"), s("10!%"), s("!")]), TRUE);
    assert_eq!(run(&e, &[s("100"), s("10!%"), s("!")]), FALSE);
    assert!(run(&e, &[s("10%"), s("10!%"), Value::Null]).is_null());
    for bad in ["", "!!"] {
        let err = eval(&e, &[s("a"), s("a"), s(bad)], &mut TestCtx::default()).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InvalidArgument, "{bad:?}");
    }
}

#[test]
fn constructors_build_composite_values() {
    let array = EvalExpr::Array(vec![EvalExpr::Column(0), lit(Value::Null)]);
    assert_eq!(
        run(&array, &[Value::UInt64(1)]),
        Value::Array(vec![Value::UInt64(1), Value::Null].into())
    );
    let tuple = EvalExpr::Tuple(vec![lit(s("a")), EvalExpr::Column(0)]);
    assert_eq!(
        run(&tuple, &[Value::Int64(2)]),
        Value::Tuple(vec![s("a"), Value::Int64(2)].into())
    );
    let map = EvalExpr::Map(vec![(lit(s("k")), EvalExpr::Column(0))]);
    assert_eq!(
        run(&map, &[Value::UInt64(3)]),
        Value::Map(vec![(s("k"), Value::UInt64(3))].into())
    );
}

#[test]
fn columns_read_registers() {
    assert_eq!(
        run(&EvalExpr::Column(1), &[Value::UInt64(1), s("b")]),
        s("b")
    );
    let err = eval(
        &EvalExpr::Column(2),
        &[Value::UInt64(1)],
        &mut TestCtx::default(),
    )
    .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::InternalError);
}

#[test]
fn now_reads_the_context_clock() {
    assert_eq!(
        run(&EvalExpr::Now(NowKind::Timestamp), &[]),
        Value::UInt64(1_234_567_890)
    );
    assert_eq!(
        run(&EvalExpr::Now(NowKind::Date), &[]),
        Value::UInt64(14_288)
    ); // 2009-02-13
    assert_eq!(
        run(&EvalExpr::Now(NowKind::Time), &[]),
        Value::Int64(84_690)
    ); // 23:31:30
}

/** A stub function: its argument's length plus the clock's seconds, setting subtype 7 on its result. */
#[derive(Debug)]
struct Stamp;

impl ScalarFunction for Stamp {
    fn bind(
        &self,
        _name: &str,
        _args: &[ArgType<'_>],
        _collation: Collation,
    ) -> Result<BoundScalar> {
        Ok(BoundScalar {
            return_type: DataType::UInt64,
            kernel: Arc::new(Stamp),
        })
    }
}

impl ScalarKernel for Stamp {
    fn call(&self, args: &[Value], ctx: &mut dyn FnContext) -> Result<Value> {
        let len = args
            .first()
            .and_then(Value::as_bytes)
            .map_or(0, <[u8]>::len) as u64;
        // Echo the argument subtypes into the result so a test can see what was published.
        Ok(Value::UInt64(len + ctx.now_unix_millis() as u64 / 1_000))
    }
}

fn stamp(args: Vec<EvalExpr>) -> EvalExpr {
    let bound = Stamp.bind("stamp", &[], Collation::Binary).unwrap();
    EvalExpr::Func {
        func: Arc::new(Stamp),
        kernel: bound.kernel,
        args,
    }
}

#[test]
fn a_function_call_runs_its_bound_kernel_with_the_context() {
    let e = stamp(vec![EvalExpr::Column(0)]);
    assert_eq!(run(&e, &[s("abc")]), Value::UInt64(1_234_567_893));
}

#[test]
fn subqueries_answer_through_the_context() {
    let mut ctx = TestCtx {
        exists: true,
        scalar_sub: Value::Int64(42),
        ..TestCtx::default()
    };
    assert_eq!(
        eval(
            &EvalExpr::Exists {
                negated: false,
                id: 0
            },
            &[],
            &mut ctx
        )
        .unwrap(),
        TRUE
    );
    assert_eq!(
        eval(
            &EvalExpr::Exists {
                negated: true,
                id: 0
            },
            &[],
            &mut ctx
        )
        .unwrap(),
        FALSE
    );
    assert_eq!(
        eval(&EvalExpr::ScalarSubquery(0), &[], &mut ctx).unwrap(),
        Value::Int64(42)
    );
}

#[test]
fn in_subquery_negates_a_known_answer_and_keeps_null() {
    let in_sub = |negated| EvalExpr::InSubquery {
        negated,
        subject: col(0),
        id: 0,
    };
    let in_row = |negated| EvalExpr::InSubqueryRow {
        negated,
        subjects: vec![EvalExpr::Column(0), lit(s("x"))],
        id: 0,
    };
    for answer in TRUTHS {
        let mut ctx = TestCtx {
            in_result: answer,
            in_row_result: answer,
            ..TestCtx::default()
        };
        let regs = [Value::Int64(5)];
        assert_eq!(
            eval(&in_sub(false), &regs, &mut ctx).unwrap(),
            truth_value(answer)
        );
        assert_eq!(ctx.in_probe, Some(Value::Int64(5)));
        assert_eq!(
            eval(&in_sub(true), &regs, &mut ctx).unwrap(),
            truth_value(answer.map(|b| !b))
        );
        assert_eq!(
            eval(&in_row(false), &regs, &mut ctx).unwrap(),
            truth_value(answer)
        );
        assert_eq!(
            ctx.in_probe,
            Some(Value::Tuple(vec![Value::Int64(5), s("x")].into()))
        );
        assert_eq!(
            eval(&in_row(true), &regs, &mut ctx).unwrap(),
            truth_value(answer.map(|b| !b))
        );
    }
}

#[test]
fn a_context_without_row_subqueries_refuses_a_row_probe() {
    /** A context that keeps every default trait method. */
    struct Bare;
    impl FnContext for Bare {
        fn now_unix_millis(&self) -> i64 {
            0
        }
        fn random_i64(&mut self) -> i64 {
            0
        }
        fn fill_random(&mut self, _buf: &mut [u8]) {}
    }
    impl EvalContext for Bare {
        fn eval_scalar_subquery(&mut self, _id: SubqueryId, _regs: &[Value]) -> Result<Value> {
            Err(Error::internal("no subqueries"))
        }
        fn eval_exists(&mut self, _id: SubqueryId, _regs: &[Value]) -> Result<bool> {
            Err(Error::internal("no subqueries"))
        }
        fn eval_in_subquery(
            &mut self,
            _id: SubqueryId,
            _probe: &Value,
            _regs: &[Value],
        ) -> Result<Option<bool>> {
            Err(Error::internal("no subqueries"))
        }
    }
    let e = EvalExpr::InSubqueryRow {
        negated: false,
        subjects: vec![lit(TRUE)],
        id: 0,
    };
    assert_eq!(
        eval(&e, &[], &mut Bare).unwrap_err().error_code(),
        ErrorCode::InternalError
    );
}
