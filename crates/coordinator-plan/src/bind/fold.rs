/*!
 * Constant folding: an operator, a conversion, or a deterministic function applied to
 * values the planner knows is computed once, while the statement is planned, as
 * The engine folds an expression of constants. The expression then binds as its value,
 * a literal, so its value reaches the type rules of the calls around it (the index of
 * `tuple_element(t, to_uint8(2))`, the zone of `to_datetime(x, concat('UT', 'C'))`), a
 * comparison with it can seek an index as a comparison with a literal does, and no row
 * computes it again.
 *
 * A computation that fails fails the statement, even when no row would
 * reach it: `SELECT to_uint8('x') FROM empty` and `SELECT 1 % 0 FROM empty` fail
 * ([`constant_failed`]). The one exception is a branch that a conditional's leading
 * constant conditions skip (`if(1, 1, to_uint8('x'))` is 1): the binder binds it inside
 * [`in_skipped_branch`], its failing computations are left to run per row, and the
 * conditional never runs them.
 *
 * Calls reading session state or the clock are evaluated at execution time.
 * A column default can request an execution-time value through fold_constant.
 */

use std::cell::Cell;

use coordinator_expr::{EvalContext, FnContext, ScalarKernel, SubqueryId, eval};
use coordinator_types::{Error, Result, Value};

use crate::bind::typed::Bound;

thread_local! {
    // No ` * ` gutter: `thread_local!` re-emits this doc as a plain `#[doc]` attribute,
    // and rustdoc strips the gutter only from a block doc comment written on the item
    // itself, so a starred block would render as a bullet list.
    /**
    How many branches that a constant condition skips enclose the expression being
    bound ([`in_skipped_branch`]); `0` outside every such branch.
    */
    static SKIPPED_BRANCHES: Cell<u32> = const { Cell::new(0) };
}

/**
 * Bind, with `bind`, a branch of a conditional that its leading constant conditions
 * skip: the `else` of `if(1, a, b)`, the branches of `CASE WHEN 0 THEN a ELSE b END` but
 * `b`. Inside it a computation of constants that fails does not fail the statement
 * ([`constant_failed`]), as the engine never computes the branch; every other error of
 * binding it (an unknown column, a type error) still does.
 *
 * # Returns
 *
 * What `bind` returns.
 *
 * # Examples
 *
 * ```ignore
 * let otherwise = in_skipped_branch(|| bind_typed(scope, ctx, else_expr))?;
 * ```
 */
pub(crate) fn in_skipped_branch<T>(bind: impl FnOnce() -> T) -> T {
    /** Leaves the branch when dropped, so a panic while binding leaves it too. */
    struct Leave;
    impl Drop for Leave {
        fn drop(&mut self) {
            SKIPPED_BRANCHES.with(|n| n.set(n.get() - 1));
        }
    }
    SKIPPED_BRANCHES.with(|n| n.set(n.get() + 1));
    let _leave = Leave;
    bind()
}

/**
 * The outcome of a computation of constants that failed with `error` while the
 * statement is planned: the statement's error, except inside a branch
 * a constant condition skips ([`in_skipped_branch`]), where the caller compiles the
 * computation to run per row instead and the branch never runs it.
 *
 * # Errors
 *
 * `error`, outside a skipped branch.
 *
 * # Examples
 *
 * ```ignore
 * if let Some(v) = &operand.value {
 *     match call.apply(v) {
 *         Ok(folded) => return Ok(Bound::known(folded, ty)),
 *         Err(e) => constant_failed(e)?,
 *     }
 * }
 * ```
 */
pub(crate) fn constant_failed(error: Error) -> Result<()> {
    if SKIPPED_BRANCHES.with(Cell::get) == 0 {
        Err(error)
    } else {
        Ok(())
    }
}

/**
 * The value of the call of `kernel` over `args` when it can be folded: every argument's
 * value is known and the kernel neither reads state outside its arguments nor marks its
 * result. `None` when it cannot, and the call is compiled to run per row.
 *
 * The caller folds only a call of a deterministic function
 * ([`ScalarFunction::deterministic`](coordinator_expr::ScalarFunction::deterministic));
 * the context here also refuses a kernel that reaches for the clock, the random number
 * generator, or the counters, so a function that misreports itself still runs per row.
 *
 * # Returns
 *
 * The value of the call, of the call's return type, or `None`; also `None` for a call
 * that fails inside a skipped branch ([`constant_failed`]).
 *
 * # Errors
 *
 * The kernel's error for a call that fails, outside a skipped branch: `to_uint8('x')`
 * fails with `CANNOT_PARSE_TEXT`.
 *
 * # Examples
 *
 * ```ignore
 * // `to_uint8(2)`: its argument's value is known, so the call is its value.
 * assert_eq!(fold_call(&*bound.kernel, &[Bound::known(Value::UInt64(2), DataType::UInt8)])?, Some(Value::UInt64(2)));
 * ```
 */
pub(crate) fn fold_call(kernel: &dyn ScalarKernel, args: &[Bound]) -> Result<Option<Value>> {
    let Some(values) = args
        .iter()
        .map(|a| a.value.clone())
        .collect::<Option<Vec<Value>>>()
    else {
        return Ok(None);
    };
    let mut ctx = FoldContext::default();
    let result = kernel.call(&values, &mut ctx);
    // A call that read the clock got a stand-in value, so neither its value nor its
    // error is the call's.
    if ctx.impure.get() {
        return Ok(None);
    }
    match result {
        Ok(value) => Ok(Some(value)),
        Err(e) => constant_failed(e).map(|()| None),
    }
}

/**
 * The value of the bound expression `bound` when it is the same for every row and reads
 * nothing but constants: the value the binder folded it to, or the value computed now
 * for a constant it left to run (a call that fails, a JSON result). `None` for an
 * expression that reads a column, the clock, the random number generator, a counter, or
 * a subquery.
 *
 * Unlike [`fold_call`], an error of the computation is the caller's: it is for a value
 * the caller needs now, such as a column's `DEFAULT`, which every existing row reads.
 *
 * # Returns
 *
 * The value of `bound`, of its type, or `None`.
 *
 * # Errors
 *
 * The error of the computation of a constant expression: `CANNOT_PARSE_TEXT` for
 * `to_uint8('x')`, `ILLEGAL_DIVISION` for `intDiv(1, 0)`, ...
 *
 * # Examples
 *
 * ```ignore
 * // `to_uint8('x')` binds as a call left to run per row; computing it now fails.
 * let bound = bind_typed(&Scope::empty(), &mut ctx, &parse_expr("to_uint8('x')"))?;
 * assert_eq!(fold_constant(&bound).unwrap_err().error_code(), ErrorCode::CannotParseText);
 * ```
 */
pub(crate) fn fold_constant(bound: &Bound) -> Result<Option<Value>> {
    if bound.value.is_some() || !bound.constant {
        return Ok(bound.value.clone());
    }
    let mut ctx = FoldContext::default();
    let value = eval(&bound.expr, &[], &mut ctx);
    // A value that read the clock or a subquery is no constant, and an error it met
    // may be one of the stand-in values the context answered with.
    if ctx.impure.get() {
        return Ok(None);
    }
    value.map(Some)
}

/**
 * The context a folded call or constant runs in. It records whether the computation read
 * anything but constants (`impure`), so
 * [`fold_call`] and [`fold_constant`] can refuse such a computation. The values it
 * answers with are never used: a computation that asks for one is not folded.
 */
#[derive(Debug, Default)]
struct FoldContext {
    /** Whether the computation read the clock, the random number generator, a counter, or a subquery. */
    impure: Cell<bool>,
}

impl FnContext for FoldContext {
    fn current_database(&self) -> &str {
        self.impure.set(true);
        "default"
    }

    fn current_user(&self) -> &str {
        self.impure.set(true);
        "default"
    }

    fn current_roles(&self) -> &[String] {
        self.impure.set(true);
        &[]
    }

    fn server_version(&self) -> &str {
        self.impure.set(true);
        ""
    }

    fn uptime_seconds(&self) -> u64 {
        self.impure.set(true);
        0
    }

    fn host_name(&self) -> &str {
        self.impure.set(true);
        ""
    }

    fn connection_id(&self) -> u128 {
        self.impure.set(true);
        0
    }

    fn now_unix_millis(&self) -> i64 {
        self.impure.set(true);
        0
    }

    fn random_i64(&mut self) -> i64 {
        self.impure.set(true);
        0
    }

    fn fill_random(&mut self, _buf: &mut [u8]) {
        self.impure.set(true);
    }
}

/**
 * A subquery is not computed while folding: each callback marks the computation impure
 * and fails it, and [`fold_constant`] then gives no value rather than this error.
 */
impl EvalContext for FoldContext {
    fn eval_scalar_subquery(&mut self, _id: SubqueryId, _regs: &[Value]) -> Result<Value> {
        Err(self.subquery())
    }

    fn eval_exists(&mut self, _id: SubqueryId, _regs: &[Value]) -> Result<bool> {
        Err(self.subquery())
    }

    fn eval_in_subquery(
        &mut self,
        _id: SubqueryId,
        _probe: &Value,
        _regs: &[Value],
    ) -> Result<Option<bool>> {
        Err(self.subquery())
    }
}

impl FoldContext {
    /** Marks the computation impure; the error a subquery callback fails it with. */
    fn subquery(&self) -> Error {
        self.impure.set(true);
        Error::internal("a subquery is not computed while folding")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_types::{DataType, Result};

    /** A kernel that adds its two `UInt64` arguments. */
    #[derive(Debug)]
    struct Add;

    impl ScalarKernel for Add {
        fn call(&self, args: &[Value], _ctx: &mut dyn FnContext) -> Result<Value> {
            match args {
                [Value::UInt64(a), Value::UInt64(b)] => Ok(Value::UInt64(a + b)),
                _ => Err(coordinator_types::Error::internal("not two UInt64 values")),
            }
        }
    }

    /** A kernel that reads the clock. */
    #[derive(Debug)]
    struct Clock;

    impl ScalarKernel for Clock {
        fn call(&self, _args: &[Value], ctx: &mut dyn FnContext) -> Result<Value> {
            Ok(Value::Int64(ctx.now_unix_millis()))
        }
    }

    fn known(v: u64) -> Bound {
        Bound::known(Value::UInt64(v), DataType::UInt8)
    }

    #[test]
    fn a_call_of_known_values_is_its_value() {
        assert_eq!(
            fold_call(&Add, &[known(1), known(2)]).unwrap(),
            Some(Value::UInt64(3))
        );
        assert_eq!(fold_call(&Clock, &[]).unwrap(), None);
    }

    #[test]
    fn a_call_runs_per_row_when_an_argument_is_unknown() {
        let unknown = Bound::constant(coordinator_expr::EvalExpr::Column(0), DataType::UInt8);
        assert_eq!(fold_call(&Add, &[known(1), unknown]).unwrap(), None);
    }

    #[test]
    fn a_call_that_fails_fails_the_statement_except_in_a_skipped_branch() {
        let text = || Bound::known(Value::string("x"), DataType::String);
        assert!(fold_call(&Add, &[known(1), text()]).is_err());
        assert_eq!(
            in_skipped_branch(|| fold_call(&Add, &[known(1), text()])).unwrap(),
            None
        );
        // Nested branches leave in turn; outside them a failure is an error again.
        in_skipped_branch(|| {
            in_skipped_branch(|| assert!(constant_failed(Error::internal("x")).is_ok()));
            assert!(constant_failed(Error::internal("x")).is_ok());
        });
        assert!(constant_failed(Error::internal("x")).is_err());
    }
}
