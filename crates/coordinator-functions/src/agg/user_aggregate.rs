/*!
 * Execution kernel and accumulator for SQL user-defined aggregate functions (UDAFs):
 *
 * ```sql
 * CREATE [OR REPLACE] [TEMPORARY] FUNCTION name(arg T, ...)
 * RETURNS R
 * AGGREGATE (
 *     INIT = <init_expr>,
 *     STEP = <step_expr>,
 *     MERGE = <merge_expr>
 *     [, FINALIZE = <finalize_expr>]
 * )
 * ```
 *
 * Evaluates pre-bound [`EvalExpr`] trees over a typed accumulator state [`Value`],
 * supports parallel partial-state merging (`merges_in_any_order = true`), and
 * serializes/deserializes states through `coordinator_fileformat::value_codec`
 * for external spill and multi-threaded merges.
 */

use std::sync::Arc;

use coordinator_expr::{
    AggregateAccumulator, AggregateFunction, AggregateKernel, BoundAggregate, EvalContext,
    EvalExpr, FnContext, SubqueryId, eval,
};
use coordinator_types::{Collation, DataType, Error, ErrorCode, Result, Value, value_bytes};

/** Pre-bound specification shared across all groups and worker threads of one SQL UDAF call. */
#[derive(Debug)]
pub struct SqlUserAggregateSpec {
    /** Exact user-defined aggregate function name (for diagnostics). */
    pub name: String,
    /** Inferred/converged state data type shared by `INIT`, `STEP`, `MERGE`, and `FINALIZE`. */
    pub state_type: DataType,
    /** Declared return data type (`RETURNS R`). */
    pub return_type: DataType,
    /** Pre-evaluated constant initial state value from `INIT`. */
    pub init_value: Value,
    /** Bound transition expression: `Column(0)` is state, `Column(1..=argc)` are arguments. */
    pub step_expr: EvalExpr,
    /** Bound parallel merge expression: `Column(0)` is left state, `Column(1)` is right state. */
    pub merge_expr: EvalExpr,
    /** Bound finalization expression: `Column(0)` is final state; evaluates to `return_type`. */
    pub finalize_expr: EvalExpr,
    /** Per-argument NULL-skip mask (`true` when the declared parameter type is non-Nullable). */
    pub skip_null_mask: Vec<bool>,
}

/** [`AggregateFunction`] wrapper for a bound SQL user-defined aggregate function. */
#[derive(Debug)]
pub struct SqlUserAggregateFunction {
    kernel: Arc<SqlUserAggregateKernel>,
}

impl SqlUserAggregateFunction {
    /** Construct an [`AggregateFunction`] and its [`SqlUserAggregateKernel`] from a bound spec. */
    #[allow(clippy::new_ret_no_self)]
    pub fn new(spec: SqlUserAggregateSpec) -> (Arc<dyn AggregateFunction>, BoundAggregate) {
        let return_type = spec.return_type.clone();
        let kernel = Arc::new(SqlUserAggregateKernel {
            spec: Arc::new(spec),
        });
        let bound = BoundAggregate {
            return_type,
            kernel: Arc::clone(&kernel) as Arc<dyn AggregateKernel>,
        };
        let func = Arc::new(Self { kernel }) as Arc<dyn AggregateFunction>;
        (func, bound)
    }
}

impl AggregateFunction for SqlUserAggregateFunction {
    fn bind(
        &self,
        _name: &str,
        _args: &[DataType],
        _collation: Collation,
    ) -> Result<BoundAggregate> {
        Ok(BoundAggregate {
            return_type: self.kernel.spec.return_type.clone(),
            kernel: Arc::clone(&self.kernel) as Arc<dyn AggregateKernel>,
        })
    }

    fn merges_in_any_order(&self, _args: &[DataType], _collation: Collation) -> bool {
        true
    }
}

/** [`AggregateKernel`] factory creating per-group [`SqlUserAggregateAccumulator`] instances. */
#[derive(Debug)]
pub struct SqlUserAggregateKernel {
    spec: Arc<SqlUserAggregateSpec>,
}

impl AggregateKernel for SqlUserAggregateKernel {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        let cap = 1 + self.spec.skip_null_mask.len();
        Box::new(SqlUserAggregateAccumulator {
            state: self.spec.init_value.clone(),
            spec: Arc::clone(&self.spec),
            regs: Vec::with_capacity(cap),
        })
    }
}

/** Per-group mutable state for a SQL user-defined aggregate function. */
struct SqlUserAggregateAccumulator {
    state: Value,
    spec: Arc<SqlUserAggregateSpec>,
    /** Reused register buffer `[state, arg0, arg1, ...]` to avoid per-row heap allocations. */
    regs: Vec<Value>,
}

impl AggregateAccumulator for SqlUserAggregateAccumulator {
    fn merge_local(&mut self, other: &mut dyn AggregateAccumulator) -> bool {
        let Some(other) =
            (other as &mut dyn std::any::Any).downcast_mut::<SqlUserAggregateAccumulator>()
        else {
            return false;
        };
        if !Arc::ptr_eq(&self.spec, &other.spec) {
            return false;
        }
        let regs = [self.state.clone(), other.state.clone()];
        let mut ctx = PureMergeContext;
        match eval(&self.spec.merge_expr, &regs, &mut ctx) {
            Ok(merged) => {
                self.state = merged;
                true
            }
            Err(_) => false,
        }
    }

    fn step(&mut self, args: &[Value], ctx: &mut dyn FnContext) -> Result<()> {
        for (skip, arg) in self.spec.skip_null_mask.iter().zip(args) {
            if *skip && arg.is_null() {
                return Ok(());
            }
        }
        self.regs.clear();
        self.regs
            .push(std::mem::replace(&mut self.state, Value::Null));
        self.regs.extend(args.iter().cloned());
        let mut eval_ctx = FnEvalAdapter(ctx);
        let next = eval(&self.spec.step_expr, &self.regs, &mut eval_ctx)?;
        self.state = next;
        Ok(())
    }

    fn finalize(&mut self, ctx: &mut dyn FnContext) -> Result<Value> {
        let regs = [self.state.clone()];
        let mut eval_ctx = FnEvalAdapter(ctx);
        eval(&self.spec.finalize_expr, &regs, &mut eval_ctx)
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        coordinator_fileformat::value_codec::write_value(&self.spec.state_type, &self.state, out)
            .map_err(|err| {
                Error::new(
                    ErrorCode::FormatError,
                    format!(
                        "failed to serialize state for aggregate {}: {}",
                        self.spec.name,
                        err.message()
                    ),
                )
            })
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let other_state =
            coordinator_fileformat::value_codec::read_value(&self.spec.state_type, input).map_err(
                |err| {
                    Error::new(
                        ErrorCode::FormatError,
                        format!(
                            "failed to deserialize state for aggregate {}: {}",
                            self.spec.name,
                            err.message()
                        ),
                    )
                },
            )?;
        let regs = [std::mem::replace(&mut self.state, Value::Null), other_state];
        let mut ctx = PureMergeContext;
        self.state = eval(&self.spec.merge_expr, &regs, &mut ctx)?;
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        value_bytes(&self.state) + self.regs.capacity() * std::mem::size_of::<Value>()
    }
}

/** Adapter forwarding [`FnContext`] into [`EvalContext`] for scalar UDAF expressions. */
struct FnEvalAdapter<'a>(&'a mut dyn FnContext);

impl FnContext for FnEvalAdapter<'_> {
    fn current_database(&self) -> &str {
        self.0.current_database()
    }

    fn current_user(&self) -> &str {
        self.0.current_user()
    }

    fn current_roles(&self) -> &[String] {
        self.0.current_roles()
    }

    fn server_version(&self) -> &str {
        self.0.server_version()
    }

    fn uptime_seconds(&self) -> u64 {
        self.0.uptime_seconds()
    }

    fn host_name(&self) -> &str {
        self.0.host_name()
    }

    fn connection_id(&self) -> u128 {
        self.0.connection_id()
    }

    fn now_unix_millis(&self) -> i64 {
        self.0.now_unix_millis()
    }

    fn now_unix_nanos(&self) -> i128 {
        self.0.now_unix_nanos()
    }

    fn random_i64(&mut self) -> i64 {
        self.0.random_i64()
    }

    fn fill_random(&mut self, buf: &mut [u8]) {
        self.0.fill_random(buf)
    }

    fn sequence_nextval(&mut self, name: &str) -> Result<Value> {
        self.0.sequence_nextval(name)
    }

    fn sequence_currval(&self, name: &str) -> Result<Value> {
        self.0.sequence_currval(name)
    }

    fn sequence_lastval(&self) -> Result<Value> {
        self.0.sequence_lastval()
    }

    fn sequence_setval(&mut self, name: &str, value: i128, is_called: bool) -> Result<Value> {
        self.0.sequence_setval(name, value, is_called)
    }
}

impl EvalContext for FnEvalAdapter<'_> {
    fn eval_scalar_subquery(&mut self, _id: SubqueryId, _regs: &[Value]) -> Result<Value> {
        Err(Error::internal(
            "subqueries are not allowed in SQL user-defined aggregate functions",
        ))
    }

    fn eval_exists(&mut self, _id: SubqueryId, _regs: &[Value]) -> Result<bool> {
        Err(Error::internal(
            "subqueries are not allowed in SQL user-defined aggregate functions",
        ))
    }

    fn eval_in_subquery(
        &mut self,
        _id: SubqueryId,
        _probe: &Value,
        _regs: &[Value],
    ) -> Result<Option<bool>> {
        Err(Error::internal(
            "subqueries are not allowed in SQL user-defined aggregate functions",
        ))
    }
}

/** Pure deterministic evaluation context used during parallel `MERGE` and spill recovery. */
struct PureMergeContext;

impl FnContext for PureMergeContext {
    fn now_unix_millis(&self) -> i64 {
        0
    }

    fn random_i64(&mut self) -> i64 {
        0
    }

    fn fill_random(&mut self, buf: &mut [u8]) {
        buf.fill(0);
    }
}

impl EvalContext for PureMergeContext {
    fn eval_scalar_subquery(&mut self, _id: SubqueryId, _regs: &[Value]) -> Result<Value> {
        Err(Error::internal(
            "subqueries are not allowed in SQL user-defined aggregate MERGE",
        ))
    }

    fn eval_exists(&mut self, _id: SubqueryId, _regs: &[Value]) -> Result<bool> {
        Err(Error::internal(
            "subqueries are not allowed in SQL user-defined aggregate MERGE",
        ))
    }

    fn eval_in_subquery(
        &mut self,
        _id: SubqueryId,
        _probe: &Value,
        _regs: &[Value],
    ) -> Result<Option<bool>> {
        Err(Error::internal(
            "subqueries are not allowed in SQL user-defined aggregate MERGE",
        ))
    }
}
