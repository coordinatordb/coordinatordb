/*!
 * The evaluation context: the narrow seams the evaluator reaches out through for
 * everything it cannot compute from the row alone.
 *
 * Two traits, split by who needs what. [`FnContext`] is the smaller surface a
 * *scalar/aggregate function* is handed: the current database, clock, and RNG.
 * [`EvalContext`] is the superset the *expression evaluator* needs, adding subquery
 * callbacks. Keeping them separate means
 * a function implementation cannot reach the subquery machinery, and the executor
 * can hand a function the smaller capability by upcasting.
 */

use coordinator_columns::Column;
use coordinator_types::{Result, Value};

use crate::ir::SubqueryId;

/**
 * The capabilities a function may use while running: the current database, wall
 * clock, and connection RNG. Deliberately small so a function cannot see the
 * subquery machinery.
 */
pub trait FnContext {
    /** The database selected by the session that evaluates this statement. */
    fn current_database(&self) -> &str {
        "default"
    }

    /** The authenticated user of the session that evaluates this statement. */
    fn current_user(&self) -> &str {
        "default"
    }

    /** The active roles currently enabled for the session that evaluates this statement. */
    fn current_roles(&self) -> &[String] {
        &[]
    }

    /** The running CoordinatorDB release version string. */
    fn server_version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }

    /** Whole seconds elapsed since the server (or engine instance) started, captured per statement. */
    fn uptime_seconds(&self) -> u64 {
        0
    }

    /** The operating-system hostname of the node executing this statement. */
    fn host_name(&self) -> &str {
        ""
    }

    /** Unique UUIDv4 identifier of the active client connection or embedded session. */
    fn connection_id(&self) -> u128 {
        0
    }

    /**
     * Current wall-clock time as Unix milliseconds (UTC), for `CURRENT_*` and the
     * date/time functions.
     */
    fn now_unix_millis(&self) -> i64;

    /** Current statement wall-clock time as Unix nanoseconds (UTC). */
    fn now_unix_nanos(&self) -> i128 {
        i128::from(self.now_unix_millis()) * 1_000_000
    }

    /** Draw a pseudo-random `i64` from the connection's RNG. */
    fn random_i64(&mut self) -> i64;
    /** Fill `buf` with pseudo-random bytes from the connection's RNG. */
    fn fill_random(&mut self, buf: &mut [u8]);

    /**
     * Advance the named sequence and return its next value.
     *
     * # Errors
     *
     * * `UNKNOWN_TABLE` / `UNKNOWN_DATABASE` when the sequence does not exist.
     * * `SEQUENCE_EXHAUSTED` when a `NO CYCLE` sequence exceeds its bounds.
     * * `READ_ONLY` when called on a persistent sequence in a read-only transaction or replica.
     */
    fn sequence_nextval(&mut self, _name: &str) -> Result<Value> {
        Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::UnsupportedFeature,
            "sequences are not supported in this evaluation context",
        ))
    }

    /**
     * Return the most recent value obtained from `name` by `nextval` in this session.
     *
     * # Errors
     *
     * * `UNKNOWN_TABLE` / `UNKNOWN_DATABASE` when the sequence does not exist.
     * * `INVALID_ARGUMENT` when `nextval` has not yet been called for `name` in this session.
     */
    fn sequence_currval(&self, _name: &str) -> Result<Value> {
        Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::UnsupportedFeature,
            "sequences are not supported in this evaluation context",
        ))
    }

    /**
     * Return the most recent value obtained from any sequence by `nextval` in this session.
     *
     * # Errors
     *
     * * `INVALID_ARGUMENT` when `nextval` has not yet been called in this session.
     */
    fn sequence_lastval(&self) -> Result<Value> {
        Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::UnsupportedFeature,
            "sequences are not supported in this evaluation context",
        ))
    }

    /**
     * Set the named sequence's current value and `is_called` flag, returning the set value.
     *
     * # Errors
     *
     * * `UNKNOWN_TABLE` / `UNKNOWN_DATABASE` when the sequence does not exist.
     * * `INVALID_ARGUMENT` when `value` is outside `[min_value, max_value]`.
     * * `READ_ONLY` when called on a persistent sequence in a read-only transaction or replica.
     */
    fn sequence_setval(&mut self, _name: &str, _value: i128, _is_called: bool) -> Result<Value> {
        Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::UnsupportedFeature,
            "sequences are not supported in this evaluation context",
        ))
    }
}

/**
 * Everything the expression evaluator needs beyond the current row: the subquery
 * callbacks, on top of [`FnContext`].
 *
 * `FnContext` is a supertrait, so an `&mut dyn EvalContext` upcasts to
 * `&mut dyn FnContext` (Rust trait upcasting) when the evaluator hands a scalar
 * function its context.
 *
 * The `regs` argument threaded through the subquery callbacks is the current
 * *outer* row, so a correlated subquery can read outer columns; the executor
 * implements these by running the referenced subplan.
 */
pub trait EvalContext: FnContext {
    /** Whether a subquery needs the current row as its outer registers. */
    fn subquery_uses_row(&self, _id: SubqueryId) -> bool {
        true
    }

    /**
     * Evaluate a scalar subquery: the first column of its first row, or NULL if it
     * returns no rows. More than one column/row is the binder's concern, not this
     * callback's.
     *
     * # Arguments
     *
     * * `id` - The subplan to run.
     * * `regs` - The current outer row, for a correlated subquery.
     *
     * # Errors
     *
     * Propagates any error from running the subplan.
     */
    fn eval_scalar_subquery(&mut self, id: SubqueryId, regs: &[Value]) -> Result<Value>;

    /**
     * Evaluate `EXISTS (subquery)`: whether the subquery returns at least one row.
     *
     * # Errors
     *
     * Propagates any error from running the subplan.
     */
    fn eval_exists(&mut self, id: SubqueryId, regs: &[Value]) -> Result<bool>;

    /**
     * Evaluate `probe IN (subquery)`, the engine's `in` with `transform_null_in = 0`:
     * the subquery's values, converted to the probe's type, form a set without its
     * NULLs. The subplan `id` knows the probe's type and collation.
     *
     * # Returns
     *
     * `None` for a NULL probe, else whether the set holds it. The evaluator applies
     * `NOT` on top for `NOT IN`.
     *
     * # Errors
     *
     * Propagates any error from running the subplan.
     */
    fn eval_in_subquery(
        &mut self,
        id: SubqueryId,
        probe: &Value,
        regs: &[Value],
    ) -> Result<Option<bool>>;

    /** Probe an uncorrelated IN set for a whole column when the context has a typed path. */
    fn eval_in_subquery_column(
        &mut self,
        id: SubqueryId,
        probe: &Column,
        negated: bool,
        ty: &coordinator_types::DataType,
    ) -> Result<Option<Column>> {
        let _ = (id, probe, negated, ty);
        Ok(None)
    }

    /** Probe all rows of a composite key against a prepared, uncorrelated set. */
    fn eval_in_subquery_columns(
        &mut self,
        _id: SubqueryId,
        _columns: &[Column],
        _negated: bool,
        _ty: &coordinator_types::DataType,
    ) -> Result<Option<Column>> {
        Ok(None)
    }

    /**
     * Evaluate `(probe…) IN (subquery)` for a row-value (tuple) probe — the tuple
     * generalization of [`eval_in_subquery`](EvalContext::eval_in_subquery). `probe`
     * has the subquery's width; the result is whether some row of the subquery equals
     * it element by element. As the engine's tuple `in`, it is always definite
     * (`Some`): a probe or a row holding a NULL matches nothing. The evaluator applies
     * `NOT` on top for `NOT IN`.
     *
     * The default body errors so a non-executor [`EvalContext`] impl (a test mock)
     * need not implement it; only the real executor context overrides it.
     *
     * # Errors
     *
     * The default body returns `INTERNAL_ERROR` (the planner never routes a subquery
     * to a context without one); an override propagates any error from running the
     * subplan.
     */
    fn eval_in_subquery_row(
        &mut self,
        id: SubqueryId,
        probe: &[Value],
        regs: &[Value],
    ) -> Result<Option<bool>> {
        let _ = (id, probe, regs);
        Err(coordinator_types::Error::internal(
            "row-value IN subquery not supported by this context",
        ))
    }
}
