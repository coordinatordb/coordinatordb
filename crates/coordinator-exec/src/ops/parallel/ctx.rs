/*! Per-worker execution context for parallel query evaluation and mutation expressions. */

use std::sync::Arc;

use coordinator_columns::Column;
use coordinator_expr::{EvalContext, FnContext, SubqueryId};
use coordinator_system::QueryStatus;
use coordinator_types::{DataType, Error, ErrorCode, Result, Value};

use crate::context::PreparedSubquery;
use crate::memory::MemoryTracker;
use crate::runtime::WorkerSession;

pub(crate) struct WorkerCtx<'a> {
    current_database: &'a str,
    current_user: &'a str,
    current_roles: &'a [String],
    uptime_seconds: u64,
    connection_id: u128,
    /** The statement timestamp shared by query workers. */
    now_ns: i128,

    /**
     * What a mutation's subqueries gave when it was taken up, by subquery id; `None` on a SELECT
     * worker, which instead receives its uncorrelated scalar snapshot below.
     */
    subqueries: Option<Arc<[PreparedSubquery]>>,
    /** Scalar results shared by a SELECT's parallel workers, indexed by subquery ID. */
    scalar_subqueries: Option<Arc<[Option<PreparedSubquery>]>>,
    /** The state of the thread's SplitMix64 generator. */
    rng: u64,
    /** The statement memory shared with table sources on this worker. */
    memory: MemoryTracker,
    /** The statement deadline shared with table sources on this worker. */
    deadline: Option<std::time::Instant>,
    /** The query status shared with table sources on this worker. */
    process: Option<Arc<QueryStatus>>,
}

impl<'a> WorkerCtx<'a> {
    /** Share the statement's session metadata (`current_database`, `current_user`, `current_roles`, `uptime`, `connection_id`). */
    pub(crate) fn with_session(mut self, session: &'a WorkerSession) -> Self {
        self.current_database = &session.database;
        self.current_user = &session.user;
        self.current_roles = &session.current_roles;
        self.uptime_seconds = session.uptime_seconds;
        self.connection_id = session.connection_id;
        self
    }

    /** The statement memory shared by every operator on this worker. */
    pub(crate) fn memory(&self) -> &MemoryTracker {
        &self.memory
    }

    /** Use the timestamp captured by the statement's root runtime. */
    pub(crate) fn with_now_ns(mut self, now_ns: i128) -> Self {
        self.now_ns = now_ns;
        self
    }

    /** Share the statement's memory budget and deadline with table-function cursors. */
    pub(crate) fn with_resources(
        mut self,
        memory: MemoryTracker,
        deadline: Option<std::time::Instant>,
        process: Option<Arc<QueryStatus>>,
    ) -> Self {
        self.memory = memory;
        self.deadline = deadline;
        self.process = process;
        self
    }

    /** The context of worker `n`, borrowing its statement's database when one is set. */
    pub(crate) fn new(n: usize) -> Self {
        WorkerCtx {
            current_database: "default",
            current_user: "default",
            current_roles: &[],
            uptime_seconds: 0,
            connection_id: 0,
            now_ns: crate::runtime::wall_now_ns(),
            subqueries: None,
            scalar_subqueries: None,
            rng: 0x9E37_79B9_7F4A_7C15_u64.wrapping_mul(n as u64 + 1),
            memory: MemoryTracker::unlimited(),
            deadline: None,
            process: None,
        }
    }

    /** The context of the `draw`th evaluation of a mutation's expression, which reads `subqueries`. */
    pub(crate) fn of_mutation(subqueries: Option<Arc<[PreparedSubquery]>>, draw: u64) -> Self {
        WorkerCtx {
            subqueries,
            ..WorkerCtx::new(draw as usize)
        }
    }

    /** Share scalar values computed before this SELECT's workers started. */
    pub(super) fn with_scalar_subqueries(
        mut self,
        subqueries: Option<Arc<[Option<PreparedSubquery>]>>,
    ) -> Self {
        self.scalar_subqueries = subqueries;
        self
    }

    /** What subquery `id` gave, when the context reads a mutation's. */
    fn prepared(&self, id: SubqueryId) -> Result<&PreparedSubquery> {
        self.scalar_subqueries
            .as_deref()
            .and_then(|all| all.get(id)?.as_ref())
            .or_else(|| self.subqueries.as_deref()?.get(id))
            .ok_or_else(no_subquery)
    }

    /** The next number of the thread's SplitMix64 generator. */
    fn next_random(&mut self) -> u64 {
        self.rng = self.rng.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

impl FnContext for WorkerCtx<'_> {
    fn current_database(&self) -> &str {
        self.current_database
    }

    fn current_user(&self) -> &str {
        self.current_user
    }

    fn current_roles(&self) -> &[String] {
        self.current_roles
    }

    fn uptime_seconds(&self) -> u64 {
        self.uptime_seconds
    }

    fn host_name(&self) -> &str {
        coordinator_system::hostname()
    }

    fn connection_id(&self) -> u128 {
        self.connection_id
    }

    fn now_unix_millis(&self) -> i64 {
        (self.now_ns / 1_000_000) as i64
    }

    fn now_unix_nanos(&self) -> i128 {
        self.now_ns
    }

    fn random_i64(&mut self) -> i64 {
        self.next_random() as i64
    }

    fn fill_random(&mut self, buf: &mut [u8]) {
        for chunk in buf.chunks_mut(8) {
            let bytes = self.next_random().to_le_bytes();
            chunk.copy_from_slice(&bytes[..chunk.len()]);
        }
    }
}

impl coordinator_functions::TableFunctionContext for WorkerCtx<'_> {
    fn memory(&self) -> MemoryTracker {
        self.memory.clone()
    }

    fn check_deadline(&self) -> Result<()> {
        if self
            .process
            .as_ref()
            .is_some_and(|process| process.is_cancelled())
        {
            return Err(Error::new(
                ErrorCode::QueryWasCancelled,
                "Query was cancelled",
            ));
        }
        if self
            .deadline
            .is_some_and(|deadline| std::time::Instant::now() >= deadline)
        {
            return Err(Error::new(
                ErrorCode::TimeoutExceeded,
                "Timeout exceeded: elapsed query execution time",
            ));
        }
        Ok(())
    }
}

/** `INTERNAL_ERROR` for a subquery that reached a thread of a parallel part. */
fn no_subquery() -> Error {
    Error::internal("a subquery reached a thread of a parallel query")
}

impl EvalContext for WorkerCtx<'_> {
    fn subquery_uses_row(&self, _: SubqueryId) -> bool {
        false // Workers only receive prepared, uncorrelated subqueries.
    }

    fn eval_scalar_subquery(&mut self, id: SubqueryId, _: &[Value]) -> Result<Value> {
        if let Some(subqueries) = &self.scalar_subqueries {
            return subqueries
                .get(id)
                .and_then(Option::as_ref)
                .ok_or_else(no_subquery)?
                .scalar();
        }
        self.prepared(id)?.scalar()
    }

    fn eval_exists(&mut self, id: SubqueryId, _: &[Value]) -> Result<bool> {
        self.prepared(id)?.exists()
    }

    fn eval_in_subquery(
        &mut self,
        id: SubqueryId,
        probe: &Value,
        _: &[Value],
    ) -> Result<Option<bool>> {
        self.prepared(id)?.contains(probe)
    }

    fn eval_in_subquery_column(
        &mut self,
        id: SubqueryId,
        probe: &Column,
        negated: bool,
        ty: &DataType,
    ) -> Result<Option<Column>> {
        self.prepared(id)?.contains_column(probe, negated, ty)
    }

    fn eval_in_subquery_columns(
        &mut self,
        id: SubqueryId,
        probe: &[Column],
        negated: bool,
        ty: &DataType,
    ) -> Result<Option<Column>> {
        self.prepared(id)?.contains_row_columns(probe, negated, ty)
    }

    fn eval_in_subquery_row(
        &mut self,
        id: SubqueryId,
        probe: &[Value],
        _: &[Value],
    ) -> Result<Option<bool>> {
        self.prepared(id)?.contains_row(probe)
    }
}
