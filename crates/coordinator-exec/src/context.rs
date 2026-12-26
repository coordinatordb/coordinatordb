use std::sync::Arc;

use coordinator_columns::{Column, ColumnBuffer, ColumnView, RowSelection};
use coordinator_expr::{EvalContext, FnContext, SubqueryId};
use coordinator_plan::{InSetKey, Plan, SubPlan};
use coordinator_types::{Collation, DataType, Error, ErrorCode, Result, Row, Value, value_bytes};

use crate::RowCursor;
use crate::corr_key::{CorrCell, corr_key};
use crate::env::Env;
use crate::keys::{CellKey, cell_key};
use crate::memory::Reservation;
use crate::runner::build_cursor;
use crate::runtime::{CachedSubquery, InSet, RowSet, Runtime};

/**
 * The evaluation context handed to `coordinator_expr::eval` at every operator eval
 * site. Borrows the connection [`Runtime`] mutably (the RNG and caches can change
 * mid-evaluation) and the read [`Env`] plus the current `outer` row immutably.
 */
pub(crate) struct EvalCtx<'x> {
    /** Connection runtime: function state, statement settings, budget, and subquery caches. */
    pub rt: &'x mut Runtime,

    pub env: Env<'x>,
    /**
     * The current row, as the eval context's view of the outer a nested subquery
     * would read. The subquery callbacks take the *same* row through their `regs`
     * parameter (the portable path every [`EvalContext`] impl gets) and pass it to a
     * correlated subplan, so this field mirrors `regs` and nothing reads it; it stays
     * part of the context shape every operator eval site constructs.
     */
    #[allow(dead_code)]
    pub outer: &'x [Value],
}

impl FnContext for EvalCtx<'_> {
    fn current_database(&self) -> &str {
        self.rt.current_database()
    }

    fn current_user(&self) -> &str {
        self.rt.user()
    }

    fn current_roles(&self) -> &[String] {
        self.rt.current_roles()
    }

    fn uptime_seconds(&self) -> u64 {
        self.rt.uptime_seconds()
    }

    fn host_name(&self) -> &str {
        self.rt.host_name()
    }

    fn connection_id(&self) -> u128 {
        self.rt.connection_id()
    }

    fn now_unix_millis(&self) -> i64 {
        (self.rt.now_ns() / 1_000_000) as i64
    }

    fn now_unix_nanos(&self) -> i128 {
        self.rt.now_ns()
    }

    fn random_i64(&mut self) -> i64 {
        self.rt.random_i64()
    }

    fn fill_random(&mut self, buf: &mut [u8]) {
        self.rt.fill_random(buf)
    }

    fn sequence_nextval(&mut self, name: &str) -> Result<Value> {
        let (def, db_name, is_temp) = resolve_sequence_ref(self.env.catalog, name)?;
        if !is_temp && self.rt.sequence_writes_blocked() {
            return Err(Error::new(
                ErrorCode::ReadOnly,
                "Cannot advance sequence in a read-only transaction or on a read-only replica",
            ));
        }
        let raw = if is_temp {
            self.rt.temp_sequence_store().nextval(None, None, def)?
        } else {
            let store = self
                .rt
                .sequence_store()
                .ok_or_else(|| Error::internal("persistent sequence store is not configured"))?;
            let files = self.rt.sequence_files().ok_or_else(|| {
                Error::internal("persistent sequence file store is not configured")
            })?;
            store.nextval(Some(files.as_ref()), db_name.as_deref(), def)?
        };
        let value = def.value_from_i128(raw)?;
        self.rt.record_sequence_value(def.uuid, value.clone());
        Ok(value)
    }

    fn sequence_currval(&self, name: &str) -> Result<Value> {
        let (def, _, _) = resolve_sequence_ref(self.env.catalog, name)?;
        self.rt
            .session_sequence_value(def.uuid)
            .cloned()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidArgument,
                    format!(
                        "currval of sequence \"{}\" is not yet defined in this session",
                        def.name
                    ),
                )
            })
    }

    fn sequence_lastval(&self) -> Result<Value> {
        self.rt.session_last_sequence().cloned().ok_or_else(|| {
            Error::new(
                ErrorCode::InvalidArgument,
                "lastval is not yet defined in this session",
            )
        })
    }

    fn sequence_setval(&mut self, name: &str, value: i128, is_called: bool) -> Result<Value> {
        let (def, db_name, is_temp) = resolve_sequence_ref(self.env.catalog, name)?;
        if !is_temp && self.rt.sequence_writes_blocked() {
            return Err(Error::new(
                ErrorCode::ReadOnly,
                "Cannot modify sequence in a read-only transaction or on a read-only replica",
            ));
        }
        let raw = if is_temp {
            self.rt
                .temp_sequence_store()
                .setval(None, None, def, value, is_called)?
        } else {
            let store = self
                .rt
                .sequence_store()
                .ok_or_else(|| Error::internal("persistent sequence store is not configured"))?;
            let files = self.rt.sequence_files().ok_or_else(|| {
                Error::internal("persistent sequence file store is not configured")
            })?;
            store.setval(
                Some(files.as_ref()),
                db_name.as_deref(),
                def,
                value,
                is_called,
            )?
        };
        def.value_from_i128(raw)
    }
}

/** Resolve a sequence name string (`seq`, `db.seq`, or quoted) against `catalog`. */
fn resolve_sequence_ref<'c>(
    catalog: &'c dyn coordinator_catalog::Catalog,
    raw: &str,
) -> Result<(&'c coordinator_catalog::SequenceDef, Option<String>, bool)> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Sequence name must not be empty",
        ));
    }
    let qn = coordinator_sql::parse_qualified_name_text(trimmed)
        .unwrap_or_else(|_| coordinator_sql::QualifiedName::bare(trimmed));
    match qn.schema {
        Some(schema) => {
            let db = catalog.db_of_schema(&schema)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownDatabase,
                    format!("Unknown database {schema}"),
                )
            })?;
            let def = catalog.sequence_in(db, &qn.name)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown sequence {schema}.{}", qn.name),
                )
            })?;
            Ok((def, Some(schema), false))
        }
        None => {
            if let Some(def) =
                catalog.sequence_in(coordinator_types::DatabaseId::TEMPORARY, &qn.name)?
            {
                return Ok((def, None, true));
            }
            let db = catalog.current_database();
            let def = catalog.sequence_in(db, &qn.name)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown sequence {}", qn.name),
                )
            })?;
            let db_name = catalog.database_name(db).map(str::to_owned);
            Ok((def, db_name, false))
        }
    }
}

impl coordinator_functions::TableFunctionContext for EvalCtx<'_> {
    fn memory(&self) -> coordinator_memory::MemoryTracker {
        self.rt.memory().clone()
    }

    fn check_deadline(&self) -> Result<()> {
        self.rt.check_deadline()
    }
}

impl EvalContext for EvalCtx<'_> {
    fn subquery_uses_row(&self, id: SubqueryId) -> bool {
        self.env
            .plan
            .subqueries
            .get(id)
            .is_none_or(|sub| sub.correlated)
    }

    // Scalar, EXISTS, and IN callbacks resolve a checked subquery ID and stream its
    // plan through `open_subquery`. The evaluator handles negation around these results.
    // Uncorrelated results are cached once per statement. Eligible correlated results
    // are cached per correlation key; all other correlated calls rerun their subplan.
    // This preserves the chosen evaluation frequency while avoiding repeated scans.
    /**
     * Run scalar subquery `id` and return the first column of its first row, or NULL when
     * it yields no row. Rows after the first are never pulled.
     *
     * Served from the per-statement cache when uncorrelated, or from the correlated memo
     * when eligible; otherwise the subplan runs afresh for this outer row `regs`.
     *
     * # Errors
     *
     * * `INCORRECT_RESULT_OF_SCALAR_SUBQUERY` - the subquery yields no row and its type
     *   cannot hold NULL (an array, a map).
     * * `INTERNAL_ERROR` - `id` is not an index into `plan.subqueries`, or the cache holds a
     *   different subquery kind under `id` (an engine invariant violation).
     * * `QUERY_MEMORY_LIMIT_EXCEEDED` - the cached result would take more memory than the
     *   statement's `max_query_memory` allows.
     * * Propagates any error from opening or pulling the subplan.
     */
    fn eval_scalar_subquery(&mut self, id: SubqueryId, regs: &[Value]) -> Result<Value> {
        let sub = self
            .env
            .plan
            .subqueries
            .get(id)
            .ok_or_else(|| Error::internal("scalar subquery id out of range"))?;
        // Uncorrelated: return the cached value if this subquery already ran once.
        if !sub.correlated
            && let Some(cached) = self.rt.cached_subquery(id)
        {
            return match cached {
                CachedSubquery::Scalar(v) => Ok(v.clone()),
                _ => Err(Error::internal(
                    "cached subquery kind mismatch for scalar subquery",
                )),
            };
        }
        // Correlated + eligible: serve the memo on a HIT; on a miss remember the key so the
        // value computed below is stored under it (see the callbacks' doc for eligibility).
        let memo_key = correlated_memo_key(self.env, sub, regs, self.rt);
        if let Some(key) = &memo_key
            && let Some(cached) = self.rt.cached_correlated_subquery(id, key)
        {
            return match cached {
                CachedSubquery::Scalar(v) => Ok(v.clone()),
                _ => Err(Error::internal(
                    "cached correlated subquery kind mismatch for scalar subquery",
                )),
            };
        }
        // First column of the first row; no rows is NULL where the type can hold it. Only
        // the first row is consumed — a scalar subquery ignores the rest. (`open_subquery`
        // runs an uncorrelated subplan with an EMPTY outer regardless of `regs`.)
        let value = {
            let mut cur = open_subquery(self.env, sub, regs)?;
            match cur.next_row(self.rt)? {
                Some(row) => first_col(row),
                None => missing_row_value(sub, 0)?,
            }
        };
        let held = reserve(self.rt, value_bytes(&value) as u64)?;
        if !sub.correlated {
            self.rt
                .cache_subquery(id, CachedSubquery::Scalar(value.clone()), held);
        } else if let Some(key) = memo_key {
            self.rt.cache_correlated_subquery(
                id,
                key,
                CachedSubquery::Scalar(value.clone()),
                held,
            )?;
        }
        Ok(value)
    }

    /**
     * Run `EXISTS` subquery `id`: `true` iff the subplan yields at least one row. Stops
     * at the first row instead of draining. Cached / memoized like the scalar path.
     *
     * # Errors
     *
     * * `INTERNAL_ERROR` - `id` is not an index into `plan.subqueries`, or the cache holds a
     *   different subquery kind under `id` (an engine invariant violation).
     * * `QUERY_MEMORY_LIMIT_EXCEEDED` - the cached result would take more memory than the
     *   statement's `max_query_memory` allows.
     * * Propagates any error from opening or pulling the subplan.
     */
    fn eval_exists(&mut self, id: SubqueryId, regs: &[Value]) -> Result<bool> {
        let sub = self
            .env
            .plan
            .subqueries
            .get(id)
            .ok_or_else(|| Error::internal("EXISTS subquery id out of range"))?;
        // Uncorrelated: return the cached truth if this subquery already ran once.
        if !sub.correlated
            && let Some(cached) = self.rt.cached_subquery(id)
        {
            return match cached {
                CachedSubquery::Exists(b) => Ok(*b),
                _ => Err(Error::internal(
                    "cached subquery kind mismatch for EXISTS subquery",
                )),
            };
        }
        // Correlated + eligible: serve the memoized truth on a HIT; on a miss remember the
        // key so the boolean computed below is cached under it.
        let memo_key = correlated_memo_key(self.env, sub, regs, self.rt);
        if let Some(key) = &memo_key
            && let Some(cached) = self.rt.cached_correlated_subquery(id, key)
        {
            return match cached {
                CachedSubquery::Exists(b) => Ok(*b),
                _ => Err(Error::internal(
                    "cached correlated subquery kind mismatch for EXISTS subquery",
                )),
            };
        }
        // EXISTS is true iff the subplan yields at least one row; stop at the first
        // rather than draining.
        let exists = {
            let mut cur = open_subquery(self.env, sub, regs)?;
            cur.next_row(self.rt)?.is_some()
        };
        let held = Reservation::new(self.rt.memory());
        if !sub.correlated {
            self.rt
                .cache_subquery(id, CachedSubquery::Exists(exists), held);
        } else if let Some(key) = memo_key {
            self.rt
                .cache_correlated_subquery(id, key, CachedSubquery::Exists(exists), held)?;
        }
        Ok(exists)
    }

    /**
     * Evaluate `probe IN (subquery id)`
     * (`transform_null_in = 0`) and return the RAW result; the evaluator applies `NOT`
     * for `NOT IN`. The subquery's values, converted to the probe's type by the plan's
     * [`InSetKey`], form a set without its NULLs; a value no value of the probe's type
     * equals (`300` for a `UInt8` probe) is left out the same way.
     *
     * An uncorrelated subplan (and an eligible correlated one, per key) is drained once
     * into a hash set and probed in O(1); an ineligible correlated subplan streams its
     * candidates. Both paths give the same answer.
     *
     * # Returns
     *
     * `None` for a NULL probe (even against an empty set), else `Some(true)` when the
     * set holds the probe under its collation and `Some(false)` otherwise.
     *
     * # Errors
     *
     * * `INTERNAL_ERROR` - `id` is not an index into `plan.subqueries`, the subplan has no
     *   [`InSetKey`], or the cache holds a different subquery kind under `id` (an engine
     *   invariant violation).
     * * `QUERY_MEMORY_LIMIT_EXCEEDED` - the candidate set would take more memory than the
     *   statement's `max_query_memory` allows.
     * * Propagates any error from opening or pulling the subplan, or from converting a
     *   candidate.
     */
    fn eval_in_subquery(
        &mut self,
        id: SubqueryId,
        probe: &Value,
        regs: &[Value],
    ) -> Result<Option<bool>> {
        let sub = self
            .env
            .plan
            .subqueries
            .get(id)
            .ok_or_else(|| Error::internal("IN subquery id out of range"))?;
        // A NULL subject is NULL whatever the set holds, so the subplan need not run.
        if probe.is_null() {
            return Ok(None);
        }
        let key = in_set_key(sub)?;
        let probe_key = cell_key(probe, key.collations[0]);

        // UNCORRELATED: materialize the candidate set ONCE (cached by `id`), then probe it
        // with an O(1) hash lookup. Caching changes cost, not results.
        if !sub.correlated {
            if let Some(cached) = self.rt.cached_subquery(id) {
                return match cached {
                    CachedSubquery::InSet(set) => Ok(Some(set.contains(&probe_key))),
                    _ => Err(Error::internal(
                        "cached subquery kind mismatch for IN subquery",
                    )),
                };
            }
            let (set, held) = materialize_in_set(self.env, sub, key, regs, self.rt)?;
            let hit = set.contains(&probe_key);
            self.rt
                .cache_subquery(id, CachedSubquery::InSet(Arc::new(set)), held);
            return Ok(Some(hit));
        }

        // CORRELATED + eligible: memoize the candidate SET keyed by the correlation key.
        // The set depends only on the correlated inputs, so two outer rows sharing a key
        // reuse ONE materialization; the probe is THIS row's subject, applied fresh on every
        // hit, so a varying probe over a shared set stays correct.
        if let Some(memo) = correlated_memo_key(self.env, sub, regs, self.rt) {
            if let Some(cached) = self.rt.cached_correlated_subquery(id, &memo) {
                return match cached {
                    CachedSubquery::InSet(set) => Ok(Some(set.contains(&probe_key))),
                    _ => Err(Error::internal(
                        "cached correlated subquery kind mismatch for IN subquery",
                    )),
                };
            }
            let (set, held) = materialize_in_set(self.env, sub, key, regs, self.rt)?;
            let hit = set.contains(&probe_key);
            self.rt.cache_correlated_subquery(
                id,
                memo,
                CachedSubquery::InSet(Arc::new(set)),
                held,
            )?;
            return Ok(Some(hit));
        }

        // CORRELATED (ineligible): re-run the subplan for this outer row and stop at the
        // first equal candidate. The set depends on the outer row and cannot be reused when
        // the memo does not apply.
        let mut cur = open_subquery(self.env, sub, regs)?;
        while let Some(row) = cur.next_row(self.rt)? {
            if candidate_key(key, 0, first_col(row))?.is_some_and(|c| c == probe_key) {
                return Ok(Some(true));
            }
        }
        Ok(Some(false))
    }

    fn eval_in_subquery_column(
        &mut self,
        id: SubqueryId,
        probe: &Column,
        negated: bool,
        ty: &DataType,
    ) -> Result<Option<Column>> {
        let sub = self
            .env
            .plan
            .subqueries
            .get(id)
            .ok_or_else(|| Error::internal("IN subquery id out of range"))?;
        if sub.correlated {
            return Ok(None);
        }
        if probe.is_empty()
            || (probe.data_type().holds_null() && (0..probe.len()).all(|i| probe.is_null(i)))
        {
            return Ok(Some(Column::constant(ty.clone(), Value::Null, probe.len())));
        }
        if self.rt.cached_subquery(id).is_none() {
            let key = in_set_key(sub)?;
            let (set, held) = materialize_in_set(self.env, sub, key, &[], self.rt)?;
            self.rt
                .cache_subquery(id, CachedSubquery::InSet(Arc::new(set)), held);
        }
        let Some(CachedSubquery::InSet(set)) = self.rt.cached_subquery(id) else {
            return Err(Error::internal(
                "cached subquery kind mismatch for IN subquery",
            ));
        };
        membership_column(set, probe, negated, ty)
    }

    fn eval_in_subquery_columns(
        &mut self,
        id: SubqueryId,
        columns: &[Column],
        negated: bool,
        ty: &DataType,
    ) -> Result<Option<Column>> {
        let sub = self
            .env
            .plan
            .subqueries
            .get(id)
            .ok_or_else(|| Error::internal("row-value IN subquery id out of range"))?;
        if sub.correlated || columns.is_empty() {
            return Ok(None);
        }
        if self.rt.cached_subquery(id).is_none() {
            // NULL probes do not open a subquery, including one that would fail.
            if !(0..columns[0].len()).any(|r| columns.iter().all(|c| !c.is_null(r))) {
                return Ok(Some(Column::constant(
                    ty.clone(),
                    Value::UInt64(u64::from(negated)),
                    columns[0].len(),
                )));
            }
            let (set, held) =
                materialize_in_row_set(self.env, sub, in_set_key(sub)?, &[], self.rt)?;
            self.rt
                .cache_subquery(id, CachedSubquery::InRowSet(Arc::new(set)), held);
        }
        match self.rt.cached_subquery(id) {
            Some(CachedSubquery::InRowSet(set)) => set.probe(columns, negated, ty),
            _ => Err(Error::internal(
                "cached subquery kind mismatch for row-value IN subquery",
            )),
        }
    }

    /**
     * Evaluate the row-value `(probe, …) IN (subquery id)` as the engine's tuple `in`
     * does and return the RAW result (the evaluator applies `NOT`). Unlike the scalar
     * `IN` the answer is always definite: a subquery row holding a NULL (after the
     * conversion to the probe's element types) is left out of the set, and a probe
     * holding a NULL matches no row. Candidate rows are cached / memoized like the scalar
     * `IN`, as a hash set of row keys.
     *
     * # Returns
     *
     * `Some(true)` when some subquery row equals the probe element by element under the
     * elements' collations, else `Some(false)`.
     *
     * # Errors
     *
     * * `INTERNAL_ERROR` - `id` is not an index into `plan.subqueries`, the subplan has no
     *   [`InSetKey`] of the probe's width, or the cache holds a different subquery kind
     *   under `id` (an engine invariant violation).
     * * `QUERY_MEMORY_LIMIT_EXCEEDED` - the candidate set would take more memory than the
     *   statement's `max_query_memory` allows.
     * * Propagates any error from opening or pulling the subplan, or from converting a
     *   candidate.
     */
    fn eval_in_subquery_row(
        &mut self,
        id: SubqueryId,
        probe: &[Value],
        regs: &[Value],
    ) -> Result<Option<bool>> {
        let sub = self
            .env
            .plan
            .subqueries
            .get(id)
            .ok_or_else(|| Error::internal("row-value IN subquery id out of range"))?;
        let key = in_set_key(sub)?;
        if key.casters.len() != probe.len() {
            return Err(Error::internal(
                "a row-value IN probe's width differs from its subquery's",
            ));
        }
        // A probe holding a NULL equals no row (the engine's tuple `in`), so the subplan
        // need not run.
        if probe.iter().any(Value::is_null) {
            return Ok(Some(false));
        }
        let probe_key: Vec<CellKey> = probe
            .iter()
            .zip(&key.collations)
            .map(|(v, &c)| cell_key(v, c))
            .collect();

        if !sub.correlated {
            if let Some(cached) = self.rt.cached_subquery(id) {
                return match cached {
                    CachedSubquery::InRowSet(set) => Ok(Some(set.contains(&probe_key))),
                    _ => Err(Error::internal(
                        "cached subquery kind mismatch for row-value IN subquery",
                    )),
                };
            }
            let (set, held) = materialize_in_row_set(self.env, sub, key, regs, self.rt)?;
            let hit = set.contains(&probe_key);
            self.rt
                .cache_subquery(id, CachedSubquery::InRowSet(Arc::new(set)), held);
            return Ok(Some(hit));
        }

        // CORRELATED + eligible: memoize the row set keyed by the correlation key (same
        // reasoning as the scalar `IN` memo).
        if let Some(memo) = correlated_memo_key(self.env, sub, regs, self.rt) {
            if let Some(cached) = self.rt.cached_correlated_subquery(id, &memo) {
                return match cached {
                    CachedSubquery::InRowSet(set) => Ok(Some(set.contains(&probe_key))),
                    _ => Err(Error::internal(
                        "cached correlated subquery kind mismatch for row-value IN subquery",
                    )),
                };
            }
            let (set, held) = materialize_in_row_set(self.env, sub, key, regs, self.rt)?;
            let hit = set.contains(&probe_key);
            self.rt.cache_correlated_subquery(
                id,
                memo,
                CachedSubquery::InRowSet(Arc::new(set)),
                held,
            )?;
            return Ok(Some(hit));
        }

        // CORRELATED (ineligible): re-run the subplan for this outer row and stop at the
        // first equal row.
        let mut cur = open_subquery(self.env, sub, regs)?;
        while let Some(row) = cur.next_row(self.rt)? {
            if candidate_row_key(key, row)?.is_some_and(|c| c == probe_key) {
                return Ok(Some(true));
            }
        }
        Ok(Some(false))
    }
}

/**
 * Whether the correlated-subquery memo may serve `sub` in this statement — the four
 * mandatory eligibility guards, in ONE predicate so all five callbacks share exactly the
 * same rule and cannot drift:
 *
 * * (a) READ-ONLY plan (`!plan.mutates`) — per-key results are shared only during reads.
 *   INSERT sources use a write-capable plan; the memo stays conservatively disabled
 *   for them, independently of the expression's determinism.
 * * (b) DETERMINISTIC subplan (`sub.deterministic`) — volatile functions and un-analyzed
 *   materialized/CTE bodies are not memoized. Their result may differ for the same key
 *   across outer rows.
 * * (c) NON-EMPTY correlation key (`correlated && !correlated_cols.is_empty()`) — an empty
 *   key would collapse EVERY outer row to a single entry, serving unrelated rows one
 *   result. (An uncorrelated subplan has its own `id`-keyed cache and never reaches here.)
 * * (d) NO WORKING-TABLE READ (`!sub.reads_working_table`) — a subplan reading a recursive
 *   CTE's working table answers differently in every round for the same key. The planner
 *   already reports it non-deterministic; the explicit guard keeps the memo correct should
 *   that analysis ever become finer.
 *
 * All four must hold; otherwise the correlated subplan re-runs per outer row, the safe
 * fallback. Correctness is paramount: when in doubt, re-run.
 */
fn correlated_memo_eligible(plan: &Plan, sub: &SubPlan) -> bool {
    !plan.mutates
        && sub.deterministic
        && !sub.reads_working_table
        && sub.correlated
        && !sub.correlated_cols.is_empty()
}

/**
 * The correlation cache key for `sub` at outer row `regs`, or `None` when the correlated
 * memo must NOT apply.
 *
 * The key is OWNED (`corr_key` copies the referenced outer cells), so it outlives the
 * shared `env`/`sub` borrow and can be handed to the `&mut` cache store.
 *
 * # Returns
 *
 * `Some(key)` means "eligible: look up / store under this key". `None` means `sub` is
 * uncorrelated or ineligible ([`correlated_memo_eligible`]), or the memo is switched off
 * through `Runtime::set_correlated_cache_disabled` (the test/diagnostic toggle).
 */
fn correlated_memo_key(
    env: Env,
    sub: &SubPlan,
    regs: &[Value],
    rt: &Runtime,
) -> Option<Vec<CorrCell>> {
    if rt.correlated_cache_disabled() || !correlated_memo_eligible(env.plan, sub) {
        return None;
    }
    // Planner invariant (the binder's correlation analysis): every correlated col is
    // `< outer_width <= regs.len()`, and the callbacks hand the outer row as `regs`. Assert
    // it under test so a planner bug is loud at its cause, not a later out-of-bounds inside
    // `corr_key`.
    debug_assert!(
        sub.correlated_cols.iter().all(|&c| c < regs.len()),
        "correlated_cols out of range for the outer row (planner invariant violated)"
    );
    Some(corr_key(regs, &sub.correlated_cols))
}

/** Probe numeric membership sets without materializing individual scalar values. */
fn membership_column(
    set: &InSet,
    probe: &Column,
    negated: bool,
    ty: &DataType,
) -> Result<Option<Column>> {
    if matches!(set, InSet::Generic(_)) {
        return Ok(None);
    }
    if *ty == DataType::UInt8 {
        let mask = set.membership_mask(probe, negated).unwrap_or_else(|| {
            (0..probe.len())
                .map(|r| u8::from(set.contains_column(probe, r).unwrap_or(false) != negated))
                .collect()
        });
        return Ok(Some(Column::new(std::sync::Arc::new(
            ColumnBuffer::from_u8(ty, mask)?,
        ))));
    }
    let mut output = ColumnBuffer::new(ty);
    output.reserve(probe.len());
    for row in 0..probe.len() {
        if probe.is_null(row) {
            output.push_default();
        } else {
            output.push_u64(u64::from(
                set.contains_column(probe, row).unwrap_or(false) != negated,
            ))?;
        }
    }
    Ok(Some(Column::new(std::sync::Arc::new(output))))
}

/**
 * What one subquery of a mutation gave, worked out on the connection when the mutation was taken
 * up: a task with no connection reads it from here for every row.
 */
pub(crate) enum PreparedSubquery {
    /** A subquery not on the right of `IN`: its first row, for a scalar or an `EXISTS`. */
    Row {
        /** Whether it returned a row. */
        exists: bool,
        /** The first column of the first row, or what no row reads as. */
        scalar: std::result::Result<Value, (ErrorCode, String)>,
    },
    /** The right of a one-column `IN`. */
    In {
        /** The keys of the values. */
        set: Arc<InSet>,
        /** Workers hold their statement's memory charge for the lifetime of the set. */
        _held: Option<Reservation>,
        /** The collation of the subject. */
        collation: Collation,
    },
    /** Only a non-NULL probe observes an error building its candidate set. */
    FailedSet(Error),
    /** The right of a row-value `IN`. */
    InRow {
        /** The keys of the rows. */
        set: Arc<RowSet>,
        /** Workers hold their statement's memory charge for the lifetime of the set. */
        _held: Option<Reservation>,
        /** The collation of each element of the subject. */
        collations: Vec<Collation>,
    },
}

impl PreparedSubquery {
    /**
     * Run subquery `sub` of the plan in `env`.
     *
     * # Errors
     *
     * The errors of opening and pulling it, and of converting a candidate of an `IN`.
     */
    pub(crate) fn run(env: Env<'_>, sub: &SubPlan, rt: &mut Runtime) -> Result<PreparedSubquery> {
        let Some(key) = &sub.in_key else {
            let row = open_subquery(env, sub, &[])?.next_row(rt)?;
            let exists = row.is_some();
            let scalar = match row {
                Some(row) => Ok(first_col(row)),
                None => {
                    missing_row_value(sub, 0).map_err(|e| (e.error_code(), e.message().to_string()))
                }
            };
            return Ok(PreparedSubquery::Row { exists, scalar });
        };
        let key = in_set_key_of(key)?;
        if key.casters.len() == 1 {
            let (set, _) = materialize_in_set(env, sub, key, &[], rt)?;
            return Ok(PreparedSubquery::In {
                set: Arc::new(set),
                _held: None,
                collation: key.collations[0],
            });
        }
        let (set, _) = materialize_in_row_set(env, sub, key, &[], rt)?;
        Ok(PreparedSubquery::InRow {
            set: Arc::new(set),
            _held: None,
            collations: key.collations.clone(),
        })
    }

    pub(crate) fn shared_set(
        id: SubqueryId,
        env: Env<'_>,
        sub: &SubPlan,
        rt: &mut Runtime,
    ) -> Self {
        let result = in_set_key(sub).and_then(|key| {
            if key.casters.len() == 1 {
                if let Some(CachedSubquery::InSet(set)) = rt.cached_subquery(id) {
                    return Ok(Self::In {
                        set: Arc::clone(set),
                        _held: None,
                        collation: key.collations[0],
                    });
                }
                let (set, held) = materialize_in_set(env, sub, key, &[], rt)?;
                let set = Arc::new(set);
                rt.cache_subquery(id, CachedSubquery::InSet(Arc::clone(&set)), held);
                return Ok(Self::In {
                    set,
                    _held: None,
                    collation: key.collations[0],
                });
            }
            if let Some(CachedSubquery::InRowSet(set)) = rt.cached_subquery(id) {
                return Ok(Self::InRow {
                    set: Arc::clone(set),
                    _held: None,
                    collations: key.collations.clone(),
                });
            }
            let (set, held) = materialize_in_row_set(env, sub, key, &[], rt)?;
            let set = Arc::new(set);
            rt.cache_subquery(id, CachedSubquery::InRowSet(Arc::clone(&set)), held);
            Ok(Self::InRow {
                set,
                _held: None,
                collations: key.collations.clone(),
            })
        });
        result.unwrap_or_else(Self::FailedSet)
    }

    pub(crate) fn contains_row_columns(
        &self,
        probe: &[Column],
        negated: bool,
        ty: &DataType,
    ) -> Result<Option<Column>> {
        if probe.is_empty() {
            return Ok(None);
        }
        let rows = probe[0].len();
        // NULL probes never trigger a subquery error and evaluate to false (or true when negated).
        if rows == 0
            || (probe.iter().any(|c| c.data_type().holds_null())
                && !(0..rows).any(|r| probe.iter().all(|c| !c.is_null(r))))
        {
            return Ok(Some(Column::constant(
                ty.clone(),
                Value::UInt64(u64::from(negated)),
                rows,
            )));
        }
        match self {
            Self::InRow { set, .. } => set.probe(probe, negated, ty),
            Self::FailedSet(error) => Err(error.clone()),
            _ => Err(Error::internal("another subquery read as a row-value IN")),
        }
    }

    pub(crate) fn contains_column(
        &self,
        probe: &Column,
        negated: bool,
        ty: &DataType,
    ) -> Result<Option<Column>> {
        if probe.is_empty()
            || (probe.data_type().holds_null() && (0..probe.len()).all(|i| probe.is_null(i)))
        {
            return Ok(Some(Column::constant(ty.clone(), Value::Null, probe.len())));
        }
        match self {
            Self::In { set, .. } => membership_column(set, probe, negated, ty),
            Self::FailedSet(error) => Err(error.clone()),
            _ => Err(Error::internal("another subquery read as IN")),
        }
    }

    /**
     * The value of a scalar subquery.
     *
     * # Errors
     *
     * `INCORRECT_RESULT_OF_SCALAR_SUBQUERY` when it returned no row and its type holds no NULL;
     * `INTERNAL_ERROR` for a subquery of another kind.
     */
    pub(crate) fn scalar(&self) -> Result<Value> {
        match self {
            PreparedSubquery::Row { scalar, .. } => scalar
                .clone()
                .map_err(|(code, message)| Error::new(code, message)),
            _ => Err(Error::internal("an IN subquery read as a scalar")),
        }
    }

    /**
     * Whether an `EXISTS` holds.
     *
     * # Errors
     *
     * `INTERNAL_ERROR` for a subquery of another kind.
     */
    pub(crate) fn exists(&self) -> Result<bool> {
        match self {
            PreparedSubquery::Row { exists, .. } => Ok(*exists),
            _ => Err(Error::internal("an IN subquery read as EXISTS")),
        }
    }

    /**
     * Whether a one-column `IN` holds for `probe`; `None` for a NULL.
     *
     * # Errors
     *
     * `INTERNAL_ERROR` for a subquery of another kind.
     */
    pub(crate) fn contains(&self, probe: &Value) -> Result<Option<bool>> {
        if probe.is_null() {
            return Ok(None);
        }
        match self {
            PreparedSubquery::In { set, collation, .. } => {
                Ok(Some(set.contains(&cell_key(probe, *collation))))
            }
            Self::FailedSet(error) => Err(error.clone()),
            _ => Err(Error::internal("another subquery read as IN")),
        }
    }

    /**
     * Whether a row-value `IN` holds for `probe`; a probe holding a NULL equals no row.
     *
     * # Errors
     *
     * `INTERNAL_ERROR` for a subquery of another kind or of another width.
     */
    pub(crate) fn contains_row(&self, probe: &[Value]) -> Result<Option<bool>> {
        if probe.iter().any(Value::is_null) {
            return Ok(Some(false));
        }
        match self {
            PreparedSubquery::InRow {
                set, collations, ..
            } if collations.len() == probe.len() => {
                let key: Vec<CellKey> = probe
                    .iter()
                    .zip(collations)
                    .map(|(v, &c)| cell_key(v, c))
                    .collect();
                Ok(Some(set.contains(&key)))
            }
            Self::FailedSet(error) => Err(error.clone()),
            _ => Err(Error::internal("another subquery read as a row-value IN")),
        }
    }
}

fn in_set_key(sub: &SubPlan) -> Result<&InSetKey> {
    sub.in_key.as_ref().map_or_else(
        || Err(Error::internal("an IN subquery has no set key")),
        in_set_key_of,
    )
}

/**
 * `key`, checked to be whole.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` when its parts differ in width or it is empty.
 */
fn in_set_key_of(key: &InSetKey) -> Result<&InSetKey> {
    if !key.casters.is_empty() && key.casters.len() == key.collations.len() {
        return Ok(key);
    }
    Err(Error::internal("an IN subquery has no set key"))
}

/**
 * The key of subquery column `i`'s value `v` in an `IN` set: `v` converted to the
 * subject element's type and canonicalized under its collation ([`cell_key`]).
 *
 * # Returns
 *
 * `None` when `v` matches no subject: it is NULL, or no value of the subject's type
 * equals it (the conversion yields NULL).
 *
 * # Errors
 *
 * Propagates a conversion error.
 */
fn candidate_key(key: &InSetKey, i: usize, v: Value) -> Result<Option<CellKey>> {
    if !coordinator_types::IN_MATCH_NULLS && v.is_null() {
        return Ok(None);
    }
    let v = key.casters[i].cast(v)?;
    Ok(
        (coordinator_types::IN_MATCH_NULLS || !v.is_null())
            .then(|| cell_key(&v, key.collations[i])),
    )
}

/**
 * The key of one subquery row in a row-value `IN` set, element by element as
 * [`candidate_key`], or `None` when some element matches no subject.
 *
 * # Errors
 *
 * Propagates a conversion error.
 */
fn candidate_row_key(key: &InSetKey, row: Row) -> Result<Option<Vec<CellKey>>> {
    let mut out = Vec::with_capacity(row.len());
    for (i, v) in row.into_iter().enumerate().take(key.casters.len()) {
        match candidate_key(key, i, v)? {
            Some(k) => out.push(k),
            None => return Ok(None),
        }
    }
    Ok(Some(out))
}

/**
 * Insert every non-null `UInt64` value from `column` into `keys` using direct slice access
 * when backed by a native `UInt64` buffer, avoiding per-row virtual dispatch.
 *
 * # Errors
 *
 * * `QUERY_MEMORY_LIMIT_EXCEEDED` - growing the set exceeds the statement memory budget.
 */
fn insert_u64_column(
    keys: &mut hashbrown::HashSet<u64, foldhash::fast::FixedState>,
    column: &Column,
    held: &mut Reservation,
) -> Result<()> {
    let before = keys.len();
    if let Some((buffer, selection)) = column.buffer() {
        let view = buffer.view();
        if view.nulls.is_none()
            && let ColumnView::UInt64(values) = view.values
        {
            match selection {
                RowSelection::All => {
                    for &v in values {
                        keys.insert(v);
                    }
                }
                RowSelection::Range { start, end } => {
                    for &v in &values[*start as usize..*end as usize] {
                        keys.insert(v);
                    }
                }
                RowSelection::Indices(indices) => {
                    for &idx in indices.iter() {
                        keys.insert(values[idx as usize]);
                    }
                }
            }
            let added = keys.len().saturating_sub(before);
            if added > 0 {
                held.grow((added * size_of::<u64>()) as u64)?;
            }
            return Ok(());
        }
    }
    for i in 0..column.len() {
        if let Some(v) = column.as_u64(i) {
            keys.insert(v);
        }
    }
    let added = keys.len().saturating_sub(before);
    if added > 0 {
        held.grow((added * size_of::<u64>()) as u64)?;
    }
    Ok(())
}

/**
 * Drain an `IN (subquery)` subplan into the candidate set that both the uncorrelated
 * cache and the correlated memo probe: the key of every value that can match a subject
 * ([`candidate_key`]). Memory is proportional to the distinct such values.
 *
 * Uncorrelated single-column subqueries over parallelizable scan chains execute via
 * `run_scan_workers` so workers filter and deduplicate locally without ordered block
 * exchange overhead before merging into the shared [`InSet`].
 *
 * # Returns
 *
 * The set and the memory it takes against the statement's budget, which the caller holds
 * while it keeps the set.
 *
 * # Errors
 *
 * * `QUERY_MEMORY_LIMIT_EXCEEDED` - the set would take more memory than the statement's
 *   `max_query_memory` allows.
 * * Propagates any error from opening or pulling the subplan (see `open_subquery`), or
 *   from converting a candidate.
 */
fn materialize_in_set<'e>(
    env: Env<'e>,
    sub: &'e SubPlan,
    key: &InSetKey,
    regs: &'e [Value],
    rt: &mut Runtime,
) -> Result<(InSet, Reservation)> {
    let mut set = InSet::u64();
    let mut held = Reservation::batched(rt.memory());
    if !sub.correlated && regs.is_empty() {
        let is_identity_u64 =
            key.casters[0].is_identity() && sub.result_types.first() == Some(&DataType::UInt64);
        if is_identity_u64 {
            let memory = rt.memory().clone();
            if let Some(partials) = crate::ops::parallel::run_scan_workers(
                &sub.plan,
                env,
                rt,
                move || {
                    Ok((
                        hashbrown::HashSet::<u64, foldhash::fast::FixedState>::default(),
                        Reservation::batched(&memory),
                    ))
                },
                move |(local_keys, local_held), block, _, _| {
                    let column = block.column(0)?;
                    insert_u64_column(local_keys, column, local_held)
                },
            )? {
                let mut merged = hashbrown::HashSet::<u64, foldhash::fast::FixedState>::default();
                for (local_keys, mut local_held) in partials {
                    local_held.settle();
                    if merged.is_empty() {
                        merged = local_keys;
                        held.grow((merged.len() * size_of::<u64>()) as u64)?;
                    } else {
                        let before = merged.len();
                        if merged.len() < local_keys.len() {
                            let mut big = local_keys;
                            big.extend(merged.drain());
                            merged = big;
                        } else {
                            merged.extend(local_keys);
                        }
                        let added = merged.len().saturating_sub(before);
                        if added > 0 {
                            held.grow((added * size_of::<u64>()) as u64)?;
                        }
                    }
                    drop(local_held);
                }
                let mut set = InSet::from_u64_set(merged);
                set.prepare_bitmap(&mut held)?;
                held.settle();
                return Ok((set, held));
            }
        } else {
            let key_clone = key.clone();
            let memory = rt.memory().clone();
            if let Some(partials) = crate::ops::parallel::run_scan_workers(
                &sub.plan,
                env,
                rt,
                move || Ok((InSet::u64(), Reservation::batched(&memory))),
                move |(local_set, local_held), block, _, _| {
                    let column = block.column(0)?;
                    for i in 0..column.len() {
                        if let Some(k) = candidate_key(&key_clone, 0, column.value(i)?)?
                            && !local_set.contains(&k)
                        {
                            local_held.grow(value_bytes(&k) as u64)?;
                            local_set.insert(k);
                        }
                    }
                    Ok(())
                },
            )? {
                for (partial, mut partial_held) in partials {
                    partial_held.settle();
                    set.merge_from(partial, &mut held)?;
                    drop(partial_held);
                }
                set.prepare_bitmap(&mut held)?;
                held.settle();
                return Ok((set, held));
            }
        }
        if let Some(mut blocks) = crate::ops::block::build(&sub.plan, env, &[])? {
            while let Some(block) = blocks.next_block(rt)? {
                rt.check_deadline()?;
                let column = block.column(0)?;
                if column.data_type() == &DataType::UInt64
                    && key.casters[0].is_identity()
                    && let InSet::U64(keys, _) = &mut set
                {
                    insert_u64_column(keys, column, &mut held)?;
                } else {
                    for i in 0..column.len() {
                        if let Some(k) = candidate_key(key, 0, column.value(i)?)?
                            && !set.contains(&k)
                        {
                            held.grow(value_bytes(&k) as u64)?;
                            set.insert(k);
                        }
                    }
                }
            }
            set.prepare_bitmap(&mut held)?;
            held.settle();
            return Ok((set, held));
        }
    }
    let mut cur = open_subquery(env, sub, regs)?;
    while let Some(row) = cur.next_row(rt)? {
        if let Some(k) = candidate_key(key, 0, first_col(row))?
            && !set.contains(&k)
        {
            held.grow(value_bytes(&k) as u64)?;
            set.insert(k);
        }
    }
    set.prepare_bitmap(&mut held)?;
    held.settle();
    Ok((set, held))
}

/**
 * Drain a row-value `IN (subquery)` subplan into the set of its row keys
 * ([`candidate_row_key`]), leaving out the rows that can match no subject.
 *
 * # Returns
 *
 * The set and the memory it takes against the statement's budget, which the caller holds
 * while it keeps the set.
 *
 * # Errors
 *
 * * `QUERY_MEMORY_LIMIT_EXCEEDED` - the set would take more memory than the statement's
 *   `max_query_memory` allows.
 * * Propagates any error from opening or pulling the subplan (see `open_subquery`), or
 *   from converting a candidate.
 */
fn materialize_in_row_set<'e>(
    env: Env<'e>,
    sub: &'e SubPlan,
    key: &InSetKey,
    regs: &'e [Value],
    rt: &mut Runtime,
) -> Result<(RowSet, Reservation)> {
    let mut set = RowSet::new(key);
    let mut held = Reservation::batched(rt.memory());
    if !sub.correlated
        && regs.is_empty()
        && set.is_text_integer()
        && key.casters.iter().all(|c| c.is_identity())
    {
        let key_clone = key.clone();
        let memory = rt.memory().clone();
        if let Some(partials) = crate::ops::parallel::run_scan_workers(
            &sub.plan,
            env,
            rt,
            move || Ok((RowSet::new(&key_clone), Reservation::batched(&memory))),
            move |(local_set, local_held), block, _, _| local_set.insert_block(&block, local_held),
        )? {
            for (partial, mut partial_held) in partials {
                partial_held.settle();
                set.merge_from(partial, &mut held)?;
            }
            set.finalize_cache();
            held.settle();
            return Ok((set, held));
        }
        if let Some(mut cur) = crate::ops::block::build(&sub.plan, env, &[])? {
            while let Some(block) = cur.next_block(rt)? {
                rt.check_deadline()?;
                set.insert_block(&block, &mut held)?;
            }
            set.finalize_cache();
            held.settle();
            return Ok((set, held));
        }
    }
    let mut cur = open_subquery(env, sub, regs)?;
    while let Some(row) = cur.next_row(rt)? {
        if let Some(k) = candidate_row_key(key, row)? {
            set.insert(k, &mut held)?;
        }
    }
    Ok((set, held))
}

/**
 * A reservation of `bytes` against `rt`'s statement budget, for a subquery result the
 * caller caches.
 *
 * # Errors
 *
 * `QUERY_MEMORY_LIMIT_EXCEEDED` - the budget cannot take `bytes` more.
 */
fn reserve(rt: &Runtime, bytes: u64) -> Result<Reservation> {
    let mut held = Reservation::new(rt.memory());
    held.grow(bytes)?;
    Ok(held)
}

/**
 * The value column `col` of scalar subquery `sub` reads as when the subquery returns no
 * row: NULL, as the engine makes the subquery's type `Nullable`.
 *
 * # Errors
 *
 * `INCORRECT_RESULT_OF_SCALAR_SUBQUERY` - the column's type cannot hold NULL even made
 * `Nullable` (an array, a map, an aggregate state), so no value stands for the missing
 * row.
 */
fn missing_row_value(sub: &SubPlan, col: usize) -> Result<Value> {
    match sub.result_types.get(col) {
        Some(ty) if !ty.make_nullable().holds_null() => Err(Error::new(
            ErrorCode::IncorrectResultOfScalarSubquery,
            format!("scalar subquery returned no row, and its type {ty} cannot be Nullable"),
        )),
        _ => Ok(Value::Null),
    }
}

fn open_subquery<'e>(
    env: Env<'e>,
    sub: &'e SubPlan,
    regs: &'e [Value],
) -> Result<Box<dyn RowCursor + 'e>> {
    // Trim any trailing operator-internal columns (such as DML `RowLocator` or `MERGE`
    // source markers) so the subquery's own columns begin at `sub.outer_width`.
    let outer: &[Value] = if sub.correlated {
        if sub.outer_width > 0 && sub.outer_width < regs.len() {
            &regs[..sub.outer_width]
        } else {
            regs
        }
    } else {
        &[]
    };
    build_cursor(&sub.plan, env, outer)
}

/**
 * The first column of a subquery result row, or `Value::Null` for an unexpectedly
 * empty row. A subquery bound as scalar / `IN` produces exactly one output column, so
 * this is that value; the NULL fallback keeps the read total rather than panicking.
 */
fn first_col(row: Row) -> Value {
    row.into_iter().next().unwrap_or(Value::Null)
}
