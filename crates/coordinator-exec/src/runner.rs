/*!
 * [`StreamingExecutor`] — the concrete [`Executor`] and the plan-tree dispatch it
 * runs on. [`build_cursor`] turns a read `PlanNode` into a streaming [`RowCursor`];
 * [`build_dml`] turns a DML `PlanNode` into the cursor that applies the write.
 *
 * Both matches are exhaustive over `PlanNode`: every node either builds its operator's
 * cursor or, when it does not belong on that path (DML on the read path, DDL anywhere),
 * returns an `INTERNAL_ERROR` — never a silent empty result or a panic — so a misrouted
 * plan node fails visibly rather than quietly producing the wrong answer.
 */

use coordinator_catalog::Catalog;
use coordinator_plan::{Plan, PlanNode};
use coordinator_storage::StorageSet;
use coordinator_types::{Error, Result, Value};

use crate::env::Env;
use crate::executor::{BlockRowsCursor, Executor, RowCursor};
use crate::ops::{
    aggregate, cte, distinct, distinct_on, dml, expand, fill, filter, insert, insert_function,
    join, lateral, limit, limit_by, parallel, project, scan, setop, sort, system_scan,
    table_function, unpivot, values, window,
};
use crate::statement::{CheckedCursor, StatementRoot};

/**
 * The top-level `outer` row: empty, with `'static` lifetime so it coerces to any
 * cursor lifetime. A `&[]` temporary would not live long enough for the returned
 * cursor; a `'static` const does.
 */
const EMPTY_OUTER: &[Value] = &[];

pub struct StreamingExecutor;

impl StreamingExecutor {
    /** Execute a read statement without converting its result blocks back to rows. */
    pub fn execute_blocks<'a>(
        &'a mut self,
        plan: &'a Plan,
        catalog: &'a dyn Catalog,
        storage: StorageSet<'a>,
    ) -> Result<Box<dyn crate::BlockCursor + 'a>> {
        if let PlanNode::ExplainAnalyze(ea) = &plan.root {
            let rows = crate::ops::explain::explain_analyze_cursor(
                ea,
                catalog,
                storage,
                plan,
                EMPTY_OUTER,
            );
            let blocks = Box::new(crate::executor::RowBlocksCursor::new(
                rows,
                std::sync::Arc::new(coordinator_columns::BlockSchema::new(
                    plan.result_types.clone(),
                )),
            ));
            return Ok(Box::new(crate::statement::StatementBlockRoot::new(blocks)));
        }
        if is_dml_root(&plan.root) {
            let rows = build_dml(&plan.root, catalog, storage, plan, EMPTY_OUTER)?;
            let blocks = Box::new(crate::executor::RowBlocksCursor::new(
                rows,
                std::sync::Arc::new(coordinator_columns::BlockSchema::new(
                    plan.result_types.clone(),
                )),
            ));
            return Ok(Box::new(crate::statement::StatementBlockRoot::new(blocks)));
        }
        let env = Env::new(catalog, storage.into_view(), plan);
        let blocks = if let Some(blocks) = crate::ops::block::build(&plan.root, env, EMPTY_OUTER)? {
            blocks
        } else {
            let rows = build_cursor(&plan.root, env, EMPTY_OUTER)?;
            Box::new(crate::executor::RowBlocksCursor::new(
                rows,
                std::sync::Arc::new(coordinator_columns::BlockSchema::new(
                    plan.result_types.clone(),
                )),
            ))
        };
        Ok(Box::new(crate::statement::StatementBlockRoot::new(blocks)))
    }
}

impl Executor for StreamingExecutor {
    fn execute<'a>(
        &'a mut self,
        plan: &'a Plan,
        catalog: &'a dyn Catalog,
        storage: StorageSet<'a>,
    ) -> Result<Box<dyn RowCursor + 'a>> {
        if let PlanNode::ExplainAnalyze(ea) = &plan.root {
            let inner = crate::ops::explain::explain_analyze_cursor(
                ea,
                catalog,
                storage,
                plan,
                EMPTY_OUTER,
            );
            return Ok(Box::new(StatementRoot::new(inner)));
        }
        if is_dml_root(&plan.root) {
            let inner = build_dml(&plan.root, catalog, storage, plan, EMPTY_OUTER)?;
            return Ok(Box::new(StatementRoot::new(inner)));
        }
        let env = Env::new(catalog, storage.into_view(), plan);
        if let Some(blocks) = crate::ops::block::build(&plan.root, env, EMPTY_OUTER)? {
            Ok(Box::new(BlockRowsCursor::new(Box::new(
                crate::statement::StatementBlockRoot::new(blocks),
            ))))
        } else {
            let rows = build_cursor(&plan.root, env, EMPTY_OUTER)?;
            Ok(Box::new(StatementRoot::new(rows)))
        }
    }
}

pub(crate) fn build_cursor<'e>(
    node: &'e PlanNode,
    env: Env<'e>,
    outer: &'e [Value],
) -> Result<Box<dyn RowCursor + 'e>> {
    if outer.is_empty()
        && let Some(blocks) = crate::ops::block::build(node, env, outer)?
    {
        let rows: Box<dyn RowCursor + 'e> = Box::new(BlockRowsCursor::new(blocks));
        return Ok(Box::new(CheckedCursor::new(rows)));
    }
    let profile_scope = env.profiler.map(|profiler| {
        let (op, detail, notes) = crate::profile::describe_plan_node(node, env.catalog);
        let est = profiler.estimated_rows_for(node);
        let scope = profiler.begin_node(op, detail, false, est);
        for note in notes {
            scope.add_runtime_note(note);
        }
        scope
    });
    let cursor = match node {
        PlanNode::Explain {
            text,
            scans,
            probes,
            format,
        } => Ok(crate::ops::explain::rows(
            text, scans, probes, *format, env, outer,
        )),
        PlanNode::ExplainAnalyze(ea) => Ok(crate::ops::explain::explain_analyze_read_cursor(
            ea, env, outer,
        )),
        // --- access leaves ---
        PlanNode::SeqScan(s) => scan::seq_scan(s, env, outer),

        PlanNode::SortingKeyScan(s) => scan::sorting_key_scan(s, env, outer),
        PlanNode::SystemTableScan(s) => system_scan::system_table_scan(s, env, outer),
        PlanNode::TableFunctionScan(s) => table_function::table_function(s, env, outer),
        PlanNode::Loop {
            input,
            column_count,
        } => table_function::repeat(input, env, outer, *column_count),
        PlanNode::Input { columns } => Ok(table_function::input(columns.len(), outer)),
        PlanNode::InsertedBatch { batch_id, types } => {
            Ok(insert::inserted_batch_rows(*batch_id, types.len(), outer))
        }
        PlanNode::ExchangeScan { input_idx, types } => {
            Ok(exchange_scan_rows(*input_idx, types.len(), env, outer))
        }

        // --- interior read operators (build input, wrap) ---
        PlanNode::Filter { input, predicate } => {
            let input = build_cursor(input, env, outer)?;
            Ok(filter::filter(env, predicate, input))
        }
        PlanNode::Expand {
            input,
            exprs,
            array_types,
            left,
        } => {
            let input = build_cursor(input, env, outer)?;
            Ok(expand::expand(env, exprs, array_types, *left, input))
        }
        PlanNode::Project { input, exprs, .. } => {
            let input = build_cursor(input, env, outer)?;
            Ok(project::project(env, exprs, input))
        }
        PlanNode::Sort {
            input,
            input_types,
            keys,
            limit,
        } => {
            let input = build_cursor(input, env, outer)?;
            Ok(sort::sort(env, input_types, keys, limit.as_ref(), input))
        }
        PlanNode::Limit {
            input,
            limit: limit_expr,
            offset,
            tie_keys,
        } => {
            let input = build_cursor(input, env, outer)?;
            Ok(limit::limit(
                env,
                limit_expr.as_ref(),
                offset.as_ref(),
                tie_keys,
                input,
            ))
        }
        // Values of one type are equal exactly when they are the same value, so the
        // row key needs no type (`keys::row_key`).
        PlanNode::Distinct {
            input,
            column_types: _,
            column_collations,
        } => {
            let input = build_cursor(input, env, outer)?;
            Ok(distinct::distinct(input, column_collations))
        }
        PlanNode::DistinctOn(d) => {
            let input = build_cursor(&d.input, env, outer)?;
            Ok(distinct_on::distinct_on(d, env, outer, input))
        }
        PlanNode::LimitBy(lb) => {
            let input = build_cursor(&lb.input, env, outer)?;
            Ok(limit_by::limit_by(lb, env, outer, input))
        }
        PlanNode::Fill(f) => {
            let input = build_cursor(&f.input, env, outer)?;
            Ok(fill::fill(f, env, outer, input))
        }
        PlanNode::Unpivot(u) => {
            let input = build_cursor(&u.input, env, outer)?;
            Ok(unpivot::unpivot(u, input))
        }

        // --- literal / no-table leaves ---
        PlanNode::Values { rows } => Ok(values::values(env, rows, outer)),
        PlanNode::SingleRow => Ok(values::single_row(outer)),

        // --- read operators (build input, wrap) ---
        PlanNode::Aggregate(a) => aggregate::aggregate(a, env, outer),
        PlanNode::Join(j) => join::join(j, env, outer),
        PlanNode::LateralJoin(lj) => lateral::lateral_join(lj, env, outer),
        PlanNode::SetOp(s) => setop::set_op(s, env, outer),
        PlanNode::CteScan { id, column_count } => cte::cte_scan(*id, *column_count, env, outer),
        PlanNode::RecursiveScan { column_count } => Ok(cte::recursive_scan(*column_count)),

        PlanNode::Window(w) => window::window(w, env, outer),

        // --- a part the statement may run on several threads ---
        PlanNode::Parallel { input } => Ok(parallel::parallel(input, env, outer)),

        // --- nodes that never belong on the read path ---
        PlanNode::Insert(_)
        | PlanNode::InsertFunction(_)
        | PlanNode::Update(_)
        | PlanNode::Delete(_)
        | PlanNode::Merge(_) => Err(Error::internal("DML node reached read dispatch")),
    }?;
    let cursor = match (env.profiler, profile_scope) {
        (Some(profiler), Some(scope)) => {
            let node = scope.commit();
            crate::profile::ProfiledRowCursor::wrap(cursor, std::sync::Arc::clone(profiler), node)
        }
        _ => cursor,
    };
    Ok(Box::new(CheckedCursor::new(cursor)))
}

pub(crate) fn is_dml_root(node: &PlanNode) -> bool {
    matches!(
        node,
        PlanNode::Insert(_)
            | PlanNode::InsertFunction(_)
            | PlanNode::Update(_)
            | PlanNode::Delete(_)
            | PlanNode::Merge(_)
    )
}

/** Row-cursor fallback for [`PlanNode::ExchangeScan`] when invoked from row-based paths. */
fn exchange_scan_rows<'e>(
    input_idx: u16,
    column_count: usize,
    env: Env<'e>,
    outer: &'e [Value],
) -> Box<dyn RowCursor + 'e> {
    struct ExchangeRowCursor<'e> {
        input_idx: u16,
        column_count: usize,
        env: Env<'e>,
        outer: &'e [Value],
        cursor: Option<Box<dyn coordinator_storage::ScanCursor>>,
    }

    impl RowCursor for ExchangeRowCursor<'_> {
        fn next_row(&mut self, rt: &mut crate::Runtime) -> Result<Option<coordinator_types::Row>> {
            rt.check_deadline()?;
            if self.cursor.is_none() {
                let source = self.env.storage.exchange_source().ok_or_else(|| {
                    Error::internal(format!(
                        "PlanNode::ExchangeScan (inbox #{}) executed without an active ExchangeSource",
                        self.input_idx
                    ))
                })?;
                self.cursor = Some(source.open_exchange(self.input_idx, rt.memory().clone())?);
            }
            let Some(mut row) = self
                .cursor
                .as_mut()
                .expect("initialized above")
                .next_row()?
            else {
                return Ok(None);
            };
            if row.len() != self.column_count {
                return Err(Error::internal(format!(
                    "PlanNode::ExchangeScan (inbox #{}) width mismatch: expected {}, got {}",
                    self.input_idx,
                    self.column_count,
                    row.len()
                )));
            }
            if self.outer.is_empty() {
                Ok(Some(row))
            } else {
                let mut combined = Vec::with_capacity(self.outer.len() + self.column_count);
                combined.extend_from_slice(self.outer);
                combined.append(&mut row);
                Ok(Some(combined))
            }
        }
    }

    Box::new(ExchangeRowCursor {
        input_idx,
        column_count,
        env,
        outer,
        cursor: None,
    })
}

pub(crate) fn build_dml<'e>(
    node: &'e PlanNode,
    catalog: &'e dyn Catalog,
    storage: StorageSet<'e>,
    plan: &'e Plan,
    outer: &'e [Value],
) -> Result<Box<dyn RowCursor + 'e>> {
    let cursor = match node {
        PlanNode::Insert(i) => insert::insert(i, catalog, storage, plan, outer),
        PlanNode::InsertFunction(f) => {
            insert_function::insert_function(f, catalog, storage, plan, outer)
        }
        PlanNode::Update(u) => dml::update(u, catalog, storage, plan, outer),
        PlanNode::Delete(d) => dml::delete(d, catalog, storage, plan, outer),
        PlanNode::Merge(m) => dml::merge(m, catalog, storage, plan, outer),
        _ => Err(Error::internal("build_dml received a non-DML node")),
    };
    Ok(Box::new(CheckedCursor::new(cursor?)))
}
