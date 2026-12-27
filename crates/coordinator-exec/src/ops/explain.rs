/*! Inspect index pruning, vector candidate phases, and `EXPLAIN ANALYZE` execution profiles. */

use std::sync::Arc;
use std::time::Instant;

use coordinator_catalog::Catalog;
use coordinator_plan::{ExplainAnalyzePlan, Plan, PlanNode, SortingKeyScan};
use coordinator_sql::ExplainFormat;
use coordinator_storage::{ScanRequest, StorageSet};
use coordinator_types::{Result, Row, Value};

use super::{parallel::candidate_explain, scan::prepare_scan, with_outer};
use crate::profile::{ProfiledRowCursor, QueryProfiler, describe_plan_node};
use crate::runner::{build_cursor, build_dml, is_dml_root};
use crate::{RowCursor, Runtime, context::EvalCtx, env::Env, row::resolve_base_table};

/** Produce plan lines followed by per-table index statistics from the same read snapshot. */
pub(crate) fn rows<'a>(
    text: &'a str,
    scans: &'a [SortingKeyScan],
    probes: &'a [PlanNode],
    format: Option<ExplainFormat>,
    env: Env<'a>,
    outer: &'a [Value],
) -> Box<dyn RowCursor + 'a> {
    if format == Some(ExplainFormat::Json) {
        return Box::new(SingleExplainRow {
            row: Some(text.to_owned()),
            outer,
        });
    }
    Box::new(Explanation {
        lines: text.lines(),
        scans: scans.iter(),
        probes: probes.iter(),
        counts: Vec::new().into_iter(),
        env,
        outer,
    })
}

struct SingleExplainRow<'a> {
    row: Option<String>,
    outer: &'a [Value],
}

impl RowCursor for SingleExplainRow<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        rt.check_deadline()?;
        Ok(self
            .row
            .take()
            .map(|text| with_outer(self.outer, vec![Value::string(text)])))
    }
}

/**
 * Execute and profile `EXPLAIN ANALYZE <stmt>` at top level (supporting both read queries
 * and mutating DML statements such as `INSERT`, `UPDATE`, `DELETE`, and `MERGE`).
 */
pub(crate) fn explain_analyze_cursor<'a>(
    ea: &'a ExplainAnalyzePlan,
    catalog: &'a dyn Catalog,
    storage: StorageSet<'a>,
    plan: &'a Plan,
    outer: &'a [Value],
) -> Box<dyn RowCursor + 'a> {
    Box::new(ExplainAnalyzeCursor {
        ea,
        catalog,
        storage: Some(storage),
        read_env: None,
        plan,
        outer,
        output: None,
    })
}

/**
 * Execute and profile `EXPLAIN ANALYZE SELECT ...` inside a read-only subquery
 * (`SELECT * FROM (EXPLAIN ANALYZE SELECT ...)`).
 */
pub(crate) fn explain_analyze_read_cursor<'a>(
    ea: &'a ExplainAnalyzePlan,
    env: Env<'a>,
    outer: &'a [Value],
) -> Box<dyn RowCursor + 'a> {
    Box::new(ExplainAnalyzeCursor {
        ea,
        catalog: env.catalog,
        storage: None,
        read_env: Some(env),
        plan: env.plan,
        outer,
        output: None,
    })
}

struct ExplainAnalyzeCursor<'a> {
    ea: &'a ExplainAnalyzePlan,
    catalog: &'a dyn Catalog,
    storage: Option<StorageSet<'a>>,
    read_env: Option<Env<'a>>,
    plan: &'a Plan,
    outer: &'a [Value],
    output: Option<std::vec::IntoIter<String>>,
}

impl RowCursor for ExplainAnalyzeCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        rt.check_deadline()?;
        if self.output.is_none() {
            let lines = self.run_and_format(rt)?;
            self.output = Some(lines.into_iter());
        }
        Ok(self
            .output
            .as_mut()
            .expect("initialized above")
            .next()
            .map(|line| with_outer(self.outer, vec![Value::string(line)])))
    }
}

impl ExplainAnalyzeCursor<'_> {
    fn run_and_format(&mut self, rt: &mut Runtime) -> Result<Vec<String>> {
        let profiler = QueryProfiler::from_explain_analyze(self.ea);
        let remote_files = self
            .storage
            .as_ref()
            .map(|s| Arc::clone(s.session.shared_files()))
            .or_else(|| {
                self.read_env
                    .as_ref()
                    .map(|e| Arc::clone(e.storage.session.shared_files()))
            });
        let remote_before = remote_files
            .as_ref()
            .and_then(|files| files.remote_io_counters());
        if remote_before.is_some()
            && let Some(files) = remote_files.as_ref()
        {
            profiler.set_remote_io_source(Arc::clone(files));
        }

        let prev = rt.set_profiler(Some(Arc::clone(&profiler)));
        let exec_start = Instant::now();
        let outcome = self.drain_inner(rt, &profiler);
        // Always restore the previous profiler even when inner execution returns an error.
        rt.set_profiler(prev);
        outcome?;
        let exec_ns = exec_start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        if let (Some(before), Some(after)) = (
            remote_before,
            remote_files
                .as_ref()
                .and_then(|files| files.remote_io_counters()),
        ) {
            profiler.record_remote_io(after.saturating_sub(before));
        }
        let peak_mem = rt.memory().peak();
        profiler.finish(exec_ns, peak_mem);

        let lines = match self.ea.options.format {
            Some(ExplainFormat::Json) => vec![profiler.format_json()],
            Some(ExplainFormat::Text) => profiler
                .format_text(self.ea.options.io)
                .lines()
                .map(str::to_owned)
                .collect(),
            None | Some(ExplainFormat::Tree) => profiler
                .format_tree(self.ea.options.io)
                .lines()
                .map(str::to_owned)
                .collect(),
        };
        Ok(lines)
    }

    fn drain_inner(&mut self, rt: &mut Runtime, profiler: &Arc<QueryProfiler>) -> Result<()> {
        if is_dml_root(&self.ea.inner) {
            let storage = self.storage.take().ok_or_else(|| {
                coordinator_types::Error::internal(
                    "EXPLAIN ANALYZE DML requires writable StorageSet",
                )
            })?;
            let (op, detail, notes) = describe_plan_node(&self.ea.inner, self.catalog);
            let est = profiler.estimated_rows_for(&self.ea.inner);
            let scope = profiler.begin_node(op, detail, false, est);
            for note in notes {
                scope.add_runtime_note(note);
            }
            let raw = build_dml(&self.ea.inner, self.catalog, storage, self.plan, &[])?;
            let node = scope.commit();
            let mut cursor = ProfiledRowCursor::wrap(raw, Arc::clone(profiler), node);
            while cursor.next_row(rt)?.is_some() {}
            return Ok(());
        }

        let env = if let Some(storage) = self.storage.take() {
            Env::new(self.catalog, storage.into_view(), self.plan).with_profiler(Some(profiler))
        } else if let Some(read_env) = self.read_env {
            read_env.with_profiler(Some(profiler))
        } else {
            return Err(coordinator_types::Error::internal(
                "EXPLAIN ANALYZE cursor executed twice",
            ));
        };

        if let Some(mut blocks) = crate::ops::block::build(&self.ea.inner, env, &[])? {
            while blocks.next_block(rt)?.is_some() {}
        } else {
            profiler.discard_since(0);
            let mut rows = build_cursor(&self.ea.inner, env, &[])?;
            while rows.next_row(rt)?.is_some() {}
        }
        Ok(())
    }
}

struct Explanation<'a> {
    lines: std::str::Lines<'a>,
    scans: std::slice::Iter<'a, SortingKeyScan>,
    probes: std::slice::Iter<'a, PlanNode>,
    counts: std::vec::IntoIter<String>,
    env: Env<'a>,
    outer: &'a [Value],
}

impl RowCursor for Explanation<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        loop {
            if let Some(line) = self.lines.next() {
                return Ok(Some(with_outer(self.outer, vec![Value::string(line)])));
            }
            if let Some(count) = self.counts.next() {
                return Ok(Some(with_outer(self.outer, vec![Value::string(count)])));
            }
            let Some(scan) = self.scans.next() else {
                let Some(probe) = self.probes.next() else {
                    return Ok(None);
                };
                rt.check_deadline()?;
                if matches!(probe, PlanNode::Limit { .. }) {
                    self.counts = super::ranked::explain(probe, self.env, rt)?.into_iter();
                    continue;
                }
                let Some((name, stats)) = candidate_explain(probe, self.env, self.outer, rt)?
                else {
                    continue;
                };
                let selectivity = stats
                    .selectivity
                    .map(|value| format!(", estimated selectivity {value:.6}"))
                    .unwrap_or_default();
                return Ok(Some(with_outer(
                    self.outer,
                    vec![Value::string(format!(
                        "{name}: candidates {}, rescored {}, rows after post-filter {}, materialization granules {}, search rounds {}{}",
                        stats.candidates,
                        stats.rescored,
                        stats.after_filter,
                        stats.materialized_granules,
                        stats.search_rounds,
                        selectivity
                    ))],
                )));
            };
            if scan.vector.is_some() || scan.text.is_some() {
                continue;
            }
            rt.check_deadline()?;
            let def = resolve_base_table(self.env.catalog, scan.db, &scan.table)?;
            let settings = rt.query_settings().clone();
            let bm25_global_stats = rt.bm25_global_stats().cloned();
            let mut ctx = EvalCtx {
                rt,
                env: self.env,
                outer: self.outer,
            };
            let Some(prepared) = prepare_scan(
                scan,
                &mut ctx,
                self.outer,
                &settings,
                Some(def),
                bm25_global_stats.as_deref(),
            )?
            else {
                continue;
            };
            let ranges = prepared.ranges();
            let grouped = scan.aggregate_projection.as_deref();
            let base_columns = grouped.map(|plan| plan.base_columns());
            let request = ScanRequest {
                columns: base_columns.as_deref().or(scan.columns.as_deref()),
                prewhere: scan.prewhere.as_ref(),
                key_ranges: &ranges,
                projection_ranges: &prepared.projection_ranges(),
                indexes: &scan.indexes,
                partition_filter: &scan.partition_filter,
                vector: prepared.vector(),
                text: prepared.text(),
                qbit: prepared.qbit(),
                null_maps: &scan.null_maps,
                lengths: &scan.lengths,
                probe_read_ahead: false,
                include_row_locator: false,
                runtime_filters: &[],
                metrics: None,
                final_merge: scan.final_merge,
            };
            let table = self.env.storage.table(self.env.catalog, scan.db, def)?;
            let read = self.env.storage.read(scan.db)?;
            let mut layouts = Vec::new();
            if !request.projection_ranges.is_empty() || grouped.is_some() {
                let ids = grouped.map(|plan| plan.ids()).unwrap_or_default();
                layouts = layout_lines(def, table.explain_projections(read, &request, &ids)?);
            }
            layouts.extend(
                table
                    .explain_indexes(&read, request)?
                    .into_iter()
                    .map(|index| {
                        if scan.vector.is_some() || scan.qbit.is_some() {
                            format!(
                                "Vector index {}.{}: candidates {} (from {} granules)",
                                scan.table, index.name, index.after, index.before
                            )
                        } else {
                            format!(
                                "Index {}.{}: granules {} -> {}",
                                scan.table, index.name, index.before, index.after
                            )
                        }
                    }),
            );
            self.counts = layouts.into_iter();
        }
    }
}

pub(super) fn layout_lines(
    def: &coordinator_catalog::TableDef,
    parts: Vec<(Option<u128>, u64)>,
) -> Vec<String> {
    parts
        .into_iter()
        .map(|(id, count)| {
            let unit = if count == 1 { "part" } else { "parts" };
            if let Some(projection) =
                id.and_then(|id| def.projections().iter().find(|p| p.id == id))
            {
                format!(
                    "Projection {}.{}: {} {unit}",
                    def.name, projection.name, count
                )
            } else {
                format!("Base layout {}: {} {unit}", def.name, count)
            }
        })
        .collect()
}
