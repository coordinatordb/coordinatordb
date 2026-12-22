/*! Inspect index pruning and actual vector candidate phases on the query's snapshot. */

use coordinator_plan::{PlanNode, SortingKeyScan};
use coordinator_storage::ScanRequest;
use coordinator_types::{Result, Row, Value};

use super::{parallel::candidate_explain, scan::prepare_scan, with_outer};
use crate::{RowCursor, Runtime, context::EvalCtx, env::Env, row::resolve_base_table};

/** Produce plan lines followed by per-table index statistics from the same read snapshot. */
pub(crate) fn rows<'a>(
    text: &'a str,
    scans: &'a [SortingKeyScan],
    probes: &'a [PlanNode],
    env: Env<'a>,
    outer: &'a [Value],
) -> Box<dyn RowCursor + 'a> {
    Box::new(Explanation {
        lines: text.lines(),
        scans: scans.iter(),
        probes: probes.iter(),
        counts: Vec::new().into_iter(),
        env,
        outer,
    })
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
            let settings = rt.query_settings().clone();
            let mut ctx = EvalCtx {
                rt,
                env: self.env,
                outer: self.outer,
            };
            let Some(prepared) = prepare_scan(scan, &mut ctx, self.outer, &settings)? else {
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
            };
            let def = resolve_base_table(self.env.catalog, scan.db, &scan.table)?;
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
