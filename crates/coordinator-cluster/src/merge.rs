/*!
 * Distributed `SELECT` query rewriting and cross-peer result merging.
 *
 * For supported single-table `SELECT` queries, [`MergePlan::plan`] rewrites the SQL sent
 * to each node (pushing down filters, top-K `LIMIT + OFFSET`, hidden `ORDER BY` sort
 * keys, and partial aggregate projections) and [`MergePlan::merge`] combines the partial
 * [`QueryResult`]s returned by the local node and all live remote peers.
 *
 * Unsupported cross-node shapes (joins, window functions, `HAVING`, `FROM` subqueries,
 * compound set operations over distributed tables, and locale-collated `ORDER BY`) fail
 * explicitly with [`ErrorCode::UnsupportedFeature`] instead of returning silently
 * incomplete answers.
 */

use crate::gather::{ChunkedResultStream, GatherStream};
use crate::gather::{GatherSortKey, GatherSpec};
use crate::transport::LocalBlockStream;
use coordinator_memory::{MemoryTracker, Reservation};
use coordinator_sql::{
    BinaryOp, Distinct, Expr, FunctionArgs, InRhs, JoinTree, Layout, Limit, Literal, NullsOrder,
    NumberValue, OrderingTerm, ResultColumn, Select, SelectBody, SelectCore,
    SortOrder as SqlSortOrder, TableOrSubquery, UnaryOp, format_expr, format_select,
};
use coordinator_types::{
    AGGREGATE_SPELLINGS, Collation, DataType, Error, ErrorCode, I256, QueryResult, Result, Row,
    SortOrder, Value, decimal_to_f64,
};
use std::collections::{HashMap, HashSet};

/** Hidden column prefix appended for sort keys that do not appear in the SELECT list. */
const HIDDEN_SORT_PREFIX: &str = "__cdb_sort_";
/** Hidden column prefix appended for GROUP BY keys absent from the SELECT list. */
const HIDDEN_GROUP_PREFIX: &str = "__cdb_grp_";
/** Hidden column prefix appended for algebraic aggregates referenced only in `HAVING`. */
const HIDDEN_HAVING_PREFIX: &str = "__cdb_hav_";
/** Hidden column name appended to ungrouped aggregates so zero-row nodes are skipped. */
const HIDDEN_COUNT_COL: &str = "__cdb_row_cnt";

/** A rewritten node query paired with the instructions to merge partial peer results. */
#[derive(Debug, Clone)]
pub(crate) struct MergePlan {
    /** Rewritten SQL to run on the local node and every live peer. */
    pub node_sql: String,
    strategy: MergeStrategy,
}

#[derive(Debug, Clone)]
enum MergeStrategy {
    Rows {
        distinct: bool,
        sort_keys: Vec<RowSortSpec>,
        hidden_sort_count: usize,
        offset: usize,
        limit: Option<usize>,
    },
    Aggregate {
        /**
         * Output descriptors: `0..visible_outputs` are the visible SELECT columns;
         * `visible_outputs..` are hidden algebraic aggregates/group keys needed only to
         * evaluate `having` after partial groups are merged across shards.
         */
        outputs: Vec<AggOutputSpec>,
        /** Number of leading entries in `outputs` emitted in the final query result. */
        visible_outputs: usize,
        /** Indices in the node result row that form the GROUP BY key (empty when ungrouped). */
        group_key_indices: Vec<usize>,
        /** Index of the hidden `count()` column when ungrouped, to ignore empty nodes. */
        ungrouped_count_index: Option<usize>,
        /** Optional compiled `HAVING` filter evaluated after partial groups are merged. */
        having: Option<HavingExpr>,
        /** Post-merge ORDER BY on the finalized visible output columns. */
        sort_keys: Vec<AggSortSpec>,
        distinct: bool,
        offset: usize,
        limit: Option<usize>,
    },
}

/** Post-merge `HAVING` expression evaluated over finalized group columns. */
#[derive(Debug, Clone)]
enum HavingExpr {
    /** Index into finalized `outputs` (visible or hidden). */
    Output(usize),
    /** Constant scalar value (`NULL`, `Bool`, `Int64`, `UInt64`, `Float64`, `String`). */
    Literal(Value),
    UnaryNeg(Box<HavingExpr>),
    Not(Box<HavingExpr>),
    IsNull(Box<HavingExpr>),
    NotNull(Box<HavingExpr>),
    Binary {
        op: BinaryOp,
        left: Box<HavingExpr>,
        right: Box<HavingExpr>,
    },
    Between {
        negated: bool,
        subject: Box<HavingExpr>,
        low: Box<HavingExpr>,
        high: Box<HavingExpr>,
    },
    InList {
        negated: bool,
        subject: Box<HavingExpr>,
        items: Vec<HavingExpr>,
    },
}

#[derive(Debug, Clone)]
struct RowSortSpec {
    target: SortTarget,
    order: SortOrder,
}

#[derive(Debug, Clone)]
enum SortTarget {
    VisibleIndex(usize),
    ByName(String),
    Hidden(usize),
}

#[derive(Debug, Clone)]
struct AggSortSpec {
    output_index: usize,
    order: SortOrder,
}

#[derive(Debug, Clone)]
struct AggOutputSpec {
    name: String,
    kind: AggOutputKind,
}

#[derive(Debug, Clone, Copy)]
enum AggOutputKind {
    /** Group-key or constant expression passed through from partial column `node_idx`. */
    GroupKey { node_idx: usize },
    /** `count()` / `count(*)` / `count(expr)` merged by summing counts. */
    Count { node_idx: usize },
    /** `sum(expr)` merged by summing non-null partial sums. */
    Sum { node_idx: usize },
    /** `min(expr)` merged by taking the smallest non-null partial value. */
    Min { node_idx: usize },
    /** `max(expr)` merged by taking the largest non-null partial value. */
    Max { node_idx: usize },
    /** `avg(expr)` rewritten to `(sum(expr), count(expr))` on each node. */
    Avg { sum_idx: usize, count_idx: usize },
}

impl MergePlan {
    /**
     * Attempt to build a Level-1 fast-path [`MergePlan`].
     *
     * Returns `Ok(None)` when `select` uses a SQL shape that requires Level-2 distributed
     * execution (`JOIN`, CTE, subqueries, window functions, compound queries, complex
     * aggregates/expressions, or locale-collated sorting), while propagating genuine
     * planning errors.
     */
    pub(crate) fn try_plan(select: &Select) -> Result<Option<Self>> {
        match Self::plan(select) {
            Ok(plan) => Ok(Some(plan)),
            Err(err) if err.error_code() == ErrorCode::UnsupportedFeature => Ok(None),
            Err(err) => Err(err),
        }
    }

    /**
     * Build a distributed [`MergePlan`] for a `SELECT` statement that reads user table(s).
     *
     * # Errors
     *
     * Returns [`ErrorCode::UnsupportedFeature`] when the query uses a cross-node feature
     * not supported in peer mode (joins, window functions, `HAVING`, `FROM` subqueries,
     * compound queries, unsupported aggregates, or non-literal `LIMIT`/`OFFSET`).
     */
    pub(crate) fn plan(select: &Select) -> Result<Self> {
        let mut current = select;
        let top_settings = select.settings.clone();
        let mut with_clause = select.with.clone();
        loop {
            match &current.body {
                SelectBody::Paren(inner) => {
                    if with_clause.is_none() {
                        with_clause = inner.with.clone();
                    }
                    current = inner;
                }
                SelectBody::Compound { .. } => {
                    return Err(unsupported(
                        "compound SELECT (UNION/INTERSECT/EXCEPT) across distributed peers is not supported yet",
                    ));
                }
                SelectBody::Select(core) => {
                    return plan_core(core, with_clause, top_settings);
                }
            }
        }
    }

    /** Human-readable operator summary for distributed `EXPLAIN ANALYZE` (`distributed_level1`). */
    pub(crate) fn describe_level1(&self) -> String {
        match &self.strategy {
            MergeStrategy::Rows {
                distinct,
                sort_keys,
                limit,
                ..
            } => {
                let mut desc = if *distinct {
                    "ScatterScan -> DistinctMerge".to_owned()
                } else if !sort_keys.is_empty() {
                    "ScatterScan -> KWayMerge".to_owned()
                } else {
                    "ScatterScan -> Gather".to_owned()
                };
                if let Some(lim) = limit {
                    desc.push_str(&format!(" (LIMIT {lim})"));
                }
                desc
            }
            MergeStrategy::Aggregate {
                group_key_indices,
                having,
                limit,
                ..
            } => {
                let mut desc = if group_key_indices.is_empty() {
                    "ScatterAggregate(Global) -> FinalMerge".to_owned()
                } else {
                    format!(
                        "ScatterAggregate(keys={}) -> FinalMerge",
                        group_key_indices.len()
                    )
                };
                if having.is_some() {
                    desc.push_str(" -> Having");
                }
                if let Some(lim) = limit {
                    desc.push_str(&format!(" (LIMIT {lim})"));
                }
                desc
            }
        }
    }

    /**
     * Resolve this plan into a streaming [`GatherSpec`] when it is a non-DISTINCT row
     * merge (`MergeStrategy::Rows { distinct: false, .. }`), enabling O(1) / O(K)
     * streaming execution without materializing shard results.
     */
    pub(crate) fn stream_gather_spec(&self, columns: &[String]) -> Result<Option<GatherSpec>> {
        let MergeStrategy::Rows {
            distinct: false,
            sort_keys,
            hidden_sort_count,
            offset,
            limit,
        } = &self.strategy
        else {
            return Ok(None);
        };
        let total_cols = columns.len();
        if *hidden_sort_count > total_cols {
            return Err(Error::internal(
                "peer result has fewer columns than expected hidden sort keys",
            ));
        }
        let visible_cols = total_cols - *hidden_sort_count;
        let mut resolved = Vec::with_capacity(sort_keys.len());
        for spec in sort_keys {
            let col_index = match &spec.target {
                SortTarget::VisibleIndex(i) => {
                    if *i >= visible_cols {
                        return Err(Error::internal(
                            "ORDER BY column index out of bounds in peer merge",
                        ));
                    }
                    *i
                }
                SortTarget::ByName(name) => columns[..visible_cols]
                    .iter()
                    .position(|c| c.eq_ignore_ascii_case(name))
                    .ok_or_else(|| {
                        Error::internal(format!(
                            "ORDER BY alias '{name}' not found in peer result columns"
                        ))
                    })?,
                SortTarget::Hidden(h) => visible_cols + *h,
            };
            resolved.push(GatherSortKey {
                col_index,
                order: spec.order,
            });
        }
        Ok(Some(GatherSpec {
            sort_keys: resolved,
            hidden_sort_count: *hidden_sort_count,
            offset: *offset,
            limit: *limit,
        }))
    }

    /**
     * Stream and merge live shard [`LocalBlockStream`]s without collecting `Vec<QueryResult>`.
     *
     * - Non-`DISTINCT` row plans stream directly through [`GatherStream`] (O(1) unsorted or
     *   O(K) k-way sorted merge with early `LIMIT` cancellation).
     * - `DISTINCT` and `Aggregate` plans consume one block at a time into memory-tracked
     *   state (`Reservation`) and yield chunked [`Block`]s via [`ChunkedResultStream`].
     */
    pub(crate) fn merge_streams<'a>(
        &self,
        mut streams: Vec<Box<dyn LocalBlockStream + 'a>>,
        memory_limit_bytes: u64,
    ) -> Result<Box<dyn LocalBlockStream + 'a>> {
        let Some(first_meta) = streams.iter().find(|s| !s.columns().is_empty()) else {
            return Ok(Box::new(ChunkedResultStream::new(QueryResult {
                columns: Vec::new(),
                types: Vec::new(),
                rows: Vec::new(),
            })));
        };
        let columns = first_meta.columns().to_vec();
        let types = first_meta.types().to_vec();

        if let Some(gather_spec) = self.stream_gather_spec(&columns)? {
            return Ok(Box::new(GatherStream::new(
                columns,
                types,
                streams,
                gather_spec,
                None,
            )));
        }

        let tracker = if memory_limit_bytes > 0 {
            MemoryTracker::new(memory_limit_bytes)
        } else {
            MemoryTracker::unlimited()
        };
        let mut held = Reservation::new(&tracker);

        let merged = match &self.strategy {
            MergeStrategy::Rows {
                distinct,
                sort_keys,
                hidden_sort_count,
                offset,
                limit,
            } => {
                // Consume blocks incrementally with memory accounting; DISTINCT deduplicates on the fly.
                let total_cols = columns.len();
                if *hidden_sort_count > total_cols {
                    return Err(Error::internal(
                        "peer result has fewer columns than expected hidden sort keys",
                    ));
                }
                let visible_cols = total_cols - *hidden_sort_count;
                let mut resolved_sort = Vec::with_capacity(sort_keys.len());
                for spec in sort_keys {
                    let idx = match &spec.target {
                        SortTarget::VisibleIndex(i) => {
                            if *i >= visible_cols {
                                return Err(Error::internal(
                                    "ORDER BY column index out of bounds in peer merge",
                                ));
                            }
                            *i
                        }
                        SortTarget::ByName(name) => columns[..visible_cols]
                            .iter()
                            .position(|c| c.eq_ignore_ascii_case(name))
                            .ok_or_else(|| {
                                Error::internal(format!(
                                    "ORDER BY alias '{name}' not found in peer result columns"
                                ))
                            })?,
                        SortTarget::Hidden(h) => visible_cols + *h,
                    };
                    resolved_sort.push((idx, spec.order));
                }

                let mut seen: HashSet<Row> = HashSet::new();
                let mut rows: Vec<Row> = Vec::new();
                let defer_distinct =
                    *distinct && *hidden_sort_count > 0 && !resolved_sort.is_empty();
                for stream in &mut streams {
                    if !stream.columns().is_empty() && stream.columns().len() != total_cols {
                        return Err(Error::new(
                            ErrorCode::ProtocolError,
                            format!(
                                "peer returned {} columns, expected {total_cols}",
                                stream.columns().len()
                            ),
                        ));
                    }
                    while let Some(block) = stream.next_block()? {
                        if block.rows() == 0 {
                            continue;
                        }
                        if block.columns().len() != total_cols {
                            return Err(Error::new(
                                ErrorCode::ProtocolError,
                                format!(
                                    "peer returned block with {} columns, expected {total_cols}",
                                    block.columns().len()
                                ),
                            ));
                        }
                        for mut row in block.to_rows()? {
                            if *distinct && !defer_distinct {
                                let dedup_key = if *hidden_sort_count > 0 {
                                    canonical_key_row(&row[..visible_cols])
                                } else {
                                    canonical_key_row(&row)
                                };
                                if !seen.insert(dedup_key) {
                                    continue;
                                }
                            }
                            let est = (row.len() as u64).saturating_mul(32);
                            held.grow(est)?;
                            if *hidden_sort_count > 0 && resolved_sort.is_empty() {
                                row.truncate(visible_cols);
                            }
                            rows.push(row);
                        }
                    }
                }
                if !resolved_sort.is_empty() {
                    rows.sort_by(|a, b| compare_rows(a, b, &types, &resolved_sort));
                    if *hidden_sort_count > 0 {
                        for row in &mut rows {
                            row.truncate(visible_cols);
                        }
                    }
                    if defer_distinct {
                        rows.retain(|row| seen.insert(canonical_key_row(row)));
                    }
                }
                let out_cols = columns[..visible_cols].to_vec();
                let out_types = types[..visible_cols].to_vec();
                QueryResult {
                    columns: out_cols,
                    types: out_types,
                    rows: apply_offset_limit(rows, *offset, *limit),
                }
            }
            MergeStrategy::Aggregate {
                outputs,
                visible_outputs,
                group_key_indices,
                ungrouped_count_index,
                having,
                sort_keys,
                distinct,
                offset,
                limit,
            } => merge_aggregates_streaming(
                &mut streams,
                &types,
                outputs,
                *visible_outputs,
                group_key_indices,
                *ungrouped_count_index,
                having.as_ref(),
                sort_keys,
                *distinct,
                *offset,
                *limit,
                &mut held,
            )?,
        };
        Ok(Box::new(ChunkedResultStream::new(merged)))
    }

    #[cfg(test)]
    /**
     * Merge the partial [`QueryResult`]s returned by the local node and all live peers.
     *
     * The local node's result should appear first in `partials` so column names and types
     * are preserved even when remote peers are skipped.
     */
    pub(crate) fn merge(&self, partials: Vec<QueryResult>) -> Result<QueryResult> {
        match &self.strategy {
            MergeStrategy::Rows {
                distinct,
                sort_keys,
                hidden_sort_count,
                offset,
                limit,
            } => merge_rows(
                partials,
                *distinct,
                sort_keys,
                *hidden_sort_count,
                *offset,
                *limit,
            ),
            MergeStrategy::Aggregate {
                outputs,
                visible_outputs,
                group_key_indices,
                ungrouped_count_index,
                having,
                sort_keys,
                distinct,
                offset,
                limit,
            } => merge_aggregates(
                partials,
                outputs,
                *visible_outputs,
                group_key_indices,
                *ungrouped_count_index,
                having.as_ref(),
                sort_keys,
                *distinct,
                *offset,
                *limit,
            ),
        }
    }
}

fn plan_core(
    core: &SelectCore,
    with_clause: Option<coordinator_sql::With>,
    settings: Vec<coordinator_sql::Setting>,
) -> Result<MergePlan> {
    let SelectCore::Query {
        distinct,
        columns,
        from,
        array_joins,
        where_clause,
        group_by,
        group_by_modifiers,
        having,
        windows,
        qualify,
        order_by,
        interpolate,
        limit_by,
        limit,
    } = core
    else {
        return Err(unsupported(
            "VALUES query cannot be merged as a distributed SELECT",
        ));
    };

    if matches!(distinct, Distinct::On(_))
        || !array_joins.is_empty()
        || qualify.is_some()
        || interpolate.is_some()
        || order_by.iter().any(|t| t.with_fill.is_some())
        || limit_by.is_some()
        || limit.as_ref().is_some_and(|l| l.with_ties)
        || columns.iter().any(|c| {
            matches!(
                c,
                ResultColumn::Star(mods) | ResultColumn::TableStar(_, mods) if !mods.is_empty()
            )
        })
    {
        return Err(unsupported(
            "QUALIFY, DISTINCT ON, LIMIT BY, WITH TIES, WITH FILL/INTERPOLATE, and * EXCLUDE/REPLACE use distributed execution",
        ));
    }

    if group_by_modifiers.any() {
        return Err(unsupported(
            "WITH ROLLUP/CUBE/TOTALS across distributed peers uses distributed execution",
        ));
    }
    let mut plain_group_by = Vec::with_capacity(group_by.len());
    for elem in group_by {
        let Some(expr) = elem.as_plain_expr() else {
            return Err(unsupported(
                "GROUPING SETS, ROLLUP, and CUBE across distributed peers use distributed execution",
            ));
        };
        plain_group_by.push(expr.clone());
    }
    let group_by = &plain_group_by;

    if with_clause.is_some() {
        return Err(unsupported(
            "WITH (CTE) across distributed peers is not supported yet",
        ));
    }

    if let Some(from_clause) = from {
        validate_from_clause(from_clause)?;
    }

    if !windows.is_empty()
        || columns.iter().any(result_column_has_window)
        || where_clause.as_ref().is_some_and(expr_has_window)
        || group_by.iter().any(expr_has_window)
        || having.as_ref().is_some_and(expr_has_window)
        || order_by.iter().any(|o| expr_has_window(&o.expr))
    {
        return Err(unsupported(
            "window functions across distributed peers are not supported yet",
        ));
    }

    if columns.iter().any(result_column_has_subquery)
        || where_clause.as_ref().is_some_and(expr_has_subquery)
        || group_by.iter().any(expr_has_subquery)
        || having.as_ref().is_some_and(expr_has_subquery)
        || order_by.iter().any(|o| expr_has_subquery(&o.expr))
    {
        return Err(unsupported(
            "subqueries across distributed peers are not supported yet",
        ));
    }

    let (limit_val, offset_val) = parse_limit_offset(limit.as_deref())?;

    let is_aggregate = !group_by.is_empty()
        || having.is_some()
        || columns.iter().any(result_column_has_aggregate)
        || order_by.iter().any(|o| expr_has_aggregate(&o.expr));

    if is_aggregate {
        plan_aggregate_query(
            *distinct == Distinct::Distinct,
            columns,
            from,
            where_clause,
            group_by,
            having,
            order_by,
            limit_val,
            offset_val,
            with_clause,
            settings,
        )
    } else {
        plan_row_query(
            *distinct == Distinct::Distinct,
            columns,
            from,
            where_clause,
            order_by,
            limit_val,
            offset_val,
            with_clause,
            settings,
        )
    }
}

#[allow(clippy::too_many_arguments)]
fn plan_row_query(
    is_distinct: bool,
    columns: &[ResultColumn],
    from: &Option<coordinator_sql::FromClause>,
    where_clause: &Option<Expr>,
    order_by: &[OrderingTerm],
    limit_val: Option<usize>,
    offset_val: usize,
    with_clause: Option<coordinator_sql::With>,
    settings: Vec<coordinator_sql::Setting>,
) -> Result<MergePlan> {
    let mut node_columns = columns.to_vec();
    let mut sort_keys = Vec::with_capacity(order_by.len());
    let mut hidden_sort_count = 0usize;

    let has_star = columns
        .iter()
        .any(|c| matches!(c, ResultColumn::Star(_) | ResultColumn::TableStar(_, _)));

    for term in order_by {
        let sort_order = to_sort_order(term)?;
        let target = resolve_row_sort_target(&term.expr, columns, has_star);
        let target = match target {
            Some(found) => found,
            None => {
                // Never append an unresolved integer ordinal as a synthetic hidden column:
                // doing so widens the shard SELECT list and can make invalid SQL like
                // `SELECT a, b FROM t ORDER BY 3` silently succeed on shards.
                if is_ordinal_literal(&term.expr) {
                    return Err(unsupported(
                        "ORDER BY ordinal is out of range for Level-1 peer merge",
                    ));
                }
                let hidden_idx = hidden_sort_count;
                hidden_sort_count += 1;
                node_columns.push(ResultColumn::Expr {
                    expr: term.expr.clone(),
                    alias: Some(format!("{HIDDEN_SORT_PREFIX}{hidden_idx}")),
                });
                SortTarget::Hidden(hidden_idx)
            }
        };
        sort_keys.push(RowSortSpec {
            target,
            order: sort_order,
        });
    }

    // Push top-K (`limit + offset`) down to each peer unless DISTINCT is active.
    let node_limit = if is_distinct {
        None
    } else {
        limit_val.map(|lim| {
            let take = lim.saturating_add(offset_val);
            Box::new(Limit {
                limit: Some(Expr::Literal(Literal::number(take as u64))),
                offset: None,
                with_ties: false,
            })
        })
    };

    let node_select = Select {
        with: with_clause,
        body: SelectBody::Select(SelectCore::Query {
            distinct: if is_distinct {
                Distinct::Distinct
            } else {
                Distinct::All
            },
            columns: node_columns,
            from: from.clone(),
            array_joins: Vec::new(),
            where_clause: where_clause.clone(),
            group_by: Vec::new(),
            group_by_modifiers: coordinator_sql::GroupByModifiers::default(),
            having: None,
            windows: Vec::new(),
            qualify: None,
            order_by: order_by.to_vec(),
            interpolate: None,
            limit_by: None,
            limit: node_limit,
        }),
        settings,
    };

    Ok(MergePlan {
        node_sql: format_select(&node_select, Layout::OneLine),
        strategy: MergeStrategy::Rows {
            distinct: is_distinct,
            sort_keys,
            hidden_sort_count,
            offset: offset_val,
            limit: limit_val,
        },
    })
}

#[allow(clippy::too_many_arguments)]
fn plan_aggregate_query(
    is_distinct: bool,
    columns: &[ResultColumn],
    from: &Option<coordinator_sql::FromClause>,
    where_clause: &Option<Expr>,
    group_by: &[Expr],
    having: &Option<Expr>,
    order_by: &[OrderingTerm],
    limit_val: Option<usize>,
    offset_val: usize,
    with_clause: Option<coordinator_sql::With>,
    settings: Vec<coordinator_sql::Setting>,
) -> Result<MergePlan> {
    let mut node_columns: Vec<ResultColumn> = Vec::new();
    let mut outputs: Vec<AggOutputSpec> = Vec::with_capacity(columns.len());
    // Track which node column index corresponds to each group-by expression.
    let mut expr_to_node_idx: Vec<(Expr, usize)> = Vec::new();
    // Track visible and hidden output expressions so HAVING can reuse already-projected columns.
    let mut expr_to_output_idx: Vec<(Expr, usize)> = Vec::new();

    for col in columns {
        let ResultColumn::Expr { expr, alias } = col else {
            return Err(unsupported(
                "wildcard (*) in distributed aggregate SELECT is not supported",
            ));
        };
        let out_name = alias.clone().unwrap_or_else(|| format_expr(expr));

        if let Some(agg) = parse_supported_aggregate(expr)? {
            let out_idx = outputs.len();
            push_agg_output(
                &mut node_columns,
                &mut outputs,
                expr,
                alias.clone(),
                out_name,
                agg,
            );
            expr_to_output_idx.push((expr.clone(), out_idx));
        } else {
            if expr_has_aggregate(expr) {
                return Err(unsupported(
                    "complex aggregate expressions across distributed peers are not supported yet",
                ));
            }
            let node_idx = node_columns.len();
            let out_idx = outputs.len();
            node_columns.push(ResultColumn::Expr {
                expr: expr.clone(),
                alias: alias.clone(),
            });
            expr_to_node_idx.push((expr.clone(), node_idx));
            expr_to_output_idx.push((expr.clone(), out_idx));
            outputs.push(AggOutputSpec {
                name: out_name,
                kind: AggOutputKind::GroupKey { node_idx },
            });
        }
    }
    let visible_outputs = outputs.len();

    // Ensure every GROUP BY expression is projected by the node query so groups merge cleanly.
    // Ordinals (1-based positions) and SELECT aliases are resolved against the original SELECT
    // list so `avg()` column expansion cannot shift `GROUP BY <n>` and ordinal literals are
    // never projected as constant group keys.
    let mut group_key_indices = Vec::with_capacity(group_by.len());
    let mut node_group_by = Vec::with_capacity(group_by.len());
    for (g_pos, g_expr) in group_by.iter().enumerate() {
        if let Some((resolved_node_idx, resolved_expr)) =
            resolve_group_by_target(g_expr, columns, &outputs[..visible_outputs])
        {
            group_key_indices.push(resolved_node_idx);
            node_group_by.push(resolved_expr);
        } else if let Some((_, existing_idx)) = expr_to_node_idx
            .iter()
            .find(|(e, _)| expr_matches_loosely(e, g_expr))
        {
            group_key_indices.push(*existing_idx);
            node_group_by.push(g_expr.clone());
        } else {
            // Unresolved bare integer ordinals (e.g. out-of-range `GROUP BY 2` or
            // `GROUP BY 1` targeting an aggregate) must fall back to the SQL binder
            // rather than appending a synthetic hidden column that makes them valid.
            if is_ordinal_literal(g_expr) {
                return Err(unsupported(
                    "GROUP BY ordinal is invalid for Level-1 peer merge",
                ));
            }
            let node_idx = node_columns.len();
            let hidden_alias = format!("{HIDDEN_GROUP_PREFIX}{g_pos}");
            node_columns.push(ResultColumn::Expr {
                expr: g_expr.clone(),
                alias: Some(hidden_alias.clone()),
            });
            expr_to_node_idx.push((g_expr.clone(), node_idx));
            group_key_indices.push(node_idx);
            node_group_by.push(g_expr.clone());
        }
    }

    // Compile `HAVING` into a post-merge predicate, appending hidden partial aggregates or
    // hidden group-key outputs to Stage 1 as needed.
    let compiled_having = match having {
        Some(expr) => Some(compile_having_expr(
            expr,
            columns,
            visible_outputs,
            &mut node_columns,
            &mut outputs,
            &expr_to_node_idx,
            &mut expr_to_output_idx,
        )?),
        None => None,
    };

    // For ungrouped aggregates, append a hidden `count()` column so nodes with 0 matching
    // rows do not pollute `min`/`max`/`sum`/`avg` with empty-table default values.
    let ungrouped_count_index = if group_by.is_empty() {
        let idx = node_columns.len();
        node_columns.push(ResultColumn::Expr {
            expr: Expr::Function {
                name: "count".to_owned(),
                params: Vec::new(),
                distinct: false,
                args: FunctionArgs::Empty,
                order_by: Vec::new(),
                within_group: false,
                null_treatment: None,
                filter: None,
                over: None,
            },
            alias: Some(HIDDEN_COUNT_COL.to_owned()),
        });
        Some(idx)
    } else {
        None
    };

    // Resolve post-merge ORDER BY against the visible output columns.
    let mut sort_keys = Vec::with_capacity(order_by.len());
    for term in order_by {
        let sort_order = to_sort_order(term)?;
        let output_index = resolve_agg_sort_target(&term.expr, columns, &outputs[..visible_outputs])
            .ok_or_else(|| {
                unsupported(
                    "ORDER BY in a distributed aggregate query must reference a selected column or alias",
                )
            })?;
        sort_keys.push(AggSortSpec {
            output_index,
            order: sort_order,
        });
    }

    let node_select = Select {
        with: with_clause,
        body: SelectBody::Select(SelectCore::Query {
            distinct: Distinct::All,
            columns: node_columns,
            from: from.clone(),
            array_joins: Vec::new(),
            where_clause: where_clause.clone(),
            group_by: node_group_by
                .into_iter()
                .map(coordinator_sql::GroupingElement::Expr)
                .collect(),
            group_by_modifiers: coordinator_sql::GroupByModifiers::default(),
            having: None,
            windows: Vec::new(),
            qualify: None,
            order_by: Vec::new(),
            interpolate: None,
            limit_by: None,
            limit: None,
        }),
        settings,
    };

    Ok(MergePlan {
        node_sql: format_select(&node_select, Layout::OneLine),
        strategy: MergeStrategy::Aggregate {
            outputs,
            visible_outputs,
            group_key_indices,
            ungrouped_count_index,
            having: compiled_having,
            sort_keys,
            distinct: is_distinct,
            offset: offset_val,
            limit: limit_val,
        },
    })
}

#[cfg(test)]
fn merge_rows(
    partials: Vec<QueryResult>,
    distinct: bool,
    sort_keys: &[RowSortSpec],
    hidden_sort_count: usize,
    offset: usize,
    limit: Option<usize>,
) -> Result<QueryResult> {
    let Some(first_meta) = partials.iter().find(|r| !r.columns.is_empty()) else {
        return Ok(QueryResult {
            columns: Vec::new(),
            types: Vec::new(),
            rows: Vec::new(),
        });
    };

    let mut columns = first_meta.columns.clone();
    let mut types = first_meta.types.clone();
    let total_cols = columns.len();
    if hidden_sort_count > total_cols {
        return Err(Error::internal(
            "peer result has fewer columns than expected hidden sort keys",
        ));
    }
    let visible_cols = total_cols - hidden_sort_count;

    // Resolve each SortTarget to a concrete column index in the node result.
    let mut resolved_sort: Vec<(usize, SortOrder)> = Vec::with_capacity(sort_keys.len());
    for spec in sort_keys {
        let idx = match &spec.target {
            SortTarget::VisibleIndex(i) => {
                if *i >= visible_cols {
                    return Err(Error::internal(
                        "ORDER BY column index out of bounds in peer merge",
                    ));
                }
                *i
            }
            SortTarget::ByName(name) => columns[..visible_cols]
                .iter()
                .position(|c| c.eq_ignore_ascii_case(name))
                .ok_or_else(|| {
                    Error::internal(format!(
                        "ORDER BY alias '{name}' not found in peer result columns"
                    ))
                })?,
            SortTarget::Hidden(h) => visible_cols + *h,
        };
        resolved_sort.push((idx, spec.order));
    }

    let total_rows: usize = partials.iter().map(|r| r.rows.len()).sum();
    let mut rows: Vec<Row> = Vec::with_capacity(total_rows);
    for partial in partials {
        if partial.columns.is_empty() && partial.rows.is_empty() {
            continue;
        }
        if partial.columns.len() != total_cols {
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!(
                    "peer returned {} columns, expected {total_cols}",
                    partial.columns.len()
                ),
            ));
        }
        rows.extend(partial.rows);
    }

    if !resolved_sort.is_empty() {
        rows.sort_by(|a, b| compare_rows(a, b, &types, &resolved_sort));
    }

    if hidden_sort_count > 0 {
        columns.truncate(visible_cols);
        types.truncate(visible_cols);
        for row in &mut rows {
            row.truncate(visible_cols);
        }
    }

    if distinct {
        let mut seen: HashSet<Row> = HashSet::with_capacity(rows.len());
        rows.retain(|row| seen.insert(canonical_key_row(row)));
    }

    let rows = apply_offset_limit(rows, offset, limit);
    Ok(QueryResult {
        columns,
        types,
        rows,
    })
}

#[allow(clippy::too_many_arguments)]
fn merge_aggregates_streaming<'a>(
    streams: &mut [Box<dyn LocalBlockStream + 'a>],
    node_types: &[DataType],
    outputs: &[AggOutputSpec],
    visible_outputs: usize,
    group_key_indices: &[usize],
    ungrouped_count_index: Option<usize>,
    having: Option<&HavingExpr>,
    sort_keys: &[AggSortSpec],
    distinct: bool,
    offset: usize,
    limit: Option<usize>,
    held: &mut Reservation,
) -> Result<QueryResult> {
    let expected_node_cols = node_types.len();
    if visible_outputs > outputs.len() {
        return Err(Error::new(
            ErrorCode::ProtocolError,
            format!(
                "aggregate merge plan expects {visible_outputs} visible outputs, only {} defined",
                outputs.len()
            ),
        ));
    }
    let check_idx = |idx: usize| -> Result<()> {
        if idx >= expected_node_cols {
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!(
                    "peer returned {expected_node_cols} columns, missing aggregate column index {idx}"
                ),
            ));
        }
        Ok(())
    };
    if let Some(cnt_idx) = ungrouped_count_index {
        check_idx(cnt_idx)?;
    }
    for o in outputs {
        match o.kind {
            AggOutputKind::GroupKey { node_idx }
            | AggOutputKind::Count { node_idx }
            | AggOutputKind::Sum { node_idx }
            | AggOutputKind::Min { node_idx }
            | AggOutputKind::Max { node_idx } => check_idx(node_idx)?,
            AggOutputKind::Avg { sum_idx, count_idx } => {
                check_idx(sum_idx)?;
                check_idx(count_idx)?;
            }
        }
    }
    let all_types: Vec<DataType> = outputs
        .iter()
        .map(|o| match o.kind {
            AggOutputKind::GroupKey { node_idx }
            | AggOutputKind::Count { node_idx }
            | AggOutputKind::Sum { node_idx }
            | AggOutputKind::Min { node_idx }
            | AggOutputKind::Max { node_idx } => node_types[node_idx].clone(),
            AggOutputKind::Avg { sum_idx, .. } => {
                if node_types[sum_idx].holds_null() {
                    DataType::Float64.make_nullable()
                } else {
                    DataType::Float64
                }
            }
        })
        .collect();
    let out_columns: Vec<String> = outputs[..visible_outputs]
        .iter()
        .map(|o| o.name.clone())
        .collect();
    let out_types: Vec<DataType> = all_types[..visible_outputs].to_vec();

    if let Some(cnt_idx) = ungrouped_count_index {
        let mut states = init_agg_states(outputs, node_types);
        let mut any_non_empty = false;
        let mut first_empty_row: Option<Row> = None;
        for stream in streams.iter_mut() {
            if !stream.columns().is_empty() && stream.columns().len() != expected_node_cols {
                return Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!(
                        "peer returned {} columns, expected {expected_node_cols}",
                        stream.columns().len()
                    ),
                ));
            }
            while let Some(block) = stream.next_block()? {
                if block.rows() == 0 {
                    continue;
                }
                if block.columns().len() != expected_node_cols {
                    return Err(Error::new(
                        ErrorCode::ProtocolError,
                        format!(
                            "peer returned block with {} columns, expected {expected_node_cols}",
                            block.columns().len()
                        ),
                    ));
                }
                for row in block.to_rows()? {
                    let row_count = row[cnt_idx].as_u64().unwrap_or(0);
                    if row_count == 0 {
                        if first_empty_row.is_none() {
                            first_empty_row = Some(row);
                        }
                        continue;
                    }
                    any_non_empty = true;
                    accumulate_row(&mut states, outputs, node_types, &row);
                }
            }
        }
        let mut row = if !any_non_empty && let Some(empty_row) = first_empty_row {
            let mut out = Vec::with_capacity(outputs.len());
            for spec in outputs {
                let val = match spec.kind {
                    AggOutputKind::GroupKey { node_idx }
                    | AggOutputKind::Count { node_idx }
                    | AggOutputKind::Sum { node_idx }
                    | AggOutputKind::Min { node_idx }
                    | AggOutputKind::Max { node_idx } => empty_row[node_idx].clone(),
                    AggOutputKind::Avg { sum_idx, .. } => {
                        if node_types[sum_idx].holds_null() {
                            Value::Null
                        } else {
                            Value::Float64(f64::NAN)
                        }
                    }
                };
                out.push(val);
            }
            out
        } else {
            finalize_agg_states(states, outputs, node_types)
        };
        let mut rows = if having.is_none_or(|h| eval_having_bool(h, &row, &all_types)) {
            row.truncate(visible_outputs);
            vec![row]
        } else {
            Vec::new()
        };
        rows = apply_offset_limit(rows, offset, limit);
        return Ok(QueryResult {
            columns: out_columns,
            types: out_types,
            rows,
        });
    }

    let mut groups: HashMap<Vec<Value>, Vec<AggState>> = HashMap::new();
    let mut group_order: Vec<Vec<Value>> = Vec::new();
    for stream in streams.iter_mut() {
        if !stream.columns().is_empty() && stream.columns().len() != expected_node_cols {
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!(
                    "peer returned {} columns, expected {expected_node_cols}",
                    stream.columns().len()
                ),
            ));
        }
        while let Some(block) = stream.next_block()? {
            if block.rows() == 0 {
                continue;
            }
            if block.columns().len() != expected_node_cols {
                return Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!(
                        "peer returned block with {} columns, expected {expected_node_cols}",
                        block.columns().len()
                    ),
                ));
            }
            for row in block.to_rows()? {
                let key: Vec<Value> = group_key_indices
                    .iter()
                    .map(|&i| canonical_key_value(&row[i]))
                    .collect();
                let states = if let Some(existing) = groups.get_mut(&key) {
                    existing
                } else {
                    let est = ((key.len() + outputs.len()) as u64).saturating_mul(48);
                    held.grow(est)?;
                    group_order.push(key.clone());
                    let initial = init_agg_states(outputs, node_types);
                    groups.entry(key).or_insert(initial)
                };
                accumulate_row(states, outputs, node_types, &row);
            }
        }
    }

    let mut rows: Vec<Row> = Vec::with_capacity(group_order.len());
    for key in group_order {
        if let Some(states) = groups.remove(&key) {
            let mut finalized = finalize_agg_states(states, outputs, node_types);
            if having.is_none_or(|h| eval_having_bool(h, &finalized, &all_types)) {
                finalized.truncate(visible_outputs);
                rows.push(finalized);
            }
        }
    }

    if !sort_keys.is_empty() {
        let resolved: Vec<(usize, SortOrder)> = sort_keys
            .iter()
            .map(|s| (s.output_index, s.order))
            .collect();
        rows.sort_by(|a, b| compare_rows(a, b, &out_types, &resolved));
    }
    if distinct {
        let mut seen: HashSet<Row> = HashSet::with_capacity(rows.len());
        rows.retain(|row| seen.insert(canonical_key_row(row)));
    }
    let rows = apply_offset_limit(rows, offset, limit);
    Ok(QueryResult {
        columns: out_columns,
        types: out_types,
        rows,
    })
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn merge_aggregates(
    partials: Vec<QueryResult>,
    outputs: &[AggOutputSpec],
    visible_outputs: usize,
    group_key_indices: &[usize],
    ungrouped_count_index: Option<usize>,
    having: Option<&HavingExpr>,
    sort_keys: &[AggSortSpec],
    distinct: bool,
    offset: usize,
    limit: Option<usize>,
) -> Result<QueryResult> {
    let Some(first_meta) = partials.iter().find(|r| !r.columns.is_empty()) else {
        return Ok(QueryResult {
            columns: Vec::new(),
            types: Vec::new(),
            rows: Vec::new(),
        });
    };

    let node_types = first_meta.types.clone();
    let expected_node_cols = node_types.len();

    let all_types: Vec<DataType> = outputs
        .iter()
        .map(|o| match o.kind {
            AggOutputKind::GroupKey { node_idx }
            | AggOutputKind::Count { node_idx }
            | AggOutputKind::Sum { node_idx }
            | AggOutputKind::Min { node_idx }
            | AggOutputKind::Max { node_idx } => node_types[node_idx].clone(),
            AggOutputKind::Avg { sum_idx, .. } => {
                if node_types[sum_idx].holds_null() {
                    DataType::Float64.make_nullable()
                } else {
                    DataType::Float64
                }
            }
        })
        .collect();
    let out_columns: Vec<String> = outputs[..visible_outputs]
        .iter()
        .map(|o| o.name.clone())
        .collect();
    let out_types: Vec<DataType> = all_types[..visible_outputs].to_vec();

    if let Some(cnt_idx) = ungrouped_count_index {
        let mut row =
            merge_ungrouped_rows(partials, expected_node_cols, outputs, &node_types, cnt_idx)?;
        let mut rows = if having.is_none_or(|h| eval_having_bool(h, &row, &all_types)) {
            row.truncate(visible_outputs);
            vec![row]
        } else {
            Vec::new()
        };
        rows = apply_offset_limit(rows, offset, limit);
        return Ok(QueryResult {
            columns: out_columns,
            types: out_types,
            rows,
        });
    }

    // Grouped aggregation: merge partial groups by their group-key vector.
    let mut groups: HashMap<Vec<Value>, Vec<AggState>> = HashMap::new();
    let mut group_order: Vec<Vec<Value>> = Vec::new();

    for partial in partials {
        if partial.columns.is_empty() && partial.rows.is_empty() {
            continue;
        }
        if partial.columns.len() != expected_node_cols {
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!(
                    "peer returned {} columns, expected {expected_node_cols}",
                    partial.columns.len()
                ),
            ));
        }
        for row in partial.rows {
            let key: Vec<Value> = group_key_indices
                .iter()
                .map(|&i| canonical_key_value(&row[i]))
                .collect();
            let states = if let Some(existing) = groups.get_mut(&key) {
                existing
            } else {
                group_order.push(key.clone());
                let initial = init_agg_states(outputs, &node_types);
                groups.entry(key).or_insert(initial)
            };
            accumulate_row(states, outputs, &node_types, &row);
        }
    }

    let mut rows: Vec<Row> = Vec::with_capacity(group_order.len());
    for key in group_order {
        if let Some(states) = groups.remove(&key) {
            let mut finalized = finalize_agg_states(states, outputs, &node_types);
            if having.is_none_or(|h| eval_having_bool(h, &finalized, &all_types)) {
                finalized.truncate(visible_outputs);
                rows.push(finalized);
            }
        }
    }

    if !sort_keys.is_empty() {
        let resolved: Vec<(usize, SortOrder)> = sort_keys
            .iter()
            .map(|s| (s.output_index, s.order))
            .collect();
        rows.sort_by(|a, b| compare_rows(a, b, &out_types, &resolved));
    }

    if distinct {
        let mut seen: HashSet<Row> = HashSet::with_capacity(rows.len());
        rows.retain(|row| seen.insert(canonical_key_row(row)));
    }

    let rows = apply_offset_limit(rows, offset, limit);
    Ok(QueryResult {
        columns: out_columns,
        types: out_types,
        rows,
    })
}

#[cfg(test)]
fn merge_ungrouped_rows(
    partials: Vec<QueryResult>,
    expected_node_cols: usize,
    outputs: &[AggOutputSpec],
    node_types: &[DataType],
    cnt_idx: usize,
) -> Result<Row> {
    let mut states = init_agg_states(outputs, node_types);
    let mut any_non_empty = false;
    let mut first_empty_row: Option<Row> = None;

    for partial in partials {
        if partial.columns.is_empty() && partial.rows.is_empty() {
            continue;
        }
        if partial.columns.len() != expected_node_cols {
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!(
                    "peer returned {} columns, expected {expected_node_cols}",
                    partial.columns.len()
                ),
            ));
        }
        for row in partial.rows {
            let row_count = row[cnt_idx].as_u64().unwrap_or(0);
            if row_count == 0 {
                if first_empty_row.is_none() {
                    first_empty_row = Some(row);
                }
                continue;
            }
            any_non_empty = true;
            accumulate_row(&mut states, outputs, node_types, &row);
        }
    }

    if !any_non_empty && let Some(empty_row) = first_empty_row {
        let mut out = Vec::with_capacity(outputs.len());
        for spec in outputs {
            match spec.kind {
                AggOutputKind::GroupKey { node_idx }
                | AggOutputKind::Count { node_idx }
                | AggOutputKind::Sum { node_idx }
                | AggOutputKind::Min { node_idx }
                | AggOutputKind::Max { node_idx } => out.push(empty_row[node_idx].clone()),
                AggOutputKind::Avg { sum_idx, .. } => {
                    if node_types[sum_idx].holds_null() {
                        out.push(Value::Null);
                    } else {
                        out.push(Value::Float64(f64::NAN));
                    }
                }
            }
        }
        return Ok(out);
    }

    Ok(finalize_agg_states(states, outputs, node_types))
}

#[derive(Debug, Clone)]
enum AggState {
    GroupKey(Option<Value>),
    Count(u64),
    Sum(Option<Value>),
    Min(Option<Value>),
    Max(Option<Value>),
    Avg { sum: Option<f64>, count: u64 },
}

fn init_agg_states(outputs: &[AggOutputSpec], _node_types: &[DataType]) -> Vec<AggState> {
    outputs
        .iter()
        .map(|o| match o.kind {
            AggOutputKind::GroupKey { .. } => AggState::GroupKey(None),
            AggOutputKind::Count { .. } => AggState::Count(0),
            AggOutputKind::Sum { .. } => AggState::Sum(None),
            AggOutputKind::Min { .. } => AggState::Min(None),
            AggOutputKind::Max { .. } => AggState::Max(None),
            AggOutputKind::Avg { .. } => AggState::Avg {
                sum: None,
                count: 0,
            },
        })
        .collect()
}

fn accumulate_row(
    states: &mut [AggState],
    outputs: &[AggOutputSpec],
    node_types: &[DataType],
    row: &[Value],
) {
    for (state, spec) in states.iter_mut().zip(outputs.iter()) {
        match (state, spec.kind) {
            (AggState::GroupKey(slot), AggOutputKind::GroupKey { node_idx }) => {
                if slot.is_none() {
                    *slot = Some(row[node_idx].clone());
                }
            }
            (AggState::Count(acc), AggOutputKind::Count { node_idx }) => {
                *acc = acc.saturating_add(row[node_idx].as_u64().unwrap_or(0));
            }
            (AggState::Sum(acc), AggOutputKind::Sum { node_idx }) => {
                let val = &row[node_idx];
                if !val.is_null() {
                    *acc = Some(match acc.take() {
                        None => val.clone(),
                        Some(prev) => add_numeric_values(&prev, val),
                    });
                }
            }
            (AggState::Min(acc), AggOutputKind::Min { node_idx }) => {
                let val = &row[node_idx];
                if !val.is_null() {
                    let ty = &node_types[node_idx];
                    *acc = Some(match acc.take() {
                        None => val.clone(),
                        Some(prev) => {
                            if SortOrder::ASC.compare(ty, val, &prev).is_lt() {
                                val.clone()
                            } else {
                                prev
                            }
                        }
                    });
                }
            }
            (AggState::Max(acc), AggOutputKind::Max { node_idx }) => {
                let val = &row[node_idx];
                if !val.is_null() {
                    let ty = &node_types[node_idx];
                    // Match `minmax.rs`: any finite/infinite float displaces `NaN` in `max()`,
                    // so `NaN` must sort least (`nulls_first = true`) during `max` merging.
                    const MAX_ORDER: SortOrder = SortOrder {
                        descending: false,
                        nulls_first: true,
                        collation: Collation::Binary,
                    };
                    *acc = Some(match acc.take() {
                        None => val.clone(),
                        Some(prev) => {
                            if MAX_ORDER.compare(ty, val, &prev).is_gt() {
                                val.clone()
                            } else {
                                prev
                            }
                        }
                    });
                }
            }
            (AggState::Avg { sum, count }, AggOutputKind::Avg { sum_idx, count_idx }) => {
                let c = row[count_idx].as_u64().unwrap_or(0);
                if c > 0
                    && let Some(s) = value_as_f64(&row[sum_idx], Some(&node_types[sum_idx]))
                {
                    *sum = Some(sum.unwrap_or(0.0) + s);
                    *count = count.saturating_add(c);
                }
            }
            _ => {}
        }
    }
}

fn finalize_agg_states(
    states: Vec<AggState>,
    outputs: &[AggOutputSpec],
    node_types: &[DataType],
) -> Row {
    states
        .into_iter()
        .zip(outputs.iter())
        .map(|(state, spec)| match (state, spec.kind) {
            (AggState::GroupKey(val), AggOutputKind::GroupKey { node_idx }) => {
                val.unwrap_or_else(|| node_types[node_idx].default_value())
            }
            (AggState::Count(c), _) => Value::UInt64(c),
            (AggState::Sum(val), AggOutputKind::Sum { node_idx }) => {
                val.unwrap_or_else(|| default_or_null(&node_types[node_idx]))
            }
            (AggState::Min(val), AggOutputKind::Min { node_idx }) => {
                val.unwrap_or_else(|| default_or_null(&node_types[node_idx]))
            }
            (AggState::Max(val), AggOutputKind::Max { node_idx }) => {
                val.unwrap_or_else(|| default_or_null(&node_types[node_idx]))
            }
            (AggState::Avg { sum, count }, AggOutputKind::Avg { sum_idx, .. }) => {
                if count == 0 {
                    if node_types[sum_idx].holds_null() {
                        Value::Null
                    } else {
                        Value::Float64(f64::NAN)
                    }
                } else {
                    Value::Float64(sum.unwrap_or(0.0) / (count as f64))
                }
            }
            _ => Value::Null,
        })
        .collect()
}

/**
 * Canonicalize any `NaN` bit pattern to `f64::NAN` (recursively inside containers), matching
 * `coordinator-exec/src/keys.rs::cell_key` so `-NaN` and `+NaN` collapse to one `DISTINCT` or
 * `GROUP BY` key across shards while signed zeros remain distinct.
 */
fn canonical_key_value(v: &Value) -> Value {
    match v {
        Value::Float64(f) if f.is_nan() => Value::Float64(f64::NAN),
        Value::Array(items) => Value::Array(items.iter().map(canonical_key_value).collect()),
        Value::Tuple(items) => Value::Tuple(items.iter().map(canonical_key_value).collect()),
        Value::Map(entries) => Value::Map(
            entries
                .iter()
                .map(|(k, val)| (canonical_key_value(k), canonical_key_value(val)))
                .collect(),
        ),
        Value::Variant(member) => {
            Value::Variant(Box::new((member.0, canonical_key_value(&member.1))))
        }
        other => other.clone(),
    }
}

fn canonical_key_row(row: &[Value]) -> Row {
    row.iter().map(canonical_key_value).collect()
}

fn default_or_null(ty: &DataType) -> Value {
    if ty.holds_null() {
        Value::Null
    } else {
        ty.default_value()
    }
}

fn add_numeric_values(a: &Value, b: &Value) -> Value {
    match (a, b) {
        (Value::UInt64(x), Value::UInt64(y)) => Value::UInt64(x.wrapping_add(*y)),
        (Value::Int64(x), Value::Int64(y)) => Value::Int64(x.wrapping_add(*y)),
        (Value::Float64(x), Value::Float64(y)) => Value::Float64(x + y),
        (Value::UInt128(_), Value::UInt128(_)) => Value::from_u128(
            a.as_u128()
                .unwrap_or(0)
                .wrapping_add(b.as_u128().unwrap_or(0)),
        ),
        (Value::Int128(_), Value::Int128(_)) => Value::from_i128(
            a.as_i128()
                .unwrap_or(0)
                .wrapping_add(b.as_i128().unwrap_or(0)),
        ),
        (Value::UInt256(x), Value::UInt256(y)) => Value::UInt256(Box::new(x.wrapping_add(**y))),
        (Value::Int256(x), Value::Int256(y)) => Value::Int256(Box::new(x.wrapping_add(**y))),
        _ => match (value_as_f64(a, None), value_as_f64(b, None)) {
            (Some(x), Some(y)) => Value::Float64(x + y),
            _ => a.clone(),
        },
    }
}

fn value_as_f64(v: &Value, ty: Option<&DataType>) -> Option<f64> {
    if let Some(DataType::Decimal { scale, .. }) = ty.map(DataType::base) {
        let unscaled = match v {
            Value::Int64(x) => Some(I256::from_i64(*x)),
            Value::Int128(_) => v.as_i128().map(I256::from_i128),
            Value::Int256(x) => Some(**x),
            _ => None,
        };
        if let Some(u) = unscaled {
            return Some(decimal_to_f64(u, *scale));
        }
    }
    match v {
        Value::UInt64(x) => Some(*x as f64),
        Value::Int64(x) => Some(*x as f64),
        Value::Float64(x) => Some(*x),
        Value::UInt128(_) => v.as_u128().map(|x| x as f64),
        Value::Int128(_) => v.as_i128().map(|x| x as f64),
        Value::UInt256(x) => Some(x.to_f64()),
        Value::Int256(x) => Some(x.to_f64()),
        _ => None,
    }
}

fn compare_rows(
    a: &Row,
    b: &Row,
    types: &[DataType],
    sort_keys: &[(usize, SortOrder)],
) -> std::cmp::Ordering {
    for &(col_idx, order) in sort_keys {
        let ord = order.compare(&types[col_idx], &a[col_idx], &b[col_idx]);
        if !ord.is_eq() {
            return ord;
        }
    }
    std::cmp::Ordering::Equal
}

fn apply_offset_limit(mut rows: Vec<Row>, offset: usize, limit: Option<usize>) -> Vec<Row> {
    if offset >= rows.len() {
        return Vec::new();
    }
    if offset > 0 {
        rows.drain(..offset);
    }
    if let Some(lim) = limit {
        rows.truncate(lim);
    }
    rows
}

fn validate_from_clause(from: &JoinTree) -> Result<()> {
    match from {
        JoinTree::Join { .. } => Err(unsupported(
            "JOIN across distributed peers is not supported yet",
        )),
        JoinTree::Table(TableOrSubquery::Join(_)) => Err(unsupported(
            "JOIN across distributed peers is not supported yet",
        )),
        JoinTree::Table(TableOrSubquery::Subquery { .. }) => Err(unsupported(
            "subqueries in FROM across distributed peers are not supported yet",
        )),
        JoinTree::Table(TableOrSubquery::Table {
            sample: Some(_), ..
        }) => Err(unsupported(
            "SAMPLE across distributed peers uses distributed execution",
        )),
        JoinTree::Table(TableOrSubquery::Pivot { .. })
        | JoinTree::Table(TableOrSubquery::Unpivot { .. }) => Err(unsupported(
            "PIVOT/UNPIVOT across distributed peers uses distributed execution",
        )),
        JoinTree::Table(TableOrSubquery::TableFunction { lateral: true, .. }) => Err(unsupported(
            "LATERAL table functions use distributed execution",
        )),
        JoinTree::Table(TableOrSubquery::Table { sample: None, .. })
        | JoinTree::Table(TableOrSubquery::TableFunction { lateral: false, .. }) => Ok(()),
    }
}

fn parse_limit_offset(limit: Option<&Limit>) -> Result<(Option<usize>, usize)> {
    let Some(lim) = limit else {
        return Ok((None, 0));
    };
    let take = match &lim.limit {
        Some(expr) => Some(eval_non_negative_usize(expr)?),
        None => None,
    };
    let skip = match &lim.offset {
        Some(expr) => eval_non_negative_usize(expr)?,
        None => 0,
    };
    Ok((take, skip))
}

fn eval_non_negative_usize(expr: &Expr) -> Result<usize> {
    match expr {
        Expr::Literal(Literal::Number(num)) => match num.value {
            NumberValue::UInt64(v) => Ok(v.min(usize::MAX as u64) as usize),
            _ => Err(unsupported(
                "LIMIT/OFFSET in a distributed query must be a non-negative integer literal",
            )),
        },
        Expr::Unary {
            op: UnaryOp::Positive,
            expr,
        } => eval_non_negative_usize(expr),
        _ => Err(unsupported(
            "LIMIT/OFFSET in a distributed query must be an integer literal",
        )),
    }
}

fn to_sort_order(term: &OrderingTerm) -> Result<SortOrder> {
    if term.locale.is_some() {
        return Err(unsupported(
            "ORDER BY COLLATE across distributed peers is not supported yet",
        ));
    }
    let descending = matches!(term.order, Some(SqlSortOrder::Desc));
    let nulls_first = matches!(term.nulls, Some(NullsOrder::First));
    Ok(SortOrder {
        descending,
        nulls_first,
        collation: Collation::Binary,
    })
}

/**
 * Return `true` when `expr` is a bare non-negative integer literal that SQL treats as a
 * 1-based column ordinal in `ORDER BY` / `GROUP BY`.
 */
fn is_ordinal_literal(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Literal(Literal::Number(num))
            if !num.is_negative() && matches!(num.value, NumberValue::UInt64(_))
    )
}

fn resolve_row_sort_target(
    sort_expr: &Expr,
    columns: &[ResultColumn],
    has_star: bool,
) -> Option<SortTarget> {
    // 1. Bare positive integer literal is a 1-based ordinal into the expanded output columns.
    //    Resolve it directly to `VisibleIndex` even when `*` is present; otherwise
    //    `plan_row_query` would append `<pos> AS __cdb_sort_0`, projecting a constant literal
    //    and breaking coordinator k-way merge ordering.
    if let Expr::Literal(Literal::Number(num)) = sort_expr
        && let NumberValue::UInt64(pos) = num.value
        && let Ok(pos) = usize::try_from(pos)
        && pos >= 1
        && (has_star || pos <= columns.len())
    {
        return Some(SortTarget::VisibleIndex(pos - 1));
    }

    // 2. Explicit alias match (works even when `*` is present in the SELECT list).
    if let Expr::Column {
        schema: None,
        table: None,
        name,
    } = sort_expr
    {
        for (idx, col) in columns.iter().enumerate() {
            if let ResultColumn::Expr {
                alias: Some(alias), ..
            } = col
                && alias.eq_ignore_ascii_case(name)
            {
                return Some(if has_star {
                    SortTarget::ByName(alias.clone())
                } else {
                    SortTarget::VisibleIndex(idx)
                });
            }
        }
    }

    // 3. Direct expression or column match when there is no wildcard shifting indices.
    if !has_star {
        for (idx, col) in columns.iter().enumerate() {
            if let ResultColumn::Expr { expr, .. } = col
                && expr_matches_loosely(expr, sort_expr)
            {
                return Some(SortTarget::VisibleIndex(idx));
            }
        }
    }

    None
}

/**
 * Resolve a `GROUP BY` ordinal (`GROUP BY 1`) or SELECT-list alias (`GROUP BY grp`) against
 * the original SELECT columns, returning `(node_column_index, rewritten_group_expr)` when
 * the key matches a projected `GroupKey` column.
 */
fn resolve_group_by_target(
    group_expr: &Expr,
    columns: &[ResultColumn],
    outputs: &[AggOutputSpec],
) -> Option<(usize, Expr)> {
    // 1. Bare positive integer literal is a 1-based ordinal into the original SELECT list.
    if let Expr::Literal(Literal::Number(num)) = group_expr
        && let NumberValue::UInt64(pos) = num.value
        && pos >= 1
        && (pos as usize) <= outputs.len()
    {
        let idx = (pos as usize) - 1;
        if let AggOutputKind::GroupKey { node_idx } = outputs[idx].kind
            && let ResultColumn::Expr { expr, .. } = &columns[idx]
        {
            return Some((node_idx, expr.clone()));
        }
    }

    // 2. Bare unqualified identifier matching an explicit SELECT alias of a GroupKey column.
    if let Expr::Column {
        schema: None,
        table: None,
        name,
    } = group_expr
    {
        for (idx, col) in columns.iter().enumerate() {
            if let ResultColumn::Expr {
                alias: Some(alias), ..
            } = col
                && alias.eq_ignore_ascii_case(name)
                && let AggOutputKind::GroupKey { node_idx } = outputs[idx].kind
            {
                return Some((node_idx, group_expr.clone()));
            }
        }
    }

    None
}

fn resolve_agg_sort_target(
    sort_expr: &Expr,
    columns: &[ResultColumn],
    outputs: &[AggOutputSpec],
) -> Option<usize> {
    if let Expr::Literal(Literal::Number(num)) = sort_expr
        && let NumberValue::UInt64(pos) = num.value
        && pos >= 1
        && (pos as usize) <= outputs.len()
    {
        return Some((pos as usize) - 1);
    }

    if let Expr::Column {
        schema: None,
        table: None,
        name,
    } = sort_expr
    {
        for (idx, out) in outputs.iter().enumerate() {
            if out.name.eq_ignore_ascii_case(name) {
                return Some(idx);
            }
        }
    }

    for (idx, col) in columns.iter().enumerate() {
        if let ResultColumn::Expr { expr, .. } = col
            && expr_matches_loosely(expr, sort_expr)
        {
            return Some(idx);
        }
    }

    None
}

fn expr_matches_loosely(a: &Expr, b: &Expr) -> bool {
    if a == b {
        return true;
    }
    if let (
        Expr::Column {
            name: na,
            table: ta,
            schema: sa,
        },
        Expr::Column {
            name: nb,
            table: tb,
            schema: sb,
        },
    ) = (a, b)
    {
        let same_name = na.eq_ignore_ascii_case(nb);
        let same_table = match (ta, tb) {
            (Some(x), Some(y)) => x.eq_ignore_ascii_case(y),
            _ => true,
        };
        let same_schema = match (sa, sb) {
            (Some(x), Some(y)) => x.eq_ignore_ascii_case(y),
            _ => true,
        };
        return same_name && same_table && same_schema;
    }
    false
}

#[allow(clippy::large_enum_variant)]
enum SupportedAgg {
    Count,
    Sum,
    Min,
    Max,
    Avg(Expr),
}

fn parse_supported_aggregate(expr: &Expr) -> Result<Option<SupportedAgg>> {
    let Expr::Function {
        name,
        params,
        distinct,
        args,
        order_by,
        within_group,
        null_treatment,
        filter,
        over,
    } = expr
    else {
        return Ok(None);
    };
    if name.eq_ignore_ascii_case("grouping") {
        return Err(unsupported(
            "GROUPING() across distributed peers uses distributed execution",
        ));
    }
    if !is_aggregate_function_name(name) {
        return Ok(None);
    }
    if over.is_some() {
        return Err(unsupported(
            "window functions across distributed peers are not supported yet",
        ));
    }
    if *distinct
        || filter.is_some()
        || !params.is_empty()
        || !order_by.is_empty()
        || *within_group
        || null_treatment.is_some()
    {
        return Err(unsupported(format!(
            "aggregate '{name}' with DISTINCT, ORDER BY, WITHIN GROUP, FILTER, or parameters is not supported across distributed peers yet"
        )));
    }
    let lower = name.to_ascii_lowercase();
    match lower.as_str() {
        "count" => Ok(Some(SupportedAgg::Count)),
        "sum" => match args {
            FunctionArgs::List(list) if list.len() == 1 => Ok(Some(SupportedAgg::Sum)),
            _ => Err(unsupported("sum() requires exactly one argument")),
        },
        "min" => match args {
            FunctionArgs::List(list) if list.len() == 1 => Ok(Some(SupportedAgg::Min)),
            _ => Err(unsupported("min() requires exactly one argument")),
        },
        "max" => match args {
            FunctionArgs::List(list) if list.len() == 1 => Ok(Some(SupportedAgg::Max)),
            _ => Err(unsupported("max() requires exactly one argument")),
        },
        "avg" => match args {
            FunctionArgs::List(list) if list.len() == 1 => {
                Ok(Some(SupportedAgg::Avg(list[0].clone())))
            }
            _ => Err(unsupported("avg() requires exactly one argument")),
        },
        _ => Err(unsupported(format!(
            "aggregate function '{name}' across distributed peers is not supported yet"
        ))),
    }
}

pub(crate) fn is_aggregate_function_name(name: &str) -> bool {
    // Normalize away underscores and ASCII case so both `camelCase` (`uniqExact`, `sumIf`)
    // and `snake_case` (`uniq_exact`, `sum_if`, `group_array`, `arg_min`) match reliably.
    const SUFFIXES: &[&str] = &[
        "mergestate",
        "simplestate",
        "ordefault",
        "ornull",
        "foreach",
        "distinct",
        "state",
        "merge",
        "array",
        "if",
    ];
    let normalized: String = name
        .chars()
        .filter(|&c| c != '_')
        .map(|c| c.to_ascii_lowercase())
        .collect();
    let mut base = normalized.as_str();
    loop {
        if AGGREGATE_SPELLINGS.iter().any(|(alias, _)| {
            let a = alias
                .chars()
                .filter(|&c| c != '_')
                .map(|c| c.to_ascii_lowercase());
            let mut b = base.chars();
            a.eq(b.by_ref())
        }) {
            return true;
        }
        let mut stripped = None;
        for suffix in SUFFIXES {
            if base.len() > suffix.len() && base.ends_with(suffix) {
                stripped = Some(&base[..base.len() - suffix.len()]);
                break;
            }
        }
        match stripped {
            Some(next) => base = next,
            None => return false,
        }
    }
}

fn result_column_has_aggregate(col: &ResultColumn) -> bool {
    match col {
        ResultColumn::Expr { expr, .. } => expr_has_aggregate(expr),
        ResultColumn::Star(_) | ResultColumn::TableStar(_, _) => false,
    }
}

pub(crate) fn expr_has_aggregate(expr: &Expr) -> bool {
    match expr {
        Expr::Function {
            name,
            args,
            order_by,
            filter,
            over,
            ..
        } => {
            if over.is_none()
                && (is_aggregate_function_name(name) || name.eq_ignore_ascii_case("grouping"))
            {
                return true;
            }
            let arg_has = match args {
                FunctionArgs::List(v) => v.iter().any(expr_has_aggregate),
                FunctionArgs::Star | FunctionArgs::Empty => false,
            };
            arg_has
                || order_by.iter().any(|t| expr_has_aggregate(&t.expr))
                || filter.as_deref().is_some_and(expr_has_aggregate)
        }
        Expr::Unary { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Element { expr, .. }
        | Expr::Interval { expr, .. }
        | Expr::IsNull(expr)
        | Expr::NotNull(expr) => expr_has_aggregate(expr),
        Expr::Lambda { body, .. } => expr_has_aggregate(body),
        Expr::Binary { left, right, .. } => expr_has_aggregate(left) || expr_has_aggregate(right),
        Expr::Subscript { expr, index } => expr_has_aggregate(expr) || expr_has_aggregate(index),
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            expr_has_aggregate(lhs)
                || expr_has_aggregate(rhs)
                || escape.as_deref().is_some_and(expr_has_aggregate)
        }
        Expr::Between {
            expr, low, high, ..
        } => expr_has_aggregate(expr) || expr_has_aggregate(low) || expr_has_aggregate(high),
        Expr::In { expr, rhs, .. } => {
            expr_has_aggregate(expr)
                || match rhs {
                    InRhs::List(v) | InRhs::Table { args: v, .. } => {
                        v.iter().any(expr_has_aggregate)
                    }
                    InRhs::Select(_) => false,
                }
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            operand.as_deref().is_some_and(expr_has_aggregate)
                || whens
                    .iter()
                    .any(|(w, t)| expr_has_aggregate(w) || expr_has_aggregate(t))
                || else_expr.as_deref().is_some_and(expr_has_aggregate)
        }
        Expr::Parenthesized(v) | Expr::Array(v) => v.iter().any(expr_has_aggregate),
        Expr::Literal(_)
        | Expr::Param(_)
        | Expr::Column { .. }
        | Expr::Default
        | Expr::Exists { .. }
        | Expr::Subquery(_) => false,
    }
}

fn result_column_has_window(col: &ResultColumn) -> bool {
    match col {
        ResultColumn::Expr { expr, .. } => expr_has_window(expr),
        ResultColumn::Star(_) | ResultColumn::TableStar(_, _) => false,
    }
}

pub(crate) fn expr_has_window(expr: &Expr) -> bool {
    match expr {
        Expr::Function {
            args,
            order_by,
            filter,
            over,
            ..
        } => {
            if over.is_some() {
                return true;
            }
            let arg_has = match args {
                FunctionArgs::List(v) => v.iter().any(expr_has_window),
                FunctionArgs::Star | FunctionArgs::Empty => false,
            };
            arg_has
                || order_by.iter().any(|t| expr_has_window(&t.expr))
                || filter.as_deref().is_some_and(expr_has_window)
        }
        Expr::Unary { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Element { expr, .. }
        | Expr::Interval { expr, .. }
        | Expr::IsNull(expr)
        | Expr::NotNull(expr) => expr_has_window(expr),
        Expr::Lambda { body, .. } => expr_has_window(body),
        Expr::Binary { left, right, .. } => expr_has_window(left) || expr_has_window(right),
        Expr::Subscript { expr, index } => expr_has_window(expr) || expr_has_window(index),
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            expr_has_window(lhs)
                || expr_has_window(rhs)
                || escape.as_deref().is_some_and(expr_has_window)
        }
        Expr::Between {
            expr, low, high, ..
        } => expr_has_window(expr) || expr_has_window(low) || expr_has_window(high),
        Expr::In { expr, rhs, .. } => {
            expr_has_window(expr)
                || match rhs {
                    InRhs::List(v) | InRhs::Table { args: v, .. } => v.iter().any(expr_has_window),
                    InRhs::Select(_) => false,
                }
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            operand.as_deref().is_some_and(expr_has_window)
                || whens
                    .iter()
                    .any(|(w, t)| expr_has_window(w) || expr_has_window(t))
                || else_expr.as_deref().is_some_and(expr_has_window)
        }
        Expr::Parenthesized(v) | Expr::Array(v) => v.iter().any(expr_has_window),
        Expr::Literal(_)
        | Expr::Param(_)
        | Expr::Column { .. }
        | Expr::Default
        | Expr::Exists { .. }
        | Expr::Subquery(_) => false,
    }
}

fn result_column_has_subquery(col: &ResultColumn) -> bool {
    match col {
        ResultColumn::Expr { expr, .. } => expr_has_subquery(expr),
        ResultColumn::Star(_) | ResultColumn::TableStar(_, _) => false,
    }
}

pub(crate) fn expr_has_subquery(expr: &Expr) -> bool {
    match expr {
        Expr::Subquery(_) | Expr::Exists { .. } => true,
        Expr::In { expr, rhs, .. } => {
            expr_has_subquery(expr)
                || match rhs {
                    InRhs::Select(_) => true,
                    InRhs::List(v) | InRhs::Table { args: v, .. } => {
                        v.iter().any(expr_has_subquery)
                    }
                }
        }
        Expr::Function {
            args,
            order_by,
            filter,
            ..
        } => {
            let arg_has = match args {
                FunctionArgs::List(v) => v.iter().any(expr_has_subquery),
                FunctionArgs::Star | FunctionArgs::Empty => false,
            };
            arg_has
                || order_by.iter().any(|t| expr_has_subquery(&t.expr))
                || filter.as_deref().is_some_and(expr_has_subquery)
        }
        Expr::Unary { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Element { expr, .. }
        | Expr::Interval { expr, .. }
        | Expr::IsNull(expr)
        | Expr::NotNull(expr) => expr_has_subquery(expr),
        Expr::Lambda { body, .. } => expr_has_subquery(body),
        Expr::Binary { left, right, .. } => expr_has_subquery(left) || expr_has_subquery(right),
        Expr::Subscript { expr, index } => expr_has_subquery(expr) || expr_has_subquery(index),
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            expr_has_subquery(lhs)
                || expr_has_subquery(rhs)
                || escape.as_deref().is_some_and(expr_has_subquery)
        }
        Expr::Between {
            expr, low, high, ..
        } => expr_has_subquery(expr) || expr_has_subquery(low) || expr_has_subquery(high),
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            operand.as_deref().is_some_and(expr_has_subquery)
                || whens
                    .iter()
                    .any(|(w, t)| expr_has_subquery(w) || expr_has_subquery(t))
                || else_expr.as_deref().is_some_and(expr_has_subquery)
        }
        Expr::Parenthesized(v) | Expr::Array(v) => v.iter().any(expr_has_subquery),
        Expr::Literal(_) | Expr::Param(_) | Expr::Column { .. } | Expr::Default => false,
    }
}

fn push_agg_output(
    node_columns: &mut Vec<ResultColumn>,
    outputs: &mut Vec<AggOutputSpec>,
    expr: &Expr,
    alias: Option<String>,
    out_name: String,
    agg: SupportedAgg,
) {
    match agg {
        SupportedAgg::Count => {
            let node_idx = node_columns.len();
            node_columns.push(ResultColumn::Expr {
                expr: expr.clone(),
                alias,
            });
            outputs.push(AggOutputSpec {
                name: out_name,
                kind: AggOutputKind::Count { node_idx },
            });
        }
        SupportedAgg::Sum => {
            let node_idx = node_columns.len();
            node_columns.push(ResultColumn::Expr {
                expr: expr.clone(),
                alias,
            });
            outputs.push(AggOutputSpec {
                name: out_name,
                kind: AggOutputKind::Sum { node_idx },
            });
        }
        SupportedAgg::Min => {
            let node_idx = node_columns.len();
            node_columns.push(ResultColumn::Expr {
                expr: expr.clone(),
                alias,
            });
            outputs.push(AggOutputSpec {
                name: out_name,
                kind: AggOutputKind::Min { node_idx },
            });
        }
        SupportedAgg::Max => {
            let node_idx = node_columns.len();
            node_columns.push(ResultColumn::Expr {
                expr: expr.clone(),
                alias,
            });
            outputs.push(AggOutputSpec {
                name: out_name,
                kind: AggOutputKind::Max { node_idx },
            });
        }
        SupportedAgg::Avg(arg) => {
            let sum_idx = node_columns.len();
            node_columns.push(ResultColumn::Expr {
                expr: Expr::Function {
                    name: "sum".to_owned(),
                    params: Vec::new(),
                    distinct: false,
                    args: FunctionArgs::List(vec![arg.clone()]),
                    order_by: Vec::new(),
                    within_group: false,
                    null_treatment: None,
                    filter: None,
                    over: None,
                },
                alias: Some(format!("__cdb_avg_sum_{sum_idx}")),
            });
            let count_idx = node_columns.len();
            node_columns.push(ResultColumn::Expr {
                expr: Expr::Function {
                    name: "count".to_owned(),
                    params: Vec::new(),
                    distinct: false,
                    args: FunctionArgs::List(vec![arg]),
                    order_by: Vec::new(),
                    within_group: false,
                    null_treatment: None,
                    filter: None,
                    over: None,
                },
                alias: Some(format!("__cdb_avg_cnt_{count_idx}")),
            });
            outputs.push(AggOutputSpec {
                name: out_name,
                kind: AggOutputKind::Avg { sum_idx, count_idx },
            });
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn compile_having_expr(
    expr: &Expr,
    columns: &[ResultColumn],
    visible_outputs: usize,
    node_columns: &mut Vec<ResultColumn>,
    outputs: &mut Vec<AggOutputSpec>,
    expr_to_node_idx: &[(Expr, usize)],
    expr_to_output_idx: &mut Vec<(Expr, usize)>,
) -> Result<HavingExpr> {
    match expr {
        Expr::Parenthesized(items) if items.len() == 1 => compile_having_expr(
            &items[0],
            columns,
            visible_outputs,
            node_columns,
            outputs,
            expr_to_node_idx,
            expr_to_output_idx,
        ),
        Expr::Literal(lit) => Ok(HavingExpr::Literal(having_literal_value(lit)?)),
        Expr::IsNull(inner) => Ok(HavingExpr::IsNull(Box::new(compile_having_expr(
            inner,
            columns,
            visible_outputs,
            node_columns,
            outputs,
            expr_to_node_idx,
            expr_to_output_idx,
        )?))),
        Expr::NotNull(inner) => Ok(HavingExpr::NotNull(Box::new(compile_having_expr(
            inner,
            columns,
            visible_outputs,
            node_columns,
            outputs,
            expr_to_node_idx,
            expr_to_output_idx,
        )?))),
        Expr::Unary { op, expr: inner } => {
            let compiled = compile_having_expr(
                inner,
                columns,
                visible_outputs,
                node_columns,
                outputs,
                expr_to_node_idx,
                expr_to_output_idx,
            )?;
            match op {
                UnaryOp::Positive => Ok(compiled),
                UnaryOp::Negative => Ok(HavingExpr::UnaryNeg(Box::new(compiled))),
                UnaryOp::Not => Ok(HavingExpr::Not(Box::new(compiled))),
                UnaryOp::BitNot => Err(unsupported(
                    "unsupported unary operator in HAVING fast path",
                )),
            }
        }
        Expr::Binary { op, left, right } => {
            if !matches!(
                op,
                BinaryOp::Add
                    | BinaryOp::Sub
                    | BinaryOp::Mul
                    | BinaryOp::Div
                    | BinaryOp::Lt
                    | BinaryOp::Le
                    | BinaryOp::Gt
                    | BinaryOp::Ge
                    | BinaryOp::Eq
                    | BinaryOp::Ne
                    | BinaryOp::And
                    | BinaryOp::Or
            ) {
                return Err(unsupported(
                    "unsupported binary operator in HAVING fast path",
                ));
            }
            let l = compile_having_expr(
                left,
                columns,
                visible_outputs,
                node_columns,
                outputs,
                expr_to_node_idx,
                expr_to_output_idx,
            )?;
            let r = compile_having_expr(
                right,
                columns,
                visible_outputs,
                node_columns,
                outputs,
                expr_to_node_idx,
                expr_to_output_idx,
            )?;
            Ok(HavingExpr::Binary {
                op: *op,
                left: Box::new(l),
                right: Box::new(r),
            })
        }
        Expr::Between {
            negated,
            expr: subject,
            low,
            high,
        } => Ok(HavingExpr::Between {
            negated: *negated,
            subject: Box::new(compile_having_expr(
                subject,
                columns,
                visible_outputs,
                node_columns,
                outputs,
                expr_to_node_idx,
                expr_to_output_idx,
            )?),
            low: Box::new(compile_having_expr(
                low,
                columns,
                visible_outputs,
                node_columns,
                outputs,
                expr_to_node_idx,
                expr_to_output_idx,
            )?),
            high: Box::new(compile_having_expr(
                high,
                columns,
                visible_outputs,
                node_columns,
                outputs,
                expr_to_node_idx,
                expr_to_output_idx,
            )?),
        }),
        Expr::In {
            negated,
            expr: subject,
            rhs: InRhs::List(items),
        } => {
            let subj = compile_having_expr(
                subject,
                columns,
                visible_outputs,
                node_columns,
                outputs,
                expr_to_node_idx,
                expr_to_output_idx,
            )?;
            let mut compiled_items = Vec::with_capacity(items.len());
            for item in items {
                compiled_items.push(compile_having_expr(
                    item,
                    columns,
                    visible_outputs,
                    node_columns,
                    outputs,
                    expr_to_node_idx,
                    expr_to_output_idx,
                )?);
            }
            Ok(HavingExpr::InList {
                negated: *negated,
                subject: Box::new(subj),
                items: compiled_items,
            })
        }
        other => {
            // 1. Direct match against an existing visible or hidden output expression.
            if let Some((_, out_idx)) = expr_to_output_idx
                .iter()
                .find(|(e, _)| expr_matches_loosely(e, other))
            {
                return Ok(HavingExpr::Output(*out_idx));
            }
            // 2. SELECT alias match (unqualified identifier).
            if let Expr::Column {
                schema: None,
                table: None,
                name,
            } = other
            {
                for (idx, col) in columns.iter().take(visible_outputs).enumerate() {
                    if let ResultColumn::Expr {
                        alias: Some(alias), ..
                    } = col
                        && alias.eq_ignore_ascii_case(name)
                    {
                        return Ok(HavingExpr::Output(idx));
                    }
                }
            }
            // 3. Algebraic aggregate referenced only in HAVING -> append hidden output to Stage 1.
            if let Some(agg) = parse_supported_aggregate(other)? {
                let out_idx = outputs.len();
                let hidden_name = format!("{HIDDEN_HAVING_PREFIX}{out_idx}");
                push_agg_output(
                    node_columns,
                    outputs,
                    other,
                    Some(hidden_name.clone()),
                    hidden_name,
                    agg,
                );
                expr_to_output_idx.push((other.clone(), out_idx));
                return Ok(HavingExpr::Output(out_idx));
            }
            // 4. Hidden GROUP BY key not in SELECT list -> expose as hidden GroupKey output.
            if let Some((_, node_idx)) = expr_to_node_idx
                .iter()
                .find(|(e, _)| expr_matches_loosely(e, other))
            {
                let out_idx = outputs.len();
                let hidden_name = format!("{HIDDEN_HAVING_PREFIX}{out_idx}");
                outputs.push(AggOutputSpec {
                    name: hidden_name,
                    kind: AggOutputKind::GroupKey {
                        node_idx: *node_idx,
                    },
                });
                expr_to_output_idx.push((other.clone(), out_idx));
                return Ok(HavingExpr::Output(out_idx));
            }
            Err(unsupported(
                "complex expression in HAVING requires full distributed execution",
            ))
        }
    }
}

fn having_literal_value(lit: &Literal) -> Result<Value> {
    match lit {
        Literal::Null => Ok(Value::Null),
        Literal::True => Ok(Value::UInt64(1)),
        Literal::False => Ok(Value::UInt64(0)),
        Literal::Text(s) => Ok(Value::string(s.as_str())),
        Literal::Number(num) => match num.value {
            NumberValue::UInt64(v) => Ok(Value::UInt64(v)),
            NumberValue::Int64(v) => Ok(Value::Int64(v)),
            NumberValue::Float64(v) => Ok(Value::Float64(v)),
        },
        _ => Err(unsupported("unsupported literal in HAVING fast path")),
    }
}

fn eval_having_bool(expr: &HavingExpr, row: &[Value], types: &[DataType]) -> bool {
    matches!(eval_having_tri(expr, row, types), Some(true))
}

fn eval_having_tri(expr: &HavingExpr, row: &[Value], types: &[DataType]) -> Option<bool> {
    match expr {
        HavingExpr::Not(inner) => eval_having_tri(inner, row, types).map(|b| !b),
        HavingExpr::IsNull(inner) => {
            let (v, _) = eval_having_val(inner, row, types);
            Some(v.is_null())
        }
        HavingExpr::NotNull(inner) => {
            let (v, _) = eval_having_val(inner, row, types);
            Some(!v.is_null())
        }
        HavingExpr::Binary {
            op: BinaryOp::And,
            left,
            right,
        } => match (
            eval_having_tri(left, row, types),
            eval_having_tri(right, row, types),
        ) {
            (Some(false), _) | (_, Some(false)) => Some(false),
            (Some(true), Some(true)) => Some(true),
            _ => None,
        },
        HavingExpr::Binary {
            op: BinaryOp::Or,
            left,
            right,
        } => match (
            eval_having_tri(left, row, types),
            eval_having_tri(right, row, types),
        ) {
            (Some(true), _) | (_, Some(true)) => Some(true),
            (Some(false), Some(false)) => Some(false),
            _ => None,
        },
        HavingExpr::Binary { op, left, right }
            if matches!(
                op,
                BinaryOp::Eq
                    | BinaryOp::Ne
                    | BinaryOp::Lt
                    | BinaryOp::Le
                    | BinaryOp::Gt
                    | BinaryOp::Ge
            ) =>
        {
            let (lv, lt) = eval_having_val(left, row, types);
            let (rv, rt) = eval_having_val(right, row, types);
            compare_having_values(*op, &lv, lt.as_ref(), &rv, rt.as_ref())
        }
        HavingExpr::Between {
            negated,
            subject,
            low,
            high,
        } => {
            let (sv, st) = eval_having_val(subject, row, types);
            let (lv, lt) = eval_having_val(low, row, types);
            let (hv, ht) = eval_having_val(high, row, types);
            let ge = compare_having_values(BinaryOp::Ge, &sv, st.as_ref(), &lv, lt.as_ref());
            let le = compare_having_values(BinaryOp::Le, &sv, st.as_ref(), &hv, ht.as_ref());
            let inside = match (ge, le) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            };
            if *negated { inside.map(|b| !b) } else { inside }
        }
        HavingExpr::InList {
            negated,
            subject,
            items,
        } => {
            let (sv, st) = eval_having_val(subject, row, types);
            if sv.is_null() {
                return None;
            }
            let mut matched = false;
            let mut saw_unknown = false;
            for item in items {
                let (iv, it) = eval_having_val(item, row, types);
                match compare_having_values(BinaryOp::Eq, &sv, st.as_ref(), &iv, it.as_ref()) {
                    Some(true) => {
                        matched = true;
                        break;
                    }
                    Some(false) => {}
                    None => saw_unknown = true,
                }
            }
            if !matched && saw_unknown {
                None
            } else {
                Some(if *negated { !matched } else { matched })
            }
        }
        other => {
            let (v, ty) = eval_having_val(other, row, types);
            if v.is_null() {
                None
            } else if let Some(f) = value_as_f64(&v, ty.as_ref()) {
                Some(f != 0.0 && !f.is_nan())
            } else {
                Some(false)
            }
        }
    }
}

fn eval_having_val(
    expr: &HavingExpr,
    row: &[Value],
    types: &[DataType],
) -> (Value, Option<DataType>) {
    match expr {
        HavingExpr::Output(idx) => (row[*idx].clone(), Some(types[*idx].clone())),
        HavingExpr::Literal(v) => (v.clone(), None),
        HavingExpr::UnaryNeg(inner) => {
            let (v, ty) = eval_having_val(inner, row, types);
            if v.is_null() {
                return (Value::Null, None);
            }
            match value_as_f64(&v, ty.as_ref()) {
                Some(f) => (Value::Float64(-f), Some(DataType::Float64)),
                None => (Value::Null, None),
            }
        }
        HavingExpr::Binary { op, left, right }
            if matches!(
                op,
                BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div
            ) =>
        {
            let (lv, lt) = eval_having_val(left, row, types);
            let (rv, rt) = eval_having_val(right, row, types);
            if lv.is_null() || rv.is_null() {
                return (Value::Null, None);
            }
            let (Some(a), Some(b)) = (
                value_as_f64(&lv, lt.as_ref()),
                value_as_f64(&rv, rt.as_ref()),
            ) else {
                return (Value::Null, None);
            };
            let out = match op {
                BinaryOp::Add => a + b,
                BinaryOp::Sub => a - b,
                BinaryOp::Mul => a * b,
                BinaryOp::Div => a / b,
                _ => unreachable!(),
            };
            (Value::Float64(out), Some(DataType::Float64))
        }
        other => match eval_having_tri(other, row, types) {
            Some(b) => (Value::UInt64(u64::from(b)), Some(DataType::Bool)),
            None => (Value::Null, None),
        },
    }
}

fn compare_having_values(
    op: BinaryOp,
    lv: &Value,
    lt: Option<&DataType>,
    rv: &Value,
    rt: Option<&DataType>,
) -> Option<bool> {
    if lv.is_null() || rv.is_null() {
        return None;
    }
    // Exact integer comparison when both sides are integers without float precision loss.
    let ord = match (lv, rv) {
        (Value::UInt64(a), Value::UInt64(b))
            if lt.is_none_or(|t| !matches!(t.base(), DataType::Decimal { .. }))
                && rt.is_none_or(|t| !matches!(t.base(), DataType::Decimal { .. })) =>
        {
            Some(a.cmp(b))
        }
        (Value::Int64(a), Value::Int64(b))
            if lt.is_none_or(|t| !matches!(t.base(), DataType::Decimal { .. }))
                && rt.is_none_or(|t| !matches!(t.base(), DataType::Decimal { .. })) =>
        {
            Some(a.cmp(b))
        }
        (Value::Int64(a), Value::UInt64(b))
            if lt.is_none_or(|t| !matches!(t.base(), DataType::Decimal { .. })) =>
        {
            if *a < 0 {
                Some(std::cmp::Ordering::Less)
            } else {
                Some((*a as u64).cmp(b))
            }
        }
        (Value::UInt64(a), Value::Int64(b))
            if rt.is_none_or(|t| !matches!(t.base(), DataType::Decimal { .. })) =>
        {
            if *b < 0 {
                Some(std::cmp::Ordering::Greater)
            } else {
                Some(a.cmp(&(*b as u64)))
            }
        }
        (Value::String(a), Value::String(b)) => Some(a.as_ref().cmp(b.as_ref())),
        _ => match (value_as_f64(lv, lt), value_as_f64(rv, rt)) {
            (Some(a), Some(b)) => {
                if a.is_nan() || b.is_nan() {
                    return Some(matches!(op, BinaryOp::Ne));
                }
                a.partial_cmp(&b)
            }
            _ => lt.map(|t| SortOrder::ASC.compare(t, lv, rv)),
        },
    }?;
    Some(match op {
        BinaryOp::Eq => ord.is_eq(),
        BinaryOp::Ne => !ord.is_eq(),
        BinaryOp::Lt => ord.is_lt(),
        BinaryOp::Le => ord.is_le(),
        BinaryOp::Gt => ord.is_gt(),
        BinaryOp::Ge => ord.is_ge(),
        _ => return None,
    })
}

fn unsupported(msg: impl Into<String>) -> Error {
    Error::new(ErrorCode::UnsupportedFeature, msg.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_sql::{Statement, parse};

    fn plan_sql(sql: &str) -> Result<MergePlan> {
        let ast = parse(sql)?;
        let [Statement::Select(select)] = ast.statements.as_slice() else {
            panic!("expected SELECT");
        };
        MergePlan::plan(select)
    }

    #[test]
    fn row_query_pushes_limit_plus_offset_and_hidden_bm25_sort_column() {
        let plan = plan_sql(
            "SELECT id, title FROM docs WHERE full_text(body, 'rust') ORDER BY bm25(body, 'rust') DESC LIMIT 2 OFFSET 1",
        )
        .unwrap();
        assert!(plan.node_sql.contains("__cdb_sort_0"), "{}", plan.node_sql);
        assert!(plan.node_sql.contains("LIMIT 3"), "{}", plan.node_sql);

        let p1 = QueryResult {
            columns: vec!["id".into(), "title".into(), "__cdb_sort_0".into()],
            types: vec![DataType::UInt64, DataType::String, DataType::Float64],
            rows: vec![
                vec![Value::UInt64(1), Value::string("a"), Value::Float64(4.5)],
                vec![Value::UInt64(2), Value::string("b"), Value::Float64(1.2)],
            ],
        };
        let p2 = QueryResult {
            columns: vec!["id".into(), "title".into(), "__cdb_sort_0".into()],
            types: vec![DataType::UInt64, DataType::String, DataType::Float64],
            rows: vec![
                vec![Value::UInt64(3), Value::string("c"), Value::Float64(9.0)],
                vec![Value::UInt64(4), Value::string("d"), Value::Float64(3.0)],
            ],
        };
        let merged = plan.merge(vec![p1, p2]).unwrap();
        assert_eq!(merged.columns, vec!["id", "title"]);
        assert_eq!(merged.rows.len(), 2);
        // Sorted DESC by bm25: 3 (9.0), 1 (4.5), 4 (3.0), 2 (1.2). OFFSET 1 LIMIT 2 => [1, 4].
        assert_eq!(merged.rows[0][0], Value::UInt64(1));
        assert_eq!(merged.rows[1][0], Value::UInt64(4));
    }

    #[test]
    fn aggregate_query_merges_count_sum_min_max_avg_and_skips_empty_nodes() {
        let plan = plan_sql("SELECT count(), sum(v), min(v), max(v), avg(v) FROM metrics").unwrap();
        assert!(plan.node_sql.contains(HIDDEN_COUNT_COL));

        // Node 1 has 2 rows: v = 10, 20.
        let n1 = QueryResult {
            columns: vec![
                "count()".into(),
                "sum(v)".into(),
                "min(v)".into(),
                "max(v)".into(),
                "__cdb_avg_sum_4".into(),
                "__cdb_avg_cnt_5".into(),
                HIDDEN_COUNT_COL.into(),
            ],
            types: vec![
                DataType::UInt64,
                DataType::Int64,
                DataType::Int64,
                DataType::Int64,
                DataType::Int64,
                DataType::UInt64,
                DataType::UInt64,
            ],
            rows: vec![vec![
                Value::UInt64(2),
                Value::Int64(30),
                Value::Int64(10),
                Value::Int64(20),
                Value::Int64(30),
                Value::UInt64(2),
                Value::UInt64(2),
            ]],
        };
        // Node 2 has 0 rows (default values 0 must NOT pull min down to 0!).
        let n2 = QueryResult {
            columns: n1.columns.clone(),
            types: n1.types.clone(),
            rows: vec![vec![
                Value::UInt64(0),
                Value::Int64(0),
                Value::Int64(0),
                Value::Int64(0),
                Value::Int64(0),
                Value::UInt64(0),
                Value::UInt64(0),
            ]],
        };
        // Node 3 has 1 row: v = 30.
        let n3 = QueryResult {
            columns: n1.columns.clone(),
            types: n1.types.clone(),
            rows: vec![vec![
                Value::UInt64(1),
                Value::Int64(30),
                Value::Int64(30),
                Value::Int64(30),
                Value::Int64(30),
                Value::UInt64(1),
                Value::UInt64(1),
            ]],
        };

        let merged = plan.merge(vec![n1, n2, n3]).unwrap();
        assert_eq!(merged.rows.len(), 1);
        assert_eq!(merged.rows[0][0], Value::UInt64(3));
        assert_eq!(merged.rows[0][1], Value::Int64(60));
        assert_eq!(merged.rows[0][2], Value::Int64(10));
        assert_eq!(merged.rows[0][3], Value::Int64(30));
        assert_eq!(merged.rows[0][4], Value::Float64(20.0));
    }

    #[test]
    fn group_by_merges_and_orders_across_nodes() {
        let plan = plan_sql(
            "SELECT k, count() AS c, avg(v) AS a FROM t GROUP BY k ORDER BY c DESC LIMIT 2",
        )
        .unwrap();
        let n1 = QueryResult {
            columns: vec![
                "k".into(),
                "c".into(),
                "__cdb_avg_sum_2".into(),
                "__cdb_avg_cnt_3".into(),
            ],
            types: vec![
                DataType::String,
                DataType::UInt64,
                DataType::Int64,
                DataType::UInt64,
            ],
            rows: vec![
                vec![
                    Value::string("x"),
                    Value::UInt64(2),
                    Value::Int64(10),
                    Value::UInt64(2),
                ],
                vec![
                    Value::string("y"),
                    Value::UInt64(1),
                    Value::Int64(100),
                    Value::UInt64(1),
                ],
            ],
        };
        let n2 = QueryResult {
            columns: n1.columns.clone(),
            types: n1.types.clone(),
            rows: vec![
                vec![
                    Value::string("x"),
                    Value::UInt64(3),
                    Value::Int64(40),
                    Value::UInt64(3),
                ],
                vec![
                    Value::string("z"),
                    Value::UInt64(4),
                    Value::Int64(20),
                    Value::UInt64(4),
                ],
            ],
        };
        let merged = plan.merge(vec![n1, n2]).unwrap();
        assert_eq!(merged.rows.len(), 2);
        // x: count=5, avg=10.0; z: count=4, avg=5.0; y dropped by LIMIT 2.
        assert_eq!(merged.rows[0][0], Value::string("x"));
        assert_eq!(merged.rows[0][1], Value::UInt64(5));
        assert_eq!(merged.rows[0][2], Value::Float64(10.0));
        assert_eq!(merged.rows[1][0], Value::string("z"));
        assert_eq!(merged.rows[1][1], Value::UInt64(4));
        assert_eq!(merged.rows[1][2], Value::Float64(5.0));
    }

    #[test]
    fn unsupported_shapes_return_unsupported_feature() {
        for sql in [
            "SELECT * FROM a JOIN b ON a.id = b.id",
            "SELECT id, row_number() OVER (ORDER BY id) FROM a",
            "SELECT k, uniq_exact(v) FROM a GROUP BY k HAVING uniq_exact(v) > 1",
            "SELECT * FROM (SELECT id FROM a)",
            "SELECT id FROM a UNION ALL SELECT id FROM b",
            "SELECT uniq(id) FROM a",
            "WITH c AS (SELECT count() AS n FROM a) SELECT * FROM c",
        ] {
            let err = plan_sql(sql).expect_err(sql);
            assert_eq!(err.error_code(), ErrorCode::UnsupportedFeature, "{sql}");
            assert!(
                MergePlan::try_plan(match &parse(sql).unwrap().statements[0] {
                    Statement::Select(s) => s,
                    _ => unreachable!(),
                })
                .unwrap()
                .is_none()
            );
        }
    }

    #[test]
    fn aggregate_having_pushes_partial_groups_and_filters_after_merge() {
        let plan = plan_sql(
            "SELECT k, sum(v) AS total FROM t GROUP BY k HAVING sum(v) > 25 AND count() >= 2 ORDER BY total DESC",
        )
        .unwrap();
        assert!(!plan.node_sql.contains("HAVING"), "{}", plan.node_sql);
        assert!(
            plan.node_sql.contains(HIDDEN_HAVING_PREFIX),
            "{}",
            plan.node_sql
        );

        let n1 = QueryResult {
            columns: vec!["k".into(), "total".into(), "__cdb_hav_2".into()],
            types: vec![DataType::String, DataType::Int64, DataType::UInt64],
            rows: vec![
                vec![Value::string("a"), Value::Int64(15), Value::UInt64(1)],
                vec![Value::string("b"), Value::Int64(30), Value::UInt64(1)],
                vec![Value::string("c"), Value::Int64(10), Value::UInt64(2)],
            ],
        };
        let n2 = QueryResult {
            columns: n1.columns.clone(),
            types: n1.types.clone(),
            rows: vec![
                vec![Value::string("a"), Value::Int64(20), Value::UInt64(2)],
                vec![Value::string("c"), Value::Int64(5), Value::UInt64(1)],
            ],
        };
        let merged = plan.merge(vec![n1, n2]).unwrap();
        // a: total=35, count=3 -> kept; b: total=30, count=1 -> dropped; c: total=15, count=3 -> dropped.
        assert_eq!(merged.columns, vec!["k", "total"]);
        assert_eq!(
            merged.rows,
            vec![vec![Value::string("a"), Value::Int64(35)]]
        );
    }

    #[test]
    fn group_by_ordinal_and_alias_preserve_distinct_groups_after_avg_expansion() {
        let plan = plan_sql("SELECT avg(v) AS a, k FROM t GROUP BY 2 ORDER BY k ASC").unwrap();
        assert!(
            !plan.node_sql.contains(HIDDEN_GROUP_PREFIX),
            "ordinal GROUP BY must not emit a constant hidden key: {}",
            plan.node_sql
        );
        assert!(
            plan.node_sql.contains("GROUP BY k"),
            "ordinal GROUP BY must rewrite to source expression so avg() expansion cannot shift it: {}",
            plan.node_sql
        );

        let n1 = QueryResult {
            columns: vec![
                "__cdb_avg_sum_0".into(),
                "__cdb_avg_cnt_1".into(),
                "k".into(),
            ],
            types: vec![DataType::Int64, DataType::UInt64, DataType::String],
            rows: vec![
                vec![Value::Int64(10), Value::UInt64(2), Value::string("a")],
                vec![Value::Int64(30), Value::UInt64(1), Value::string("b")],
            ],
        };
        let n2 = QueryResult {
            columns: n1.columns.clone(),
            types: n1.types.clone(),
            rows: vec![vec![Value::Int64(20), Value::UInt64(2), Value::string("a")]],
        };
        let merged = plan.merge(vec![n1, n2]).unwrap();
        assert_eq!(merged.rows.len(), 2);
        assert_eq!(merged.rows[0][0], Value::Float64(7.5));
        assert_eq!(merged.rows[0][1], Value::string("a"));
        assert_eq!(merged.rows[1][0], Value::Float64(30.0));
        assert_eq!(merged.rows[1][1], Value::string("b"));

        let alias_plan = plan_sql("SELECT toDate(ts) AS d, count() FROM t GROUP BY d").unwrap();
        assert!(
            !alias_plan.node_sql.contains(HIDDEN_GROUP_PREFIX),
            "alias GROUP BY must reuse the projected column: {}",
            alias_plan.node_sql
        );
    }

    #[test]
    fn sum_and_avg_merge_decimal_and_256bit_values_accurately() {
        use coordinator_types::U256;

        let plan = plan_sql("SELECT sum(price), avg(price), sum(big) FROM orders").unwrap();
        let dec_ty = DataType::Decimal {
            precision: 38,
            scale: 2,
        };
        // Node 1: 1 row with price = 10.00 (unscaled 1000), big = 100
        let n1 = QueryResult {
            columns: vec![
                "sum(price)".into(),
                "__cdb_avg_sum_1".into(),
                "__cdb_avg_cnt_2".into(),
                "sum(big)".into(),
                HIDDEN_COUNT_COL.into(),
            ],
            types: vec![
                dec_ty.clone(),
                dec_ty.clone(),
                DataType::UInt64,
                DataType::UInt256,
                DataType::UInt64,
            ],
            rows: vec![vec![
                Value::from_i128(1000),
                Value::from_i128(1000),
                Value::UInt64(1),
                Value::UInt256(Box::new(U256::from_u64(100))),
                Value::UInt64(1),
            ]],
        };
        // Node 2: 1 row with price = 20.50 (unscaled 2050), big = 250
        let n2 = QueryResult {
            columns: n1.columns.clone(),
            types: n1.types.clone(),
            rows: vec![vec![
                Value::from_i128(2050),
                Value::from_i128(2050),
                Value::UInt64(1),
                Value::UInt256(Box::new(U256::from_u64(250))),
                Value::UInt64(1),
            ]],
        };
        let merged = plan.merge(vec![n1, n2]).unwrap();
        assert_eq!(merged.rows.len(), 1);
        assert_eq!(merged.rows[0][0], Value::from_i128(3050));
        assert_eq!(merged.rows[0][1], Value::Float64(15.25));
        assert_eq!(
            merged.rows[0][2],
            Value::UInt256(Box::new(U256::from_u64(350)))
        );
    }

    #[test]
    fn max_and_min_displace_nan_and_distinct_and_group_by_canonicalize_nan_bits() {
        // 1. Both min(f) and max(f) must displace NaN with any real number regardless of shard order.
        let agg_plan = plan_sql("SELECT min(x), max(x) FROM floats").unwrap();
        let make_part = |min_v: f64, max_v: f64| QueryResult {
            columns: vec!["min(x)".into(), "max(x)".into(), HIDDEN_COUNT_COL.into()],
            types: vec![DataType::Float64, DataType::Float64, DataType::UInt64],
            rows: vec![vec![
                Value::Float64(min_v),
                Value::Float64(max_v),
                Value::UInt64(1),
            ]],
        };
        let merged_ab = agg_plan
            .merge(vec![make_part(10.0, 10.0), make_part(f64::NAN, f64::NAN)])
            .unwrap();
        assert_eq!(
            merged_ab.rows,
            vec![vec![Value::Float64(10.0), Value::Float64(10.0)]]
        );
        let merged_ba = agg_plan
            .merge(vec![make_part(f64::NAN, f64::NAN), make_part(10.0, 10.0)])
            .unwrap();
        assert_eq!(
            merged_ba.rows,
            vec![vec![Value::Float64(10.0), Value::Float64(10.0)]]
        );
        let merged_nan = agg_plan
            .merge(vec![
                make_part(f64::NAN, f64::NAN),
                make_part(-f64::NAN, -f64::NAN),
            ])
            .unwrap();
        assert!(matches!(
            merged_nan.rows[0].as_slice(),
            [Value::Float64(a), Value::Float64(b)] if a.is_nan() && b.is_nan()
        ));

        // 2. DISTINCT collapses -NaN and +NaN across shards into a single row.
        let dist_plan = plan_sql("SELECT DISTINCT x FROM floats").unwrap();
        let d1 = QueryResult {
            columns: vec!["x".into()],
            types: vec![DataType::Float64],
            rows: vec![vec![Value::Float64(-f64::NAN)]],
        };
        let d2 = QueryResult {
            columns: vec!["x".into()],
            types: vec![DataType::Float64],
            rows: vec![vec![Value::Float64(f64::NAN)]],
        };
        let d_merged = dist_plan.merge(vec![d1, d2]).unwrap();
        assert_eq!(d_merged.rows.len(), 1);
        assert!(matches!(d_merged.rows[0][0], Value::Float64(v) if v.is_nan()));

        // 3. GROUP BY collapses -NaN and +NaN across shards into one group.
        let grp_plan = plan_sql("SELECT x, count() FROM floats GROUP BY x").unwrap();
        let g1 = QueryResult {
            columns: vec!["x".into(), "count()".into()],
            types: vec![DataType::Float64, DataType::UInt64],
            rows: vec![vec![Value::Float64(-f64::NAN), Value::UInt64(2)]],
        };
        let g2 = QueryResult {
            columns: vec!["x".into(), "count()".into()],
            types: vec![DataType::Float64, DataType::UInt64],
            rows: vec![vec![Value::Float64(f64::NAN), Value::UInt64(3)]],
        };
        let g_merged = grp_plan.merge(vec![g1, g2]).unwrap();
        assert_eq!(g_merged.rows.len(), 1);
        assert_eq!(g_merged.rows[0][1], Value::UInt64(5));
    }

    #[test]
    fn order_by_aggregate_and_invalid_ordinals_fall_back_safely() {
        for sql in [
            "SELECT 1 FROM t ORDER BY count()",
            "SELECT 1 FROM t ORDER BY sum(v) DESC",
            "SELECT a, b FROM t ORDER BY 3",
            "SELECT a, b FROM t ORDER BY 0",
            "SELECT count() FROM t GROUP BY 2",
            "SELECT avg(v) FROM t GROUP BY 1",
        ] {
            let err = plan_sql(sql).expect_err(sql);
            assert_eq!(err.error_code(), ErrorCode::UnsupportedFeature, "{sql}");
        }
    }
}
