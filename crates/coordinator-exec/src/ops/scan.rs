use coordinator_catalog::TableDef;
use coordinator_expr::{EvalContext, eval};
use coordinator_plan::{KeyTerm, QBitProbe, SeqScan, SortingKeyScan, key_ranges_with};

pub(crate) use coordinator_plan::{PrefixEnd, literal_key_ranges};
use coordinator_storage::{
    Bm25GlobalStats, KeyPrefix, KeyRange, OwnedTextScan, OwnedVectorScan, QBitScan, ReadCtx,
    ScanCursor, ScanRequest, StorageTable,
};
use coordinator_types::{Error, Result, Row, Value, VectorMetric};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::ops::generated::GeneratedRead;
use crate::ops::with_outer;
use crate::row::resolve_base_table;
use crate::runtime::Runtime;
use crate::{QuerySettings, RowCursor};

/**
 * A storage cursor's row count as the `usize` [`RowCursor::count_rows`] returns.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` when the count does not fit a `usize` (a 32-bit target).
 */
pub(crate) fn row_count(n: u64) -> Result<usize> {
    usize::try_from(n)
        .map_err(|_| Error::internal(format!("row count {n} exceeds the address space")))
}

pub(crate) fn seq_scan<'a>(
    node: &'a SeqScan,
    env: Env<'a>,
    outer: &'a [Value],
) -> Result<Box<dyn RowCursor + 'a>> {
    // Resolve the requested ALIAS closure once, adding its physical inputs to the scan.
    let generated = GeneratedRead::new(
        env.plan.generated_programs(node.db, &node.table),
        node.columns.as_deref(),
        node.column_count,
    );
    let def: &'a TableDef = resolve_base_table(env.catalog, node.db, &node.table)?;
    // Resolve each base leaf against the database selected during planning.
    let table = env.storage.table(env.catalog, node.db, def)?;
    let ctx = env.storage.read(node.db)?;
    let total_rows = table.total_rows(ctx)?;
    Ok(Box::new(TableScanCursor {
        env,
        table,
        ctx,
        node,
        phase: Phase::Init,
        outer,
        generated,
        total_rows,
        reported: false,
    }))
}

/** A streaming full-table scan: opens lazily on first pull so upstream join runtime filters are visible. */
struct TableScanCursor<'a> {
    /** Statement context used to evaluate requested ALIAS expressions. */
    env: Env<'a>,
    /** The table, opened for the statement. */
    table: &'a dyn StorageTable,
    /** The read context the table is scanned through. */
    ctx: ReadCtx<'a>,
    /** The plan node carrying column projection and runtime filter consumers. */
    node: &'a SeqScan,
    /** Not started, reading, or exhausted. */
    phase: Phase<'a>,
    /** Correlation prefix prepended to every emitted row. */
    outer: &'a [Value],
    /** Requested ALIAS programs in dependency order. */
    generated: GeneratedRead<'a>,
    /** The table estimate reported once on the first pull or count. */
    total_rows: Option<u64>,
    reported: bool,
}

impl TableScanCursor<'_> {
    fn report_total(&mut self, rt: &Runtime) {
        if !self.reported {
            rt.process_total_rows(self.total_rows);
            self.reported = true;
        }
    }

    fn open(&mut self, rt: &Runtime) -> Result<()> {
        self.phase = Phase::Done;
        let runtime_filters = rt.resolve_runtime_filters(&self.node.runtime_filters);
        let scan_metrics = rt
            .profiler()
            .and_then(|profiler| profiler.ensure_current_scan_metrics());
        // Read only the physical columns required by the projection and ALIAS expressions.
        let request = ScanRequest {
            columns: self.generated.columns.as_deref(),
            include_row_locator: self.node.include_row_locator,
            runtime_filters: &runtime_filters,
            metrics: scan_metrics.as_ref(),
            ..ScanRequest::default()
        };
        self.phase = Phase::Range(self.table.scan(self.ctx, &request)?);
        Ok(())
    }
}

impl RowCursor for TableScanCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        self.report_total(rt);
        loop {
            match &mut self.phase {
                Phase::Done => return Ok(None),
                Phase::Range(rows) => {
                    let Some(mut local) = rows.next_row()? else {
                        self.phase = Phase::Done;
                        return Ok(None);
                    };
                    rt.process_read(&local);
                    rt.check_read_rows_limit()?;
                    if !self.generated.is_empty() {
                        self.generated.compute(&mut local, self.env, rt)?;
                    }
                    return Ok(Some(with_outer(self.outer, local)));
                }
                Phase::Init => self.open(rt)?,
            }
        }
    }

    fn count_rows(&mut self, rt: &mut Runtime) -> Result<usize> {
        self.report_total(rt);
        if let Phase::Init = self.phase {
            self.open(rt)?;
        }
        match std::mem::replace(&mut self.phase, Phase::Done) {
            Phase::Range(mut rows) => row_count(rows.count()?),
            _ => Ok(0),
        }
    }
}

pub(crate) struct PreparedQBit {
    column: usize,
    reference: Value,
    metric: VectorMetric,
    precision: u32,
    used_dims: usize,
    candidates: u64,
}

impl PreparedQBit {
    fn borrowed(&self) -> QBitScan<'_> {
        QBitScan {
            column: self.column,
            reference: &self.reference,
            metric: self.metric,
            precision: self.precision,
            used_dims: self.used_dims,
            candidates: self.candidates,
        }
    }
}

/** Statement-constant scan inputs owned long enough for sequential and worker execution. */
pub(crate) struct PreparedScan {
    pub ends: Vec<(PrefixEnd, PrefixEnd)>,
    projections: Vec<(u128, Vec<(PrefixEnd, PrefixEnd)>)>,
    pub vector: Option<OwnedVectorScan>,
    pub text: Option<OwnedTextScan>,
    qbit: Option<PreparedQBit>,
}

impl PreparedScan {
    pub fn ranges(&self) -> Vec<KeyRange<'_>> {
        borrow_ranges(&self.ends)
    }

    pub fn projection_ranges(&self) -> Vec<coordinator_storage::ProjectionRange<'_>> {
        self.projections
            .iter()
            .map(|(id, ends)| coordinator_storage::ProjectionRange {
                id: *id,
                ranges: borrow_ranges(ends),
            })
            .collect()
    }

    pub fn vector(&self) -> Option<coordinator_storage::VectorScan<'_>> {
        self.vector.as_ref().map(OwnedVectorScan::borrowed)
    }

    pub fn text(&self) -> Option<coordinator_storage::TextScan<'_>> {
        self.text.as_ref().map(OwnedTextScan::borrowed)
    }

    pub fn qbit(&self) -> Option<QBitScan<'_>> {
        self.qbit.as_ref().map(PreparedQBit::borrowed)
    }
}

pub(crate) fn borrow_ranges(ends: &[(PrefixEnd, PrefixEnd)]) -> Vec<KeyRange<'_>> {
    ends.iter()
        .map(|(low, high)| KeyRange {
            low: key_prefix(low),
            high: key_prefix(high),
        })
        .collect()
}

/** Evaluate all statement-constant vector, full-text, and key inputs once for every execution path. */
pub(crate) fn prepare_scan(
    node: &SortingKeyScan,
    ctx: &mut dyn coordinator_expr::EvalContext,
    outer: &[Value],
    settings: &QuerySettings,
    table_def: Option<&TableDef>,
    bm25_global_stats: Option<&Bm25GlobalStats>,
) -> Result<Option<PreparedScan>> {
    let vector_limit = node
        .vector
        .as_ref()
        .map(|probe| probe.candidates)
        .or_else(|| node.qbit.as_ref().map(|probe| probe.candidates))
        .or_else(|| node.text.as_ref().map(|probe| probe.candidates));
    if let Some(limit) = vector_limit
        && limit > settings.max_limit_for_vector_search_queries
    {
        let kind = if node.text.is_some() {
            "full-text"
        } else {
            "vector"
        };
        return Err(Error::new(
            coordinator_types::ErrorCode::InvalidArgument,
            format!(
                "{kind} search LIMIT {limit} exceeds max_limit_for_vector_search_queries={}",
                settings.max_limit_for_vector_search_queries
            ),
        ));
    }
    let Some(ends) = key_ranges(node, ctx, outer)? else {
        return Ok(None);
    };
    let vector = node
        .vector
        .as_ref()
        .map(|probe| -> Result<OwnedVectorScan> {
            Ok(OwnedVectorScan {
                index: probe.index,
                reference: eval(&probe.reference, &[], ctx)?,
                reference_type: probe.reference_type.clone(),
                candidates: candidate_limit(probe.candidates, settings)?,
                expansion_search: settings.hnsw_candidate_list_size_for_search,
                exact: settings.vector_search_filter_strategy
                    == crate::VectorFilterStrategy::PreFilter,
            })
        })
        .transpose()?;
    let text = node
        .text
        .as_ref()
        .map(|probe| -> Result<OwnedTextScan> {
            let query = eval(&probe.query, &[], ctx)?;
            let Value::String(query) = query else {
                return Err(Error::new(
                    coordinator_types::ErrorCode::IllegalTypeOfArgument,
                    "bm25 query must be String",
                ));
            };
            let query = String::from_utf8(query.into_vec()).map_err(|_| {
                Error::new(
                    coordinator_types::ErrorCode::InvalidArgument,
                    "bm25 query must contain valid UTF-8",
                )
            })?;
            let global_stats = bm25_global_stats.and_then(|stats| {
                let column_name = table_def.and_then(|def| {
                    let index = def
                        .skipping_indexes()
                        .iter()
                        .find(|idx| idx.id == probe.index)?;
                    let &col_idx = index.dependencies.first()?;
                    def.columns.get(col_idx).map(|col| col.name.as_str())
                });
                stats.lookup(probe.index, column_name, &query)
            });
            Ok(OwnedTextScan {
                index: probe.index,
                query,
                candidates: probe.candidates,
                global_stats,
            })
        })
        .transpose()?;
    let qbit = node
        .qbit
        .as_ref()
        .filter(|_| {
            settings.vector_search_filter_strategy != crate::VectorFilterStrategy::PreFilter
        })
        .map(|probe| prepare_qbit(probe, ctx, settings))
        .transpose()?;
    let mut projections = Vec::with_capacity(node.projection_keys.len());
    for (id, terms) in &node.projection_keys {
        let Some(bounds) = key_ranges_for_terms(terms, ctx, outer)? else {
            return Ok(None);
        };
        projections.push((*id, bounds));
    }
    Ok(Some(PreparedScan {
        ends,
        vector,
        text,
        qbit,
        projections,
    }))
}

fn candidate_limit(limit: u64, settings: &QuerySettings) -> Result<u64> {
    let candidates = (limit as f64 * settings.vector_search_index_fetch_multiplier).ceil();
    if !candidates.is_finite() || candidates < 0.0 || candidates >= u64::MAX as f64 {
        return Err(Error::new(
            coordinator_types::ErrorCode::InvalidArgument,
            "vector search candidate limit exceeds UInt64",
        ));
    }
    Ok(candidates as u64)
}

fn prepare_qbit(
    probe: &QBitProbe,
    ctx: &mut dyn coordinator_expr::EvalContext,
    settings: &QuerySettings,
) -> Result<PreparedQBit> {
    Ok(PreparedQBit {
        column: probe.column,
        reference: eval(&probe.reference, &[], ctx)?,
        metric: probe.metric,
        precision: probe.precision,
        used_dims: probe.used_dims,
        candidates: candidate_limit(probe.candidates, settings)?,
    })
}

enum Phase<'a> {
    /** Not started: evaluate the constraint on the first pull. */
    Init,
    /** A range scan in flight. */
    Range(Box<dyn ScanCursor + 'a>),
    /** Exhausted. */
    Done,
}

/**
 * Build a scan of a table with a sorting key ([`SortingKeyScan`]): the rows in the key
 * ranges the node's key terms give, with the columns the statement reads.
 *
 * Opens the table eagerly; the key terms are evaluated on the first pull (or count), once:
 * their values read no local column. Unrequested physical columns come back NULL;
 * requested ALIAS expressions are evaluated after their physical inputs are read.
 *
 * # Errors
 *
 * * `INTERNAL_ERROR` - `node.db` names no live database.
 * * `UNKNOWN_TABLE` `Unknown table NAME` - `node.table` does not exist there.
 * * Propagates the errors of opening the table ([`StorageView::table`]).
 *
 * # Examples
 *
 * ```ignore
 * // SELECT b FROM t WHERE a IN (1, 2) on t(a, b) ORDER BY a: two key ranges, column b.
 * let mut rows = sorting_key_scan(&node, env, &[])?;
 * while let Some(row) = rows.next_row(rt)? { /* row = [NULL or a, b] */ }
 * ```
 *
 * [`StorageView::table`]: coordinator_storage::StorageView::table
 */
pub(crate) fn sorting_key_scan<'a>(
    node: &'a SortingKeyScan,
    env: Env<'a>,
    outer: &'a [Value],
) -> Result<Box<dyn RowCursor + 'a>> {
    let def: &'a TableDef = resolve_base_table(env.catalog, node.db, &node.table)?;
    let table = env.storage.table(env.catalog, node.db, def)?;
    let ctx = env.storage.read(node.db)?;
    let generated = GeneratedRead::new(
        env.plan.generated_programs(node.db, &node.table),
        node.columns.as_deref(),
        node.column_count,
    );
    // The generated-read state adds physical dependencies to a narrowed projection.
    Ok(Box::new(SortingKeyScanCursor {
        env,
        table,
        ctx,
        node,
        outer,
        phase: Phase::Init,
        generated,
        total_rows: table.total_rows(ctx)?,
        reported: false,
    }))
}

/** The streaming state behind [`sorting_key_scan`]. */
struct SortingKeyScanCursor<'a> {
    /** Statement context used to evaluate key bounds and requested ALIAS values. */
    env: Env<'a>,
    /** The table, opened for the statement. */
    table: &'a dyn StorageTable,
    /** The context the table is read through. */
    ctx: ReadCtx<'a>,
    /** The plan node: the key terms and the columns read. */
    node: &'a SortingKeyScan,
    /** Correlation prefix prepended to every emitted row. */
    outer: &'a [Value],
    /** Not started, reading, or exhausted (`Phase::Range` is the storage scan). */
    phase: Phase<'a>,
    /** Requested ALIAS programs and their physical inputs. */
    generated: GeneratedRead<'a>,
    total_rows: Option<u64>,
    reported: bool,
}

impl RowCursor for SortingKeyScanCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        if !self.reported {
            rt.process_total_rows(self.total_rows);
            self.reported = true;
        }
        loop {
            match &mut self.phase {
                Phase::Done => return Ok(None),
                Phase::Range(rows) => {
                    let Some(mut local) = rows.next_row()? else {
                        self.phase = Phase::Done;
                        return Ok(None);
                    };
                    rt.process_read(&local);
                    rt.check_read_rows_limit()?;
                    if !self.generated.is_empty() {
                        self.generated.compute(&mut local, self.env, rt)?;
                    }
                    return Ok(Some(with_outer(self.outer, local)));
                }
                Phase::Init => self.open(rt)?,
            }
        }
    }

    /**
     * Fast `count(*)`: the storage cursor's count, which an engine may answer without
     * reading a row (a `ColumnStore` table sums the row counts of its parts when no
     * range skips any). Generated columns never add or remove a row, so none is computed.
     *
     * Under `FINAL`, drains via [`Self::next_row`] so deadline/cancellation checks and
     * `max_read_rows` accounting remain active across the streaming merge.
     */
    fn count_rows(&mut self, rt: &mut Runtime) -> Result<usize> {
        if self.node.final_merge {
            rt.check_deadline()?;
            let mut rows = 0usize;
            while self.next_row(rt)?.is_some() {
                rows = rows.saturating_add(1);
                if rows.is_multiple_of(1024) {
                    rt.check_deadline()?;
                }
            }
            rt.check_deadline()?;
            return Ok(rows);
        }
        if !self.reported {
            rt.process_total_rows(self.total_rows);
            self.reported = true;
        }
        if let Phase::Init = self.phase {
            self.open(rt)?;
        }
        match std::mem::replace(&mut self.phase, Phase::Done) {
            Phase::Range(mut rows) => row_count(rows.count()?),
            _ => Ok(0),
        }
    }
}

impl SortingKeyScanCursor<'_> {
    /**
     * Evaluate the key terms ([`key_ranges`]) and start the storage scan, or finish when
     * no row can pass.
     *
     * # Errors
     *
     * Propagates key-value evaluation errors and the errors of starting the scan.
     */
    fn open(&mut self, rt: &mut Runtime) -> Result<()> {
        self.phase = Phase::Done;
        let settings = rt.query_settings().clone();
        let bm25_global_stats = rt.bm25_global_stats().cloned();
        let mut ctx = EvalCtx {
            rt,
            env: self.env,
            outer: self.outer,
        };
        let Some(prepared) = prepare_scan(
            self.node,
            &mut ctx,
            self.outer,
            &settings,
            Some(self.table.def()),
            bm25_global_stats.as_deref(),
        )?
        else {
            return Ok(());
        };
        let ranges = prepared.ranges();
        let runtime_filters = rt.resolve_runtime_filters(&self.node.runtime_filters);
        let scan_metrics = rt
            .profiler()
            .and_then(|profiler| profiler.ensure_current_scan_metrics());
        let request = ScanRequest {
            columns: self.generated.columns.as_deref(),
            prewhere: self.node.prewhere.as_ref(),
            key_ranges: &ranges,
            projection_ranges: &prepared.projection_ranges(),
            indexes: &self.node.indexes,
            partition_filter: &self.node.partition_filter,
            vector: prepared.vector(),
            text: prepared.text(),
            qbit: prepared.qbit(),
            null_maps: &self.node.null_maps,
            lengths: &self.node.lengths,
            probe_read_ahead: false,
            include_row_locator: self.node.include_row_locator,
            runtime_filters: &runtime_filters,
            metrics: scan_metrics.as_ref(),
            final_merge: self.node.final_merge,
        };
        self.phase = Phase::Range(self.table.scan(self.ctx, &request)?);
        Ok(())
    }
}

/**
 * The key ranges the key terms of `node` give, evaluated with `ctx` over the registers
 * `outer` (their values read no column), or `None` when no row can pass (a list of
 * values that are all NULL, a NULL range bound). Each range is its two ends, owned, for
 * [`key_prefix`] to borrow into a [`KeyRange`]; no terms give no range (every row).
 *
 * The values of the [`KeyTerm::Values`] terms multiply into equality prefixes (the
 * planner caps their product), and the last term's [`KeyTerm::Range`], if any, bounds
 * the column after each prefix: `a IN (1, 2) AND b > 5` asks for the keys above
 * `(1, 5)` that start with `1`, and the same for `2`.
 *
 * # Errors
 *
 * Propagates key-value evaluation errors.
 *
 * # Examples
 *
 * ```ignore
 * // WHERE a IN (1, 2) on t(a, b) ORDER BY a: [(Some(([1], true)), Some(([1], true))), ...]
 * let ends = key_ranges(&node, &mut ctx, &[])?.unwrap();
 * assert_eq!(ends.len(), 2);
 * ```
 */
pub(crate) fn key_ranges(
    node: &SortingKeyScan,
    ctx: &mut dyn EvalContext,
    outer: &[Value],
) -> Result<Option<Vec<(PrefixEnd, PrefixEnd)>>> {
    key_ranges_for_terms(&node.key, ctx, outer)
}

/**
 * Evaluate the same key terms for a scan or a mutation predicate. `None` means that no
 * key can match; an empty list means every key, as for [`key_ranges`].
 *
 * # Errors
 *
 * The evaluation errors of the terms' values.
 */
pub(crate) fn key_ranges_for_terms(
    terms: &[KeyTerm],
    ctx: &mut dyn EvalContext,
    outer: &[Value],
) -> Result<Option<Vec<(PrefixEnd, PrefixEnd)>>> {
    key_ranges_with(terms, |expr| eval(expr, outer, ctx))
}

/** One owned end of a key range (`values`, `inclusive`) as the request borrows it. */
pub(crate) fn key_prefix(end: &PrefixEnd) -> Option<KeyPrefix<'_>> {
    end.as_ref().map(|(values, inclusive)| KeyPrefix {
        values,
        inclusive: *inclusive,
    })
}
