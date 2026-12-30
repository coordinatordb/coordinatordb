/*!
 * Sequential, parallel, vector-ANN, and BM25 full-text cursors and morsels for `VectorStore`.
 *
 * - Regular table scans stream live rows directly from on-disk column slabs without loading
 *   full segments into RAM.
 * - Vector and BM25 scans execute per-segment in parallel across morsels, apply payload
 *   filter bitmaps inline (`inline_filter_applied() == true`), and materialize payload
 *   columns ONLY for the winning global `LIMIT K` addresses.
 */

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use coordinator_catalog::TableDef;
use coordinator_columns::{Block, BlockSchema, RowSelection};
use coordinator_expr::EvalExpr;
use coordinator_memory::MemoryTracker;
use coordinator_storage::{
    AddressedRows, Bm25TermStats, OwnedTextScan, OwnedVectorScan, RowAddress, RowLocator,
    RuntimeFilterBinding, ScanCursor, ScanMetrics, ScanMorsels, VectorAddress, VectorCandidate,
    VectorCandidateCursor, VectorMaterialization, VectorScanMorsels,
};
use coordinator_types::{Result, Row, Value};

use crate::payload_index::can_evaluate_filter_inline;
use crate::segment::{Segment, SharedCosineCutoff};
use crate::settings::Settings;

/** Evaluate `pred` directly against live rows of `seg` into an exact bitmap fallback. */
fn evaluate_filter_fallback(
    seg: &Segment,
    table: &TableDef,
    pred: &EvalExpr,
    filter_columns: &[usize],
) -> Result<roaring::RoaringBitmap> {
    let mut bm = roaring::RoaringBitmap::new();
    let row_count = seg.meta.row_count;
    if row_count == 0 {
        return Ok(bm);
    }
    let schema = Arc::new(BlockSchema::new(
        table
            .columns
            .iter()
            .map(|c| c.data_type.clone())
            .collect::<Vec<_>>(),
    ));
    let requested = (!filter_columns.is_empty()).then_some(filter_columns);
    const CHUNK: usize = 4096;
    let mut docs = Vec::with_capacity(CHUNK);
    let mut doc_id = 0u32;
    while doc_id < row_count {
        docs.clear();
        while doc_id < row_count && docs.len() < CHUNK {
            if !seg.tombstones.contains(doc_id) {
                docs.push(doc_id);
            }
            doc_id += 1;
        }
        if docs.is_empty() {
            break;
        }
        let block = seg.read_block(table, &schema, &docs, requested, false)?;
        let sel = coordinator_expr::eval_block_prewhere_selection(pred, &block)?;
        let selected = sel.len(docs.len());
        for i in 0..selected {
            if let Some(&d) = docs.get(sel.source_row(i)) {
                bm.insert(d);
            }
        }
    }
    Ok(bm)
}

/** Check whether any runtime filter in `filters` is Ready with zero matching keys. */
fn any_runtime_filter_empty(filters: &[RuntimeFilterBinding]) -> bool {
    filters
        .iter()
        .any(|rf| rf.filter.data().is_some_and(|d| d.is_empty()))
}

/** Check whether a materialized row satisfies every Ready runtime filter in `filters`. */
fn row_passes_runtime_filters(row: &Row, filters: &[RuntimeFilterBinding]) -> bool {
    for rf in filters {
        if let Some(data) = rf.filter.data() {
            if data.is_empty() {
                return false;
            }
            if let Some(val) = row.get(rf.column)
                && !data.may_contain_value(val)
            {
                return false;
            }
        }
    }
    true
}

/** Apply every Ready runtime filter in `filters` to `block`, returning `None` if 0 rows survive. */
fn filter_block_with_runtime_filters(
    block: Block,
    filters: &[RuntimeFilterBinding],
) -> Result<Option<Block>> {
    if filters.is_empty() || block.rows() == 0 {
        return Ok(Some(block));
    }
    let total = block.rows();
    let mut sel = RowSelection::All;
    for rf in filters {
        let Some(data) = rf.filter.data() else {
            continue;
        };
        if data.is_empty() {
            return Ok(None);
        }
        if let Ok(col) = block.column(rf.column) {
            sel = data.filter_column(col, sel);
            if sel.len(total) == 0 {
                return Ok(None);
            }
        }
    }
    if matches!(sel, RowSelection::All) {
        Ok(Some(block))
    } else {
        Ok(Some(block.selected(sel)?))
    }
}

/** Sequential cursor scanning one or more segments with optional `RowLocator`, payload-index prewhere, and runtime filters. */
pub struct SegmentsCursor {
    table: TableDef,
    segments: Vec<Arc<Segment>>,
    columns: Option<Vec<usize>>,
    include_row_locator: bool,
    prewhere: Option<EvalExpr>,
    runtime_filters: Arc<[RuntimeFilterBinding]>,
    metrics: Option<Arc<ScanMetrics>>,
    seg_idx: usize,
    seg_initialized: bool,
    seg_read_counted: bool,
    /** When `prewhere` evaluates inline for the current segment, holds ONLY matching live `doc_id`s. */
    filtered_docs: Option<Vec<u32>>,
    filtered_pos: usize,
    doc_id: u32,
    scratch: Vec<u8>,
}

impl SegmentsCursor {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        table: TableDef,
        segments: Vec<Arc<Segment>>,
        columns: Option<Vec<usize>>,
        include_row_locator: bool,
        prewhere: Option<&EvalExpr>,
        runtime_filters: Arc<[RuntimeFilterBinding]>,
        metrics: Option<Arc<ScanMetrics>>,
    ) -> Self {
        Self {
            table,
            segments,
            columns,
            include_row_locator,
            prewhere: prewhere.cloned(),
            runtime_filters,
            metrics,
            seg_idx: 0,
            seg_initialized: false,
            seg_read_counted: false,
            filtered_docs: None,
            filtered_pos: 0,
            doc_id: 0,
            scratch: Vec::new(),
        }
    }

    fn init_current_segment(&mut self) -> Result<()> {
        self.seg_initialized = true;
        self.seg_read_counted = false;
        self.filtered_docs = None;
        self.filtered_pos = 0;
        self.doc_id = 0;
        if let Some(ref pred) = self.prewhere {
            let seg = &self.segments[self.seg_idx];
            if let Some(bm) = seg.evaluate_filter(&self.table, pred)? {
                if let Some(m) = &self.metrics {
                    m.add_rows_scanned(seg.live_rows());
                    if bm.is_empty() {
                        m.add_parts_pruned_index(1);
                    } else {
                        m.add_rows_after_prewhere(bm.len());
                    }
                }
                self.filtered_docs = Some(bm.into_iter().collect());
            }
        }
        Ok(())
    }

    #[inline]
    fn note_segment_read(&mut self) {
        if !self.seg_read_counted {
            self.seg_read_counted = true;
            if let Some(m) = &self.metrics {
                m.add_parts_read(1);
            }
        }
    }

    #[inline]
    fn abort_empty_runtime_filter(&mut self) {
        if let Some(m) = &self.metrics {
            let skip_current = usize::from(self.seg_read_counted);
            let remaining = self
                .segments
                .len()
                .saturating_sub(self.seg_idx.saturating_add(skip_current))
                as u64;
            if remaining > 0 {
                m.add_parts_pruned_runtime_filter(remaining);
            }
        }
        self.seg_idx = self.segments.len();
    }
}

impl ScanCursor for SegmentsCursor {
    fn next_row(&mut self) -> Result<Option<Row>> {
        if any_runtime_filter_empty(&self.runtime_filters) {
            self.abort_empty_runtime_filter();
            return Ok(None);
        }
        while self.seg_idx < self.segments.len() {
            if !self.seg_initialized {
                self.init_current_segment()?;
            }
            if let Some(ref docs) = self.filtered_docs {
                let docs_len = docs.len();
                while self.filtered_pos < docs_len {
                    let d = self.filtered_docs.as_ref().expect("set above")[self.filtered_pos];
                    self.filtered_pos += 1;
                    self.note_segment_read();
                    let seg = &self.segments[self.seg_idx];
                    let mut row =
                        seg.read_row(&self.table, d, self.columns.as_deref(), &mut self.scratch)?;
                    if let Some(m) = &self.metrics {
                        let bytes =
                            seg.estimate_column_bytes(&self.table, self.columns.as_deref(), 1);
                        m.add_bytes_compressed(bytes);
                        m.add_bytes_uncompressed(bytes);
                    }
                    if !row_passes_runtime_filters(&row, &self.runtime_filters) {
                        if let Some(m) = &self.metrics {
                            m.add_rows_pruned_runtime_filter(1);
                        }
                        continue;
                    }
                    if self.include_row_locator {
                        let loc = RowLocator::new(seg.meta.id, u64::from(d));
                        row.push(Value::from_u128(loc.to_u128()));
                    }
                    return Ok(Some(row));
                }
            } else {
                let row_count = self.segments[self.seg_idx].meta.row_count;
                while self.doc_id < row_count {
                    let d = self.doc_id;
                    self.doc_id += 1;
                    let seg = &self.segments[self.seg_idx];
                    if !seg.tombstones.is_empty() && seg.tombstones.contains(d) {
                        continue;
                    }
                    self.note_segment_read();
                    let seg = &self.segments[self.seg_idx];
                    let mut row =
                        seg.read_row(&self.table, d, self.columns.as_deref(), &mut self.scratch)?;
                    if let Some(m) = &self.metrics {
                        m.add_rows_scanned(1);
                        let bytes =
                            seg.estimate_column_bytes(&self.table, self.columns.as_deref(), 1);
                        m.add_bytes_compressed(bytes);
                        m.add_bytes_uncompressed(bytes);
                    }
                    if !row_passes_runtime_filters(&row, &self.runtime_filters) {
                        if let Some(m) = &self.metrics {
                            m.add_rows_pruned_runtime_filter(1);
                        }
                        continue;
                    }
                    if self.include_row_locator {
                        let loc = RowLocator::new(seg.meta.id, u64::from(d));
                        row.push(Value::from_u128(loc.to_u128()));
                    }
                    return Ok(Some(row));
                }
            }
            self.seg_idx += 1;
            self.seg_initialized = false;
            self.seg_read_counted = false;
        }
        Ok(None)
    }

    fn next_block(&mut self, schema: &Arc<BlockSchema>) -> Result<Option<Block>> {
        const BATCH: usize = 8_192;
        if any_runtime_filter_empty(&self.runtime_filters) {
            self.abort_empty_runtime_filter();
            return Ok(None);
        }
        while self.seg_idx < self.segments.len() {
            if !self.seg_initialized {
                self.init_current_segment()?;
            }
            if self.filtered_docs.is_some() {
                loop {
                    let docs_len = self.filtered_docs.as_ref().expect("set above").len();
                    if self.filtered_pos >= docs_len {
                        break;
                    }
                    let start = self.filtered_pos;
                    let end = (start + BATCH).min(docs_len);
                    self.filtered_pos = end;
                    self.note_segment_read();
                    let seg = &self.segments[self.seg_idx];
                    let slice = &self.filtered_docs.as_ref().expect("set above")[start..end];
                    let batch_rows = slice.len() as u64;
                    let block = seg.read_block(
                        &self.table,
                        schema,
                        slice,
                        self.columns.as_deref(),
                        self.include_row_locator,
                    )?;
                    if let Some(m) = &self.metrics {
                        let bytes = seg.estimate_column_bytes(
                            &self.table,
                            self.columns.as_deref(),
                            batch_rows,
                        );
                        m.add_bytes_compressed(bytes);
                        m.add_bytes_uncompressed(bytes);
                    }
                    if let Some(filtered) =
                        filter_block_with_runtime_filters(block, &self.runtime_filters)?
                    {
                        if let Some(m) = &self.metrics {
                            let pruned = batch_rows.saturating_sub(filtered.rows() as u64);
                            if pruned > 0 {
                                m.add_rows_pruned_runtime_filter(pruned);
                            }
                        }
                        return Ok(Some(filtered));
                    } else if let Some(m) = &self.metrics {
                        m.add_rows_pruned_runtime_filter(batch_rows);
                    }
                }
            } else {
                let row_count = self.segments[self.seg_idx].meta.row_count;
                while self.doc_id < row_count {
                    let seg = &self.segments[self.seg_idx];
                    let mut batch = Vec::with_capacity(
                        BATCH.min(row_count.saturating_sub(self.doc_id) as usize),
                    );
                    while self.doc_id < row_count && batch.len() < BATCH {
                        let d = self.doc_id;
                        self.doc_id += 1;
                        if !seg.tombstones.is_empty() && seg.tombstones.contains(d) {
                            continue;
                        }
                        batch.push(d);
                    }
                    if !batch.is_empty() {
                        self.note_segment_read();
                        let seg = &self.segments[self.seg_idx];
                        let batch_rows = batch.len() as u64;
                        let block = seg.read_block(
                            &self.table,
                            schema,
                            &batch,
                            self.columns.as_deref(),
                            self.include_row_locator,
                        )?;
                        if let Some(m) = &self.metrics {
                            m.add_rows_scanned(batch_rows);
                            let bytes = seg.estimate_column_bytes(
                                &self.table,
                                self.columns.as_deref(),
                                batch_rows,
                            );
                            m.add_bytes_compressed(bytes);
                            m.add_bytes_uncompressed(bytes);
                        }
                        if let Some(filtered) =
                            filter_block_with_runtime_filters(block, &self.runtime_filters)?
                        {
                            if let Some(m) = &self.metrics {
                                let pruned = batch_rows.saturating_sub(filtered.rows() as u64);
                                if pruned > 0 {
                                    m.add_rows_pruned_runtime_filter(pruned);
                                }
                            }
                            return Ok(Some(filtered));
                        } else if let Some(m) = &self.metrics {
                            m.add_rows_pruned_runtime_filter(batch_rows);
                        }
                    }
                }
            }
            self.seg_idx += 1;
            self.seg_initialized = false;
            self.seg_read_counted = false;
        }
        Ok(None)
    }

    fn count(&mut self) -> Result<u64> {
        if self
            .runtime_filters
            .iter()
            .any(|rf| !rf.filter.is_bypassed())
        {
            if any_runtime_filter_empty(&self.runtime_filters) {
                self.abort_empty_runtime_filter();
                return Ok(0);
            }
            let mut total = 0u64;
            while self.next_row()?.is_some() {
                total += 1;
            }
            return Ok(total);
        }
        let mut total = 0u64;
        while self.seg_idx < self.segments.len() {
            if !self.seg_initialized {
                self.init_current_segment()?;
            }
            let seg = &self.segments[self.seg_idx];
            if let Some(ref docs) = self.filtered_docs {
                total += (docs.len() - self.filtered_pos) as u64;
            } else if self.doc_id == 0 {
                total += seg.live_rows();
            } else {
                for d in self.doc_id..seg.meta.row_count {
                    if !seg.tombstones.contains(d) {
                        total += 1;
                    }
                }
            }
            self.seg_idx += 1;
            self.seg_initialized = false;
            self.seg_read_counted = false;
        }
        Ok(total)
    }
}

enum RangeMorselSpec {
    Range(usize, u32, u32),
    DocList(usize, Vec<u32>, bool),
}

/** Parallel row-scan morsels splitting segments by row range (or payload-index pruned doc lists). */
pub struct SegmentRangeMorsels {
    table: TableDef,
    segments: Vec<Arc<Segment>>,
    specs: Vec<RangeMorselSpec>,
    columns: Option<Vec<usize>>,
    include_row_locator: bool,
    runtime_filters: Arc<[RuntimeFilterBinding]>,
    metrics: Option<Arc<ScanMetrics>>,
    pruned_index_parts: u64,
    prewhere_rows_scanned: u64,
    prewhere_rows_after: u64,
}

impl SegmentRangeMorsels {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        table: TableDef,
        segments: Vec<Arc<Segment>>,
        columns: Option<Vec<usize>>,
        include_row_locator: bool,
        morsel_rows: u64,
        prewhere: Option<&EvalExpr>,
        runtime_filters: Arc<[RuntimeFilterBinding]>,
        metrics: Option<Arc<ScanMetrics>>,
    ) -> Result<Self> {
        let step = morsel_rows.clamp(4_096, u32::MAX as u64) as u32;
        let use_filter = prewhere.is_some_and(|p| can_evaluate_filter_inline(&table, &segments, p));
        let track = metrics.is_some();
        let mut specs = Vec::new();
        let mut pruned_index_parts = 0u64;
        let mut prewhere_rows_scanned = 0u64;
        let mut prewhere_rows_after = 0u64;
        for (seg_idx, seg) in segments.iter().enumerate() {
            if use_filter
                && let Some(pred) = prewhere
                && let Some(bm) = seg.evaluate_filter(&table, pred)?
            {
                if track {
                    prewhere_rows_scanned = prewhere_rows_scanned.saturating_add(seg.live_rows());
                }
                if !bm.is_empty() {
                    if track {
                        prewhere_rows_after = prewhere_rows_after.saturating_add(bm.len());
                    }
                    let docs: Vec<u32> = bm.into_iter().collect();
                    for (chunk_idx, chunk) in docs.chunks(step as usize).enumerate() {
                        specs.push(RangeMorselSpec::DocList(
                            seg_idx,
                            chunk.to_vec(),
                            chunk_idx == 0,
                        ));
                    }
                } else if track {
                    pruned_index_parts = pruned_index_parts.saturating_add(1);
                }
                continue;
            }
            let mut start = 0u32;
            while start < seg.meta.row_count {
                let end = start.saturating_add(step).min(seg.meta.row_count);
                specs.push(RangeMorselSpec::Range(seg_idx, start, end));
                start = end;
            }
        }
        Ok(Self {
            table,
            segments,
            specs,
            columns,
            include_row_locator,
            runtime_filters,
            metrics,
            pruned_index_parts,
            prewhere_rows_scanned,
            prewhere_rows_after,
        })
    }

    /** Record upfront segment counts and inline prewhere pruning once parallel execution is committed. */
    pub fn record_initial_metrics(&self) {
        if let Some(m) = &self.metrics {
            m.add_parts_total(self.segments.len() as u64);
            if self.pruned_index_parts > 0 {
                m.add_parts_pruned_index(self.pruned_index_parts);
            }
            if self.prewhere_rows_scanned > 0 {
                m.add_rows_scanned(self.prewhere_rows_scanned);
            }
            if self.prewhere_rows_after > 0 {
                m.add_rows_after_prewhere(self.prewhere_rows_after);
            }
        }
    }
}

impl ScanMorsels for SegmentRangeMorsels {
    fn len(&self) -> usize {
        self.specs.len()
    }

    fn open(&self, morsel: usize) -> Result<Box<dyn ScanCursor + Send + '_>> {
        match &self.specs[morsel] {
            RangeMorselSpec::Range(seg_idx, start, end) => Ok(Box::new(SingleRangeCursor {
                table: &self.table,
                seg: &self.segments[*seg_idx],
                columns: self.columns.as_deref(),
                include_row_locator: self.include_row_locator,
                runtime_filters: &self.runtime_filters,
                metrics: self.metrics.as_deref(),
                count_part: *start == 0,
                doc_id: *start,
                end: *end,
                scratch: Vec::new(),
            })),
            RangeMorselSpec::DocList(seg_idx, docs, first_of_seg) => Ok(Box::new(DocListCursor {
                table: &self.table,
                seg: &self.segments[*seg_idx],
                columns: self.columns.as_deref(),
                include_row_locator: self.include_row_locator,
                runtime_filters: &self.runtime_filters,
                metrics: self.metrics.as_deref(),
                count_part: *first_of_seg,
                docs: docs.as_slice(),
                pos: 0,
                scratch: Vec::new(),
            })),
        }
    }
}

struct DocListCursor<'a> {
    table: &'a TableDef,
    seg: &'a Segment,
    columns: Option<&'a [usize]>,
    include_row_locator: bool,
    runtime_filters: &'a [RuntimeFilterBinding],
    metrics: Option<&'a ScanMetrics>,
    count_part: bool,
    docs: &'a [u32],
    pos: usize,
    scratch: Vec<u8>,
}

impl ScanCursor for DocListCursor<'_> {
    fn next_row(&mut self) -> Result<Option<Row>> {
        if any_runtime_filter_empty(self.runtime_filters) {
            if self.count_part {
                self.count_part = false;
                if let Some(m) = self.metrics {
                    m.add_parts_pruned_runtime_filter(1);
                }
            }
            self.pos = self.docs.len();
            return Ok(None);
        }
        while self.pos < self.docs.len() {
            let d = self.docs[self.pos];
            self.pos += 1;
            if self.count_part {
                self.count_part = false;
                if let Some(m) = self.metrics {
                    m.add_parts_read(1);
                }
            }
            let mut row = self
                .seg
                .read_row(self.table, d, self.columns, &mut self.scratch)?;
            if let Some(m) = self.metrics {
                let bytes = self.seg.estimate_column_bytes(self.table, self.columns, 1);
                m.add_bytes_compressed(bytes);
                m.add_bytes_uncompressed(bytes);
            }
            if !row_passes_runtime_filters(&row, self.runtime_filters) {
                if let Some(m) = self.metrics {
                    m.add_rows_pruned_runtime_filter(1);
                }
                continue;
            }
            if self.include_row_locator {
                let loc = RowLocator::new(self.seg.meta.id, u64::from(d));
                row.push(Value::from_u128(loc.to_u128()));
            }
            return Ok(Some(row));
        }
        Ok(None)
    }

    fn next_block(&mut self, schema: &Arc<BlockSchema>) -> Result<Option<Block>> {
        const BATCH: usize = 8_192;
        if any_runtime_filter_empty(self.runtime_filters) {
            if self.count_part {
                self.count_part = false;
                if let Some(m) = self.metrics {
                    m.add_parts_pruned_runtime_filter(1);
                }
            }
            self.pos = self.docs.len();
            return Ok(None);
        }
        while self.pos < self.docs.len() {
            let end = (self.pos + BATCH).min(self.docs.len());
            let slice = &self.docs[self.pos..end];
            self.pos = end;
            if self.count_part {
                self.count_part = false;
                if let Some(m) = self.metrics {
                    m.add_parts_read(1);
                }
            }
            let batch_rows = slice.len() as u64;
            let block = self.seg.read_block(
                self.table,
                schema,
                slice,
                self.columns,
                self.include_row_locator,
            )?;
            if let Some(m) = self.metrics {
                let bytes = self
                    .seg
                    .estimate_column_bytes(self.table, self.columns, batch_rows);
                m.add_bytes_compressed(bytes);
                m.add_bytes_uncompressed(bytes);
            }
            if let Some(filtered) = filter_block_with_runtime_filters(block, self.runtime_filters)?
            {
                if let Some(m) = self.metrics {
                    let pruned = batch_rows.saturating_sub(filtered.rows() as u64);
                    if pruned > 0 {
                        m.add_rows_pruned_runtime_filter(pruned);
                    }
                }
                return Ok(Some(filtered));
            } else if let Some(m) = self.metrics {
                m.add_rows_pruned_runtime_filter(batch_rows);
            }
        }
        Ok(None)
    }
}

struct SingleRangeCursor<'a> {
    table: &'a TableDef,
    seg: &'a Segment,
    columns: Option<&'a [usize]>,
    include_row_locator: bool,
    runtime_filters: &'a [RuntimeFilterBinding],
    metrics: Option<&'a ScanMetrics>,
    count_part: bool,
    doc_id: u32,
    end: u32,
    scratch: Vec<u8>,
}

impl ScanCursor for SingleRangeCursor<'_> {
    fn next_row(&mut self) -> Result<Option<Row>> {
        if any_runtime_filter_empty(self.runtime_filters) {
            if self.count_part {
                self.count_part = false;
                if let Some(m) = self.metrics {
                    m.add_parts_pruned_runtime_filter(1);
                }
            }
            self.doc_id = self.end;
            return Ok(None);
        }
        while self.doc_id < self.end {
            let d = self.doc_id;
            self.doc_id += 1;
            if !self.seg.tombstones.is_empty() && self.seg.tombstones.contains(d) {
                continue;
            }
            if self.count_part {
                self.count_part = false;
                if let Some(m) = self.metrics {
                    m.add_parts_read(1);
                }
            }
            let mut row = self
                .seg
                .read_row(self.table, d, self.columns, &mut self.scratch)?;
            if let Some(m) = self.metrics {
                m.add_rows_scanned(1);
                let bytes = self.seg.estimate_column_bytes(self.table, self.columns, 1);
                m.add_bytes_compressed(bytes);
                m.add_bytes_uncompressed(bytes);
            }
            if !row_passes_runtime_filters(&row, self.runtime_filters) {
                if let Some(m) = self.metrics {
                    m.add_rows_pruned_runtime_filter(1);
                }
                continue;
            }
            if self.include_row_locator {
                let loc = RowLocator::new(self.seg.meta.id, u64::from(d));
                row.push(Value::from_u128(loc.to_u128()));
            }
            return Ok(Some(row));
        }
        Ok(None)
    }

    fn next_block(&mut self, schema: &Arc<BlockSchema>) -> Result<Option<Block>> {
        const BATCH: usize = 8_192;
        if any_runtime_filter_empty(self.runtime_filters) {
            if self.count_part {
                self.count_part = false;
                if let Some(m) = self.metrics {
                    m.add_parts_pruned_runtime_filter(1);
                }
            }
            self.doc_id = self.end;
            return Ok(None);
        }
        while self.doc_id < self.end {
            let mut batch =
                Vec::with_capacity(BATCH.min(self.end.saturating_sub(self.doc_id) as usize));
            while self.doc_id < self.end && batch.len() < BATCH {
                let d = self.doc_id;
                self.doc_id += 1;
                if !self.seg.tombstones.is_empty() && self.seg.tombstones.contains(d) {
                    continue;
                }
                batch.push(d);
            }
            if batch.is_empty() {
                return Ok(None);
            }
            if self.count_part {
                self.count_part = false;
                if let Some(m) = self.metrics {
                    m.add_parts_read(1);
                }
            }
            let batch_rows = batch.len() as u64;
            let block = self.seg.read_block(
                self.table,
                schema,
                &batch,
                self.columns,
                self.include_row_locator,
            )?;
            if let Some(m) = self.metrics {
                m.add_rows_scanned(batch_rows);
                let bytes = self
                    .seg
                    .estimate_column_bytes(self.table, self.columns, batch_rows);
                m.add_bytes_compressed(bytes);
                m.add_bytes_uncompressed(bytes);
            }
            if let Some(filtered) = filter_block_with_runtime_filters(block, self.runtime_filters)?
            {
                if let Some(m) = self.metrics {
                    let pruned = batch_rows.saturating_sub(filtered.rows() as u64);
                    if pruned > 0 {
                        m.add_rows_pruned_runtime_filter(pruned);
                    }
                }
                return Ok(Some(filtered));
            } else if let Some(m) = self.metrics {
                m.add_rows_pruned_runtime_filter(batch_rows);
            }
        }
        Ok(None)
    }
}

/** Candidate search mode executed per segment morsel. */
pub enum CandidateProbe {
    Vector(OwnedVectorScan),
    Text(OwnedTextScan),
}

/**
 * Parallel vector/BM25 candidate morsels: one morsel per segment.
 *
 * When a `WHERE` filter predicate is supplied and can be evaluated inline via the segment's
 * payload indexes (`eval_filter_bitmap`), `inline_filter` is `true` so `coordinator-exec`
 * skips redundant row materialization and expression evaluation.
 */
pub struct SearchMorsels {
    table: TableDef,
    segments: Vec<Arc<Segment>>,
    probe: CandidateProbe,
    settings: Settings,
    /** Predicate evaluated in parallel per segment inside `open_candidates` when inlineable. */
    inline_predicate: Option<EvalExpr>,
    /** True when either no filter was present or every segment can evaluate the filter inline. */
    inline_applied: bool,
    /** Shared approximate cosine cutoff for deep multi-segment top-K (`limit >= 64`). */
    shared_cutoff: Option<SharedCosineCutoff>,
    /** Aggregated multi-segment or cluster-wide BM25 statistics injected into Tantivy scoring. */
    text_stats: Option<Arc<Bm25TermStats>>,
    rows_after: AtomicU64,
    metrics: Option<Arc<ScanMetrics>>,
    first_round: bool,
}

impl SearchMorsels {
    pub fn new(
        table: TableDef,
        segments: Vec<Arc<Segment>>,
        probe: CandidateProbe,
        settings: Settings,
        predicate: Option<&EvalExpr>,
        metrics: Option<Arc<ScanMetrics>>,
    ) -> Result<Self> {
        let (inline_predicate, inline_applied) = if let Some(pred) = predicate {
            if can_evaluate_filter_inline(&table, &segments, pred) {
                (Some(pred.clone()), true)
            } else {
                (None, false)
            }
        } else {
            (None, true)
        };
        let shared_cutoff = match &probe {
            CandidateProbe::Vector(v)
                if segments.len() >= 2 && (v.candidates as usize) >= 48 && !v.exact =>
            {
                Some(SharedCosineCutoff::new(
                    v.candidates as usize,
                    segments.len(),
                ))
            }
            _ => None,
        };
        let text_stats = match &probe {
            CandidateProbe::Text(t) => {
                if let Some(global) = &t.global_stats {
                    Some(Arc::clone(global))
                } else if segments.len() > 1 {
                    let mut agg = Bm25TermStats::default();
                    let mut any = false;
                    for seg in &segments {
                        if let Some(seg_stats) = seg.text_term_stats(&table, t.index, &t.query)? {
                            agg.merge_from(&seg_stats);
                            any = true;
                        }
                    }
                    if any {
                        agg.clamp_invariants();
                        Some(Arc::new(agg))
                    } else {
                        None
                    }
                } else {
                    None
                }
            }
            CandidateProbe::Vector(_) => None,
        };
        let first_round = if let Some(m) = &metrics {
            let prev = m.search_rounds.fetch_add(1, Ordering::Relaxed);
            if prev == 0 {
                m.add_parts_total(segments.len() as u64);
            }
            if matches!(probe, CandidateProbe::Text(_)) {
                m.set_search_strategy("bm25");
            }
            prev == 0
        } else {
            false
        };

        Ok(Self {
            table,
            segments,
            probe,
            settings,
            inline_predicate,
            inline_applied,
            shared_cutoff,
            text_stats,
            rows_after: AtomicU64::new(0),
            metrics,
            first_round,
        })
    }
}

impl ScanMorsels for SearchMorsels {
    fn len(&self) -> usize {
        self.segments.len()
    }

    fn open(&self, morsel: usize) -> Result<Box<dyn ScanCursor + Send + '_>> {
        Ok(Box::new(SingleRangeCursor {
            table: &self.table,
            seg: &self.segments[morsel],
            columns: None,
            include_row_locator: false,
            runtime_filters: &[],
            metrics: self.metrics.as_deref(),
            count_part: true,
            doc_id: 0,
            end: self.segments[morsel].meta.row_count,
            scratch: Vec::new(),
        }))
    }
}

impl VectorScanMorsels for SearchMorsels {
    fn inline_filter_applied(&self) -> bool {
        self.inline_applied
    }

    fn row_locator(&self, address: VectorAddress) -> Option<RowLocator> {
        self.segments
            .get(address.part)
            .map(|seg| RowLocator::new(seg.meta.id, address.row))
    }

    fn open_candidates(
        &self,
        morsel: usize,
        filter_columns: &[usize],
        _memory: &MemoryTracker,
    ) -> Result<Box<dyn VectorCandidateCursor + '_>> {
        let seg = &self.segments[morsel];
        let allowed_owned = if let Some(pred) = &self.inline_predicate {
            match seg.evaluate_filter(&self.table, pred)? {
                Some(bm) => Some(bm),
                // Defense-in-depth: since `inline_filter_applied()` is true and the executor
                // skips post-filtering, NEVER fall back to unfiltered search if bitmap evaluation
                // returns `None`; evaluate `pred` directly over live segment rows instead.
                None => Some(evaluate_filter_fallback(
                    seg,
                    &self.table,
                    pred,
                    filter_columns,
                )?),
            }
        } else {
            None
        };
        if let Some(bm) = &allowed_owned
            && bm.is_empty()
        {
            if let Some(m) = &self.metrics
                && self.first_round
            {
                m.add_parts_pruned_index(1);
                m.add_rows_scanned(seg.live_rows());
            }
            return Ok(Box::new(VecCandidateCursor {
                iter: Vec::new().into_iter(),
            }));
        }
        if let Some(m) = &self.metrics
            && self.first_round
        {
            m.add_parts_read(1);
            if let Some(bm) = &allowed_owned {
                m.add_rows_after_prewhere(bm.len());
            }
        }
        let allowed = allowed_owned.as_ref();
        let hits: Vec<(u32, f64)> = match &self.probe {
            CandidateProbe::Vector(v) => {
                let ef = (v.expansion_search as usize).max(self.settings.graph_ef_search);
                seg.search_vector(
                    &self.table,
                    v.index,
                    &v.reference,
                    &v.reference_type,
                    v.candidates as usize,
                    ef,
                    self.settings.rescore_multiplier,
                    self.settings.prefilter_threshold,
                    v.exact,
                    self.segments.len() == 1,
                    self.shared_cutoff.as_ref(),
                    allowed,
                    self.metrics.as_deref(),
                )?
            }
            CandidateProbe::Text(t) => {
                let hits = seg.search_text(
                    &self.table,
                    t.index,
                    &t.query,
                    t.candidates as usize,
                    allowed,
                    self.text_stats.as_deref(),
                )?;
                if let Some(m) = &self.metrics {
                    let count = hits.len() as u64;
                    m.add_search_candidates(count);
                    m.add_search_rescored(count);
                    m.add_rows_scanned(count);
                }
                hits
            }
        };

        let need_filter_rows = !self.inline_applied && !filter_columns.is_empty();
        let mut scratch = Vec::new();
        let mut candidates = Vec::with_capacity(hits.len());
        for (doc_id, score) in hits {
            let row = if need_filter_rows {
                seg.read_row(&self.table, doc_id, Some(filter_columns), &mut scratch)?
            } else {
                Vec::new()
            };
            candidates.push(VectorCandidate {
                address: VectorAddress {
                    part: morsel,
                    row: u64::from(doc_id),
                },
                distance: score,
                row,
            });
        }
        if need_filter_rows
            && !candidates.is_empty()
            && let Some(m) = &self.metrics
        {
            let bytes = seg.estimate_column_bytes(
                &self.table,
                Some(filter_columns),
                candidates.len() as u64,
            );
            m.add_bytes_compressed(bytes);
            m.add_bytes_uncompressed(bytes);
        }
        Ok(Box::new(VecCandidateCursor {
            iter: candidates.into_iter(),
        }))
    }

    fn materialize(
        &self,
        addresses: &[VectorAddress],
        columns: &[usize],
        _memory: &MemoryTracker,
    ) -> Result<Box<dyn VectorMaterialization + '_>> {
        if addresses.is_empty() {
            return Ok(Box::new(VecMaterialization {
                iter: Vec::new().into_iter(),
            }));
        }
        let col_count = self.table.columns.len();
        let mut rows: Vec<(RowAddress, Row)> = addresses
            .iter()
            .map(|&addr| (addr, vec![Value::Null; col_count]))
            .collect();
        if columns.is_empty() {
            return Ok(Box::new(VecMaterialization {
                iter: rows.into_iter(),
            }));
        }
        // Group winning addresses by segment, sort doc_ids ascending, and materialize each
        // column in a single coalesced bulk `read_values_batch` pass per segment.
        let mut by_seg: Vec<Vec<(u32, usize)>> = vec![Vec::new(); self.segments.len()];
        for (slot, &addr) in addresses.iter().enumerate() {
            by_seg[addr.part].push((addr.row as u32, slot));
        }
        for (seg_idx, mut entries) in by_seg.into_iter().enumerate() {
            if entries.is_empty() {
                continue;
            }
            entries.sort_unstable_by_key(|&(doc_id, _)| doc_id);
            self.segments[seg_idx].read_rows_into(&self.table, &entries, columns, &mut rows)?;
            if let Some(m) = &self.metrics {
                let bytes = self.segments[seg_idx].estimate_column_bytes(
                    &self.table,
                    Some(columns),
                    entries.len() as u64,
                );
                m.add_bytes_compressed(bytes);
                m.add_bytes_uncompressed(bytes);
            }
        }
        Ok(Box::new(VecMaterialization {
            iter: rows.into_iter(),
        }))
    }

    fn rows_after_filter(&self, rows: u64) {
        self.rows_after.fetch_add(rows, Ordering::Relaxed);
        if let Some(m) = &self.metrics {
            m.add_search_after_filter(rows);
        }
    }

    fn next_candidate_limit(&self) -> Option<u64> {
        if self.inline_applied {
            return None;
        }
        match &self.probe {
            CandidateProbe::Vector(v) => {
                let max_rows = self
                    .segments
                    .iter()
                    .map(|s| s.live_rows())
                    .max()
                    .unwrap_or(0);
                if v.candidates >= max_rows {
                    None
                } else {
                    Some(v.candidates.saturating_mul(2).min(max_rows))
                }
            }
            CandidateProbe::Text(_) => None,
        }
    }

    fn materialization_granules(&self, addresses: &[VectorAddress]) -> u64 {
        let mut touched = std::collections::BTreeSet::new();
        for addr in addresses {
            touched.insert(addr.part);
        }
        touched.len() as u64
    }
}

struct VecCandidateCursor {
    iter: std::vec::IntoIter<VectorCandidate>,
}

impl VectorCandidateCursor for VecCandidateCursor {
    fn next_candidate(&mut self) -> Result<Option<VectorCandidate>> {
        Ok(self.iter.next())
    }
}

struct VecMaterialization {
    iter: std::vec::IntoIter<(RowAddress, Row)>,
}

impl AddressedRows for VecMaterialization {
    fn next_addressed_row(&mut self) -> Result<Option<(RowAddress, Row)>> {
        Ok(self.iter.next())
    }
}
