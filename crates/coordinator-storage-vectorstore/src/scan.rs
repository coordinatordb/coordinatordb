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
    AddressedRows, OwnedTextScan, OwnedVectorScan, RowAddress, RowLocator, RuntimeFilterBinding,
    ScanCursor, ScanMorsels, VectorAddress, VectorCandidate, VectorCandidateCursor,
    VectorMaterialization, VectorScanMorsels,
};
use coordinator_types::{Result, Row, Value};

use crate::payload_index::can_evaluate_filter_inline;
use crate::segment::{Segment, SharedCosineCutoff};
use crate::settings::Settings;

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
    seg_idx: usize,
    seg_initialized: bool,
    /** When `prewhere` evaluates inline for the current segment, holds ONLY matching live `doc_id`s. */
    filtered_docs: Option<Vec<u32>>,
    filtered_pos: usize,
    doc_id: u32,
    scratch: Vec<u8>,
}

impl SegmentsCursor {
    pub fn new(
        table: TableDef,
        segments: Vec<Arc<Segment>>,
        columns: Option<Vec<usize>>,
        include_row_locator: bool,
        prewhere: Option<&EvalExpr>,
        runtime_filters: Arc<[RuntimeFilterBinding]>,
    ) -> Self {
        Self {
            table,
            segments,
            columns,
            include_row_locator,
            prewhere: prewhere.cloned(),
            runtime_filters,
            seg_idx: 0,
            seg_initialized: false,
            filtered_docs: None,
            filtered_pos: 0,
            doc_id: 0,
            scratch: Vec::new(),
        }
    }

    fn init_current_segment(&mut self) -> Result<()> {
        self.seg_initialized = true;
        self.filtered_docs = None;
        self.filtered_pos = 0;
        self.doc_id = 0;
        if let Some(ref pred) = self.prewhere {
            let seg = &self.segments[self.seg_idx];
            if let Some(bm) = seg.evaluate_filter(&self.table, pred)? {
                self.filtered_docs = Some(bm.into_iter().collect());
            }
        }
        Ok(())
    }
}

impl ScanCursor for SegmentsCursor {
    fn next_row(&mut self) -> Result<Option<Row>> {
        if any_runtime_filter_empty(&self.runtime_filters) {
            self.seg_idx = self.segments.len();
            return Ok(None);
        }
        while self.seg_idx < self.segments.len() {
            if !self.seg_initialized {
                self.init_current_segment()?;
            }
            let seg = &self.segments[self.seg_idx];
            if let Some(ref docs) = self.filtered_docs {
                while self.filtered_pos < docs.len() {
                    let d = docs[self.filtered_pos];
                    self.filtered_pos += 1;
                    let mut row =
                        seg.read_row(&self.table, d, self.columns.as_deref(), &mut self.scratch)?;
                    if !row_passes_runtime_filters(&row, &self.runtime_filters) {
                        continue;
                    }
                    if self.include_row_locator {
                        let loc = RowLocator::new(seg.meta.id, u64::from(d));
                        row.push(Value::from_u128(loc.to_u128()));
                    }
                    return Ok(Some(row));
                }
            } else {
                while self.doc_id < seg.meta.row_count {
                    let d = self.doc_id;
                    self.doc_id += 1;
                    if !seg.tombstones.is_empty() && seg.tombstones.contains(d) {
                        continue;
                    }
                    let mut row =
                        seg.read_row(&self.table, d, self.columns.as_deref(), &mut self.scratch)?;
                    if !row_passes_runtime_filters(&row, &self.runtime_filters) {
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
        }
        Ok(None)
    }

    fn next_block(&mut self, schema: &Arc<BlockSchema>) -> Result<Option<Block>> {
        const BATCH: usize = 8_192;
        if any_runtime_filter_empty(&self.runtime_filters) {
            self.seg_idx = self.segments.len();
            return Ok(None);
        }
        while self.seg_idx < self.segments.len() {
            if !self.seg_initialized {
                self.init_current_segment()?;
            }
            let seg = &self.segments[self.seg_idx];
            if let Some(ref docs) = self.filtered_docs {
                while self.filtered_pos < docs.len() {
                    let end = (self.filtered_pos + BATCH).min(docs.len());
                    let slice = &docs[self.filtered_pos..end];
                    self.filtered_pos = end;
                    let block = seg.read_block(
                        &self.table,
                        schema,
                        slice,
                        self.columns.as_deref(),
                        self.include_row_locator,
                    )?;
                    if let Some(filtered) =
                        filter_block_with_runtime_filters(block, &self.runtime_filters)?
                    {
                        return Ok(Some(filtered));
                    }
                }
            } else {
                while self.doc_id < seg.meta.row_count {
                    let mut batch = Vec::with_capacity(
                        BATCH.min(seg.meta.row_count.saturating_sub(self.doc_id) as usize),
                    );
                    while self.doc_id < seg.meta.row_count && batch.len() < BATCH {
                        let d = self.doc_id;
                        self.doc_id += 1;
                        if !seg.tombstones.is_empty() && seg.tombstones.contains(d) {
                            continue;
                        }
                        batch.push(d);
                    }
                    if !batch.is_empty() {
                        let block = seg.read_block(
                            &self.table,
                            schema,
                            &batch,
                            self.columns.as_deref(),
                            self.include_row_locator,
                        )?;
                        if let Some(filtered) =
                            filter_block_with_runtime_filters(block, &self.runtime_filters)?
                        {
                            return Ok(Some(filtered));
                        }
                    }
                }
            }
            self.seg_idx += 1;
            self.seg_initialized = false;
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
                self.seg_idx = self.segments.len();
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
        }
        Ok(total)
    }
}

enum RangeMorselSpec {
    Range(usize, u32, u32),
    DocList(usize, Vec<u32>),
}

/** Parallel row-scan morsels splitting segments by row range (or payload-index pruned doc lists). */
pub struct SegmentRangeMorsels {
    table: TableDef,
    segments: Vec<Arc<Segment>>,
    specs: Vec<RangeMorselSpec>,
    columns: Option<Vec<usize>>,
    include_row_locator: bool,
    runtime_filters: Arc<[RuntimeFilterBinding]>,
}

impl SegmentRangeMorsels {
    pub fn new(
        table: TableDef,
        segments: Vec<Arc<Segment>>,
        columns: Option<Vec<usize>>,
        include_row_locator: bool,
        morsel_rows: u64,
        prewhere: Option<&EvalExpr>,
        runtime_filters: Arc<[RuntimeFilterBinding]>,
    ) -> Result<Self> {
        let step = morsel_rows.clamp(4_096, u32::MAX as u64) as u32;
        let use_filter = prewhere.is_some_and(|p| can_evaluate_filter_inline(&table, &segments, p));
        let mut specs = Vec::new();
        for (seg_idx, seg) in segments.iter().enumerate() {
            if use_filter
                && let Some(pred) = prewhere
                && let Some(bm) = seg.evaluate_filter(&table, pred)?
            {
                if !bm.is_empty() {
                    let docs: Vec<u32> = bm.into_iter().collect();
                    for chunk in docs.chunks(step as usize) {
                        specs.push(RangeMorselSpec::DocList(seg_idx, chunk.to_vec()));
                    }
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
        })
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
                doc_id: *start,
                end: *end,
                scratch: Vec::new(),
            })),
            RangeMorselSpec::DocList(seg_idx, docs) => Ok(Box::new(DocListCursor {
                table: &self.table,
                seg: &self.segments[*seg_idx],
                columns: self.columns.as_deref(),
                include_row_locator: self.include_row_locator,
                runtime_filters: &self.runtime_filters,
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
    docs: &'a [u32],
    pos: usize,
    scratch: Vec<u8>,
}

impl ScanCursor for DocListCursor<'_> {
    fn next_row(&mut self) -> Result<Option<Row>> {
        if any_runtime_filter_empty(self.runtime_filters) {
            self.pos = self.docs.len();
            return Ok(None);
        }
        while self.pos < self.docs.len() {
            let d = self.docs[self.pos];
            self.pos += 1;
            let mut row = self
                .seg
                .read_row(self.table, d, self.columns, &mut self.scratch)?;
            if !row_passes_runtime_filters(&row, self.runtime_filters) {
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
            self.pos = self.docs.len();
            return Ok(None);
        }
        while self.pos < self.docs.len() {
            let end = (self.pos + BATCH).min(self.docs.len());
            let slice = &self.docs[self.pos..end];
            self.pos = end;
            let block = self.seg.read_block(
                self.table,
                schema,
                slice,
                self.columns,
                self.include_row_locator,
            )?;
            if let Some(filtered) = filter_block_with_runtime_filters(block, self.runtime_filters)?
            {
                return Ok(Some(filtered));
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
    doc_id: u32,
    end: u32,
    scratch: Vec<u8>,
}

impl ScanCursor for SingleRangeCursor<'_> {
    fn next_row(&mut self) -> Result<Option<Row>> {
        if any_runtime_filter_empty(self.runtime_filters) {
            self.doc_id = self.end;
            return Ok(None);
        }
        while self.doc_id < self.end {
            let d = self.doc_id;
            self.doc_id += 1;
            if !self.seg.tombstones.is_empty() && self.seg.tombstones.contains(d) {
                continue;
            }
            let mut row = self
                .seg
                .read_row(self.table, d, self.columns, &mut self.scratch)?;
            if !row_passes_runtime_filters(&row, self.runtime_filters) {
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
            let block = self.seg.read_block(
                self.table,
                schema,
                &batch,
                self.columns,
                self.include_row_locator,
            )?;
            if let Some(filtered) = filter_block_with_runtime_filters(block, self.runtime_filters)?
            {
                return Ok(Some(filtered));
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
    rows_after: AtomicU64,
}

impl SearchMorsels {
    pub fn new(
        table: TableDef,
        segments: Vec<Arc<Segment>>,
        probe: CandidateProbe,
        settings: Settings,
        predicate: Option<&EvalExpr>,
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

        Ok(Self {
            table,
            segments,
            probe,
            settings,
            inline_predicate,
            inline_applied,
            shared_cutoff,
            rows_after: AtomicU64::new(0),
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

    fn open_candidates(
        &self,
        morsel: usize,
        filter_columns: &[usize],
        _memory: &MemoryTracker,
    ) -> Result<Box<dyn VectorCandidateCursor + '_>> {
        let seg = &self.segments[morsel];
        let allowed_owned = if let Some(pred) = &self.inline_predicate {
            seg.evaluate_filter(&self.table, pred)?
        } else {
            None
        };
        let allowed = allowed_owned.as_ref();
        let hits: Vec<(u32, f64)> = match &self.probe {
            CandidateProbe::Vector(v) => {
                let ef = (v.expansion_search as usize).max(self.settings.graph_ef_search);
                seg.search_vector(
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
                )?
            }
            CandidateProbe::Text(t) => {
                seg.search_text(t.index, &t.query, t.candidates as usize, allowed)?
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
        }
        Ok(Box::new(VecMaterialization {
            iter: rows.into_iter(),
        }))
    }

    fn rows_after_filter(&self, rows: u64) {
        self.rows_after.fetch_add(rows, Ordering::Relaxed);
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
