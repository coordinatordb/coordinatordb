/*! Full-text candidate tasks with loaded-block statistics and exact fallback reads. */

use std::collections::{BTreeSet, HashMap};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering as AtomicOrder;

use coordinator_catalog::SkippingIndexKind;
use coordinator_files::FileStore;
use coordinator_memory::{MemoryTracker, Reservation};
use coordinator_storage::{
    Bm25TermStats, IndexFilter, OwnedTextScan, RowLocator, ScanCursor, ScanMetrics, ScanMorsels,
    VectorAddress, VectorCandidateCursor, VectorMaterialization, VectorScanMorsels,
};
use coordinator_types::Result;
use roaring::RoaringTreemap;

use crate::cache::PartSource;
use crate::observer::Observer;
use crate::parts::PartEntry;
use crate::text_index::{CorpusStats, LoadedTextIndex, TextBuilder};
use crate::tx::TxOverlay;

use super::addressed::{AddressSnapshot, AddressedCursor, AnnCandidates};
use super::cursor::{PartSelection, PartsCursor};
use super::metrics::PartTracker;
use super::pruning::{OwnedRange, may_hold, primary_ranges};
use super::{ReadSchema, table_block_schema};

/**
 * Accumulate exact BM25 corpus statistics over unmaterialized or transaction-invalidated
 * granules of `part` by scanning only `text_column` through `PartsCursor` (honoring delete
 * masks, transaction patches, and missing-column defaults).
 */
#[allow(clippy::too_many_arguments)]
fn accumulate_exact_block_stats(
    files: &dyn FileStore,
    table_id: u128,
    overlay: Option<Arc<TxOverlay>>,
    schema: &Arc<ReadSchema>,
    part: &Arc<PartEntry>,
    text_column: usize,
    granules: Range<u64>,
    query: &str,
    terms: &mut Option<Vec<String>>,
    analyzer: &mut Option<tantivy::tokenizer::TextAnalyzer>,
    stats: &mut CorpusStats,
) -> Result<()> {
    if granules.start >= granules.end {
        return Ok(());
    }
    if analyzer.is_none() {
        let (parsed_terms, default_analyzer) = crate::text_index::prepare_exact_stats(query)?;
        if terms.is_none() {
            *terms = Some(parsed_terms);
        }
        *analyzer = Some(default_analyzer);
    }
    let query_terms = terms.as_deref().expect("query terms initialized");
    let analyzer = analyzer.as_mut().expect("analyzer initialized");
    let mut cursor = PartsCursor {
        source: PartSource::with_overlay(files, table_id, overlay),
        shared_files: None,
        probe_read_ahead: false,
        block_schema: table_block_schema(schema),
        schema: Arc::clone(schema),
        observer: None,
        read: vec![text_column],
        ranges: Vec::new(),
        indexes: Arc::from([]),
        prewhere: None,
        runtime_filters: Arc::from([]),
        parts: vec![(Arc::clone(part), PartSelection::Granules(Some(granules)))].into_iter(),
        current: None,
        emitted_row: None,
        sorted: None,
        include_row_locator: false,
        part_indices: std::collections::HashMap::new(),
        metrics: None,
        part_tracker: None,
        granules_precounted: true,
    };
    while let Some(row) = cursor.next_row()? {
        crate::text_index::add_exact_document_stats(
            analyzer,
            &row[text_column],
            query_terms,
            stats,
        )?;
    }
    Ok(())
}

/**
 * Collect corpus-level BM25 term statistics across all active parts in `parts`.
 *
 * Uses materialized full-text index blocks directly when available, and falls back to exact
 * single-column scans for unmaterialized or transaction-invalidated blocks so distributed
 * `bm25_global_idf` queries never treat unindexed live documents as an empty corpus.
 */
pub(crate) fn collect_bm25_term_stats(
    files: &dyn FileStore,
    table_id: u128,
    overlay: Option<Arc<TxOverlay>>,
    schema: &Arc<ReadSchema>,
    parts: &[Arc<PartEntry>],
    index_id: u128,
    query: &str,
) -> Result<Option<Bm25TermStats>> {
    let Some(index) = schema
        .shape
        .def
        .skipping_indexes()
        .iter()
        .find(|idx| idx.id == index_id && matches!(idx.kind, SkippingIndexKind::FullText(_)))
    else {
        return Ok(None);
    };
    let Some(&text_column) = index.dependencies.first() else {
        return Ok(None);
    };
    let source = PartSource::with_overlay(files, table_id, overlay.clone());
    let gran = (index.granularity as u64).max(1);
    let mut terms: Option<Vec<String>> = None;
    let mut analyzer: Option<tantivy::tokenizer::TextAnalyzer> = None;
    let mut stats = CorpusStats::default();
    for part in parts {
        if part.marks == 0 {
            continue;
        }
        let reader = source.open(part.name, &schema.shape.def, &schema.shape.key)?;
        let block_count = part.marks.div_ceil(gran);
        let mut exact_start: Option<u64> = None;
        for ordinal in 0..block_count {
            if let Some(block) = crate::part::skipping::load_text(
                &reader,
                index,
                ordinal,
                schema.shape.def.storage.metadata_revision,
            )? {
                if let Some(start) = exact_start.take() {
                    let end = (ordinal * gran).min(part.marks);
                    accumulate_exact_block_stats(
                        files,
                        table_id,
                        overlay.clone(),
                        schema,
                        part,
                        text_column,
                        start..end,
                        query,
                        &mut terms,
                        &mut analyzer,
                        &mut stats,
                    )?;
                }
                if terms.is_none() {
                    terms = Some(block.terms(query)?);
                }
                if let Some(terms) = &terms {
                    block.add_stats(terms, &mut stats);
                }
            } else if exact_start.is_none() {
                exact_start = Some(ordinal * gran);
            }
        }
        if let Some(start) = exact_start {
            accumulate_exact_block_stats(
                files,
                table_id,
                overlay.clone(),
                schema,
                part,
                text_column,
                start..part.marks,
                query,
                &mut terms,
                &mut analyzer,
                &mut stats,
            )?;
        }
    }
    let mut out = Bm25TermStats {
        total_docs: stats.documents,
        total_field_tokens: stats.tokens,
        term_doc_freqs: stats.frequencies,
    };
    out.clamp_invariants();
    Ok(Some(out))
}

#[derive(Debug, Clone)]
enum TextTask {
    Search { part: usize, ordinal: u64 },
    Exact { part: usize, granules: Range<u64> },
}

/** Independent inverted-index and exact-fallback tasks over one pinned snapshot. */
pub(crate) struct TextMorsels {
    snapshot: AddressSnapshot,
    /** Original index of each filtered part in the full statement snapshot `PartVersion`. */
    snapshot_part_indices: Vec<u64>,
    read: Vec<usize>,
    index: coordinator_catalog::SkippingIndex,
    probe: OwnedTextScan,
    stats: CorpusStats,
    tasks: Vec<TextTask>,
}

impl std::ops::Deref for TextMorsels {
    type Target = AddressSnapshot;

    fn deref(&self) -> &AddressSnapshot {
        &self.snapshot
    }
}

impl TextMorsels {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        files: Arc<dyn FileStore>,
        table_id: u128,
        overlay: Option<Arc<TxOverlay>>,
        schema: Arc<ReadSchema>,
        observer: Option<Arc<dyn Observer>>,
        read: Vec<usize>,
        ranges: &[OwnedRange],
        indexes: &[IndexFilter],
        snapshot_parts: &[Arc<PartEntry>],
        parts: &[Arc<PartEntry>],
        probe: OwnedTextScan,
        morsel_rows: u64,
        metrics: Option<Arc<ScanMetrics>>,
        part_counts: Option<(u64, u64, u64)>,
    ) -> Result<Option<Self>> {
        let Some(index) = schema
            .shape
            .def
            .skipping_indexes()
            .iter()
            .find(|index| index.id == probe.index)
            .cloned()
        else {
            return Ok(None);
        };
        let SkippingIndexKind::FullText(_) = index.kind else {
            return Err(coordinator_types::Error::internal(
                "TextMorsels requires a full-text index",
            ));
        };
        let index_by_name: HashMap<crate::part::PartName, u64> = snapshot_parts
            .iter()
            .enumerate()
            .map(|(idx, part)| (part.name, idx as u64))
            .collect();
        let parts: Vec<_> = parts
            .iter()
            .filter(|part| may_hold(&schema.shape.key, ranges, part))
            .cloned()
            .collect();
        let snapshot_part_indices: Vec<u64> = parts
            .iter()
            .enumerate()
            .map(|(fallback_idx, part)| {
                index_by_name
                    .get(&part.name)
                    .copied()
                    .unwrap_or(fallback_idx as u64)
            })
            .collect();
        let source = PartSource::with_overlay(&*files, table_id, overlay.clone())
            .with_metrics(metrics.clone());
        let mut tasks = Vec::new();
        let mut terms = None;
        let mut analyzer: Option<tantivy::tokenizer::TextAnalyzer> = None;
        let has_global_stats = probe.global_stats.is_some();
        let mut stats = if let Some(global) = &probe.global_stats {
            let mut clamped = (**global).clone();
            clamped.clamp_invariants();
            CorpusStats {
                documents: clamped.total_docs,
                tokens: clamped.total_field_tokens,
                frequencies: clamped.term_doc_freqs,
            }
        } else {
            CorpusStats::default()
        };
        let mut granules_total = 0u64;
        let mut granules_pruned_pk = 0u64;
        let gran = (index.granularity as u64).max(1);
        for (part_index, part) in parts.iter().enumerate() {
            granules_total += part.marks;
            let reader = source.open(part.name, &schema.shape.def, &schema.shape.key)?;
            let selected = primary_ranges(&schema.shape.key, ranges, &reader, part)?;
            let pk_kept: u64 = selected.iter().map(|r| r.end - r.start).sum();
            granules_pruned_pk += part.marks.saturating_sub(pk_kept);
            if selected.is_empty() {
                continue;
            }
            // Collect only the index blocks intersecting the primary-key ranges.
            let mut ordinals = BTreeSet::new();
            for range in &selected {
                if range.start >= range.end {
                    continue;
                }
                let first_ord = range.start / gran;
                let last_ord = (range.end - 1) / gran;
                for ord in first_ord..=last_ord {
                    ordinals.insert(ord);
                }
            }
            let step = morsel_rows.max(1).div_ceil(part.granularity).max(1);
            for ordinal in ordinals {
                // Probe the index block via PartCache (search shards) to accumulate lightweight
                // corpus statistics without pinning every block of the table in this struct.
                let block = crate::part::skipping::load_text(
                    &reader,
                    &index,
                    ordinal,
                    schema.shape.def.storage.metadata_revision,
                )?;
                if let Some(block) = &block {
                    if !has_global_stats {
                        if terms.is_none() {
                            terms = Some(block.terms(&probe.query)?);
                        }
                        if let Some(terms) = &terms {
                            block.add_stats(terms, &mut stats);
                        }
                    }
                    tasks.push(TextTask::Search {
                        part: part_index,
                        ordinal,
                    });
                } else {
                    let block_start = ordinal * gran;
                    let block_end = ((ordinal + 1) * gran).min(part.marks);
                    let text_column = index.dependencies[0];
                    for range in &selected {
                        let start = range.start.max(block_start);
                        let end = range.end.min(block_end);
                        if !has_global_stats && start < end {
                            accumulate_exact_block_stats(
                                &*files,
                                table_id,
                                overlay.clone(),
                                &schema,
                                part,
                                text_column,
                                start..end,
                                &probe.query,
                                &mut terms,
                                &mut analyzer,
                                &mut stats,
                            )?;
                        }
                        let mut first = start;
                        while first < end {
                            let chunk_end = (first + step).min(end);
                            tasks.push(TextTask::Exact {
                                part: part_index,
                                granules: first..chunk_end,
                            });
                            first = chunk_end;
                        }
                    }
                }
            }
        }
        let part_tracker = if let Some(m) = &metrics {
            m.set_search_strategy("bm25");
            let first_round = m.search_rounds.fetch_add(1, AtomicOrder::Relaxed) == 0;
            if first_round {
                if let Some((total, pruned_part, pruned_pk)) = part_counts {
                    m.add_parts_total(total);
                    m.add_parts_pruned_partition(pruned_part);
                    m.add_parts_pruned_pk(pruned_pk);
                }
                m.add_granules_total(granules_total);
                if granules_pruned_pk > 0 {
                    m.add_granules_pruned_pk(granules_pruned_pk);
                }
            }
            Some(Arc::new(PartTracker::new(&parts)))
        } else {
            None
        };
        Ok(Some(Self {
            snapshot: AddressSnapshot {
                files,
                table_id,
                overlay,
                schema,
                observer,
                indexes: Arc::from(indexes),
                parts: Arc::new(parts),
                metrics,
                part_tracker,
            },
            snapshot_part_indices,
            read,
            index,
            probe,
            stats,
            tasks,
        }))
    }

    fn task(&self, morsel: usize) -> Result<&TextTask> {
        self.tasks.get(morsel).ok_or_else(|| {
            coordinator_types::Error::internal(format!(
                "morsel {morsel} of a full-text scan of {} morsels",
                self.tasks.len()
            ))
        })
    }

    fn exact_cursor<'a>(
        &'a self,
        part: usize,
        granules: Range<u64>,
        filter_columns: &[usize],
        memory: &MemoryTracker,
    ) -> Result<Box<dyn VectorCandidateCursor + 'a>> {
        let text_column = self.index.dependencies[0];
        let mut read = Vec::with_capacity(filter_columns.len() + 1);
        read.push(text_column);
        read.extend(filter_columns);
        read.sort_unstable();
        read.dedup();
        let SkippingIndexKind::FullText(def) = self.index.kind else {
            unreachable!("validated in TextMorsels::new")
        };
        let mut builder = TextBuilder::new(def, &self.index.data_type)?;
        let mut source = AddressedCursor::new(
            self,
            vec![(part, PartSelection::Granules(Some(granules)))],
            read,
            true,
            None,
            memory,
            0,
        )?;
        while let Some((address, row)) = source.next()? {
            builder.push(address.row, &row[text_column])?;
        }
        let bytes = builder.finish()?;
        let index = LoadedTextIndex::load(def, &bytes)?;
        if self.probe.global_stats.is_some() && self.stats.documents == 0 {
            let held = score_reservation(&[], memory)?;
            return Ok(Box::new(AnnCandidates::Addresses {
                candidates: Vec::new().into_iter(),
                part,
                _held: held,
            }));
        }
        let effective_stats = if self.probe.global_stats.is_some() || self.stats.documents > 0 {
            self.stats.clone()
        } else {
            let mut local = CorpusStats::default();
            let terms = index.terms(&self.probe.query)?;
            index.add_stats(&terms, &mut local);
            local
        };
        let scores = index.search(&self.probe.query, &effective_stats)?;
        if let Some(m) = &self.metrics {
            m.add_search_candidates(scores.len() as u64);
        }
        let held = score_reservation(&scores, memory)?;
        if filter_columns.is_empty() && self.indexes.is_empty() {
            return Ok(Box::new(AnnCandidates::Addresses {
                candidates: scores.into_iter(),
                part,
                _held: held,
            }));
        }
        let selected = RoaringTreemap::from_iter(scores.iter().map(|(row, _)| *row));
        let rows = AddressedCursor::new(
            self,
            vec![(part, PartSelection::Rows(selected))],
            filter_columns.to_vec(),
            true,
            None,
            memory,
            scores.len(),
        )?;
        Ok(Box::new(AnnCandidates::Materialized {
            scores: scores.into_iter().collect(),
            rows,
            _held: held,
        }))
    }

    /**
     * Load one cached full-text index block on demand and filter out any rows removed by
     * the part's delete mask, avoiding eager whole-table pinning and exact-rebuild cliffs.
     */
    fn search_block(&self, part: usize, ordinal: u64) -> Result<Option<Vec<(u64, f64)>>> {
        let entry = &self.parts[part];
        let source = PartSource::with_overlay(&*self.files, self.table_id, self.overlay.clone())
            .with_metrics(self.metrics.clone());
        let reader = source.open(entry.name, &self.schema.shape.def, &self.schema.shape.key)?;
        if let Some(m) = &self.metrics
            && let Some(t) = &self.part_tracker
        {
            t.mark_read(entry.name, m);
        }
        let Some(block) = crate::part::skipping::load_text(
            &reader,
            &self.index,
            ordinal,
            self.schema.shape.def.storage.metadata_revision,
        )?
        else {
            return Ok(None);
        };
        if self.probe.global_stats.is_some() && self.stats.documents == 0 {
            return Ok(Some(Vec::new()));
        }
        let removed = source.mask(entry)?;
        let mut scores = block.search(&self.probe.query, &self.stats)?;
        if let Some(mask) = removed {
            scores.retain(|(row, _)| !mask.contains(*row));
        }
        if let Some(m) = &self.metrics {
            m.add_search_candidates(scores.len() as u64);
        }
        Ok(Some(scores))
    }

    fn opened(&self, morsel: usize) {
        if let Some(observer) = &self.observer {
            observer.morsel_opened(&self.schema.shape.def.name, morsel);
        }
    }
}

impl ScanMorsels for TextMorsels {
    fn len(&self) -> usize {
        self.tasks.len()
    }

    fn open(&self, morsel: usize) -> Result<Box<dyn ScanCursor + Send + '_>> {
        let task = self.task(morsel)?.clone();
        self.opened(morsel);
        let mut segments = Vec::new();
        match task {
            TextTask::Search { part, ordinal } => {
                if let Some(scores) = self.search_block(part, ordinal)? {
                    let layout = self.parts[part].layout();
                    let granules: BTreeSet<_> =
                        scores.iter().map(|&(row, _)| layout.granule(row)).collect();
                    for granule in granules {
                        segments.push((
                            Arc::clone(&self.parts[part]),
                            PartSelection::Granules(Some(granule..granule + 1)),
                        ));
                    }
                } else {
                    let first = ordinal * self.index.granularity as u64;
                    let end = (first + self.index.granularity as u64).min(self.parts[part].marks);
                    let mut candidates =
                        self.exact_cursor(part, first..end, &[], &MemoryTracker::unlimited())?;
                    let layout = self.parts[part].layout();
                    let mut selected = BTreeSet::new();
                    while let Some(candidate) = candidates.next_candidate()? {
                        selected.insert(layout.granule(candidate.address.row));
                    }
                    for granule in selected {
                        segments.push((
                            Arc::clone(&self.parts[part]),
                            PartSelection::Granules(Some(granule..granule + 1)),
                        ));
                    }
                }
            }
            TextTask::Exact { part, granules } => {
                let mut candidates =
                    self.exact_cursor(part, granules, &[], &MemoryTracker::unlimited())?;
                let layout = self.parts[part].layout();
                let mut selected = BTreeSet::new();
                while let Some(candidate) = candidates.next_candidate()? {
                    selected.insert(layout.granule(candidate.address.row));
                }
                for granule in selected {
                    segments.push((
                        Arc::clone(&self.parts[part]),
                        PartSelection::Granules(Some(granule..granule + 1)),
                    ));
                }
            }
        }
        Ok(Box::new(PartsCursor {
            source: PartSource::with_overlay(&*self.files, self.table_id, self.overlay.clone())
                .with_metrics(self.metrics.clone()),
            shared_files: None,
            probe_read_ahead: false,
            block_schema: table_block_schema(&self.schema),
            schema: Arc::clone(&self.schema),
            observer: self.observer.as_deref(),
            read: self.read.clone(),
            ranges: Vec::new(),
            indexes: Arc::clone(&self.indexes),
            prewhere: None,
            runtime_filters: Arc::from([]),
            parts: segments.into_iter(),
            current: None,
            emitted_row: None,
            sorted: None,
            include_row_locator: false,
            part_indices: std::collections::HashMap::new(),
            metrics: self.metrics.clone(),
            part_tracker: self.part_tracker.clone(),
            granules_precounted: true,
        }))
    }
}

fn score_reservation(scores: &[(u64, f64)], memory: &MemoryTracker) -> Result<Reservation> {
    let mut held = Reservation::batched(memory);
    held.grow(std::mem::size_of_val(scores) as u64)?;
    Ok(held)
}

impl VectorScanMorsels for TextMorsels {
    fn open_candidates(
        &self,
        morsel: usize,
        filter_columns: &[usize],
        memory: &MemoryTracker,
    ) -> Result<Box<dyn VectorCandidateCursor + '_>> {
        let task = self.task(morsel)?.clone();
        self.opened(morsel);
        let (part, scores) = match task {
            TextTask::Search { part, ordinal } => {
                let Some(scores) = self.search_block(part, ordinal)? else {
                    let first = ordinal * self.index.granularity as u64;
                    let end = (first + self.index.granularity as u64).min(self.parts[part].marks);
                    return self.exact_cursor(part, first..end, filter_columns, memory);
                };
                (part, scores)
            }
            TextTask::Exact { part, granules } => {
                return self.exact_cursor(part, granules, filter_columns, memory);
            }
        };
        let held = score_reservation(&scores, memory)?;
        if filter_columns.is_empty() && self.indexes.is_empty() {
            return Ok(Box::new(AnnCandidates::Addresses {
                candidates: scores.into_iter(),
                part,
                _held: held,
            }));
        }
        let selected = RoaringTreemap::from_iter(scores.iter().map(|(row, _)| *row));
        let rows = AddressedCursor::new(
            self,
            vec![(part, PartSelection::Rows(selected))],
            filter_columns.to_vec(),
            true,
            None,
            memory,
            scores.len(),
        )?;
        Ok(Box::new(AnnCandidates::Materialized {
            scores: scores.into_iter().collect(),
            rows,
            _held: held,
        }))
    }

    fn materialize(
        &self,
        addresses: &[VectorAddress],
        columns: &[usize],
        memory: &MemoryTracker,
    ) -> Result<Box<dyn VectorMaterialization + '_>> {
        self.snapshot.fetch(addresses, columns, memory)
    }

    fn rows_after_filter(&self, rows: u64) {
        if let Some(m) = &self.metrics {
            m.add_search_after_filter(rows);
        }
        if let Some(observer) = &self.observer {
            observer.ann_rows_after_filter(&self.schema.shape.def.name, rows);
        }
    }

    fn row_locator(&self, address: VectorAddress) -> Option<RowLocator> {
        self.snapshot_part_indices
            .get(address.part)
            .map(|&part_idx| RowLocator::new(part_idx, address.row))
    }

    fn materialization_granules(&self, addresses: &[VectorAddress]) -> u64 {
        let granules: BTreeSet<_> = addresses
            .iter()
            .filter_map(|address| {
                self.parts
                    .get(address.part)
                    .map(|part| (address.part, part.layout().granule(address.row)))
            })
            .collect();
        granules.len() as u64
    }
}
