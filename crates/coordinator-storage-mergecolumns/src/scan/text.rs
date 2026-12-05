/*! Full-text candidate tasks with loaded-block statistics and exact fallback reads. */

use super::*;
use crate::text_index::{CorpusStats, LoadedTextIndex, TextBuilder};
use coordinator_storage::OwnedTextScan;

#[derive(Debug, Clone)]
enum TextTask {
    Search { part: usize, ordinal: u64 },
    Exact { part: usize, granules: Range<u64> },
}

/** Independent inverted-index and exact-fallback tasks over one pinned snapshot. */
pub(crate) struct TextMorsels {
    snapshot: AddressSnapshot,
    read: Vec<usize>,
    index: coordinator_catalog::SkippingIndex,
    probe: OwnedTextScan,
    stats: CorpusStats,
    loaded: BTreeMap<(usize, u64), Arc<LoadedTextIndex>>,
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
        schema: Arc<ReadSchema>,
        observer: Option<Arc<dyn Observer>>,
        read: Vec<usize>,
        ranges: &[OwnedRange],
        indexes: &[IndexFilter],
        parts: &[Arc<PartEntry>],
        probe: OwnedTextScan,
        morsel_rows: u64,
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
        let parts: Vec<_> = parts
            .iter()
            .filter(|part| may_hold(&schema.shape.key, ranges, part))
            .cloned()
            .collect();
        let source = PartSource::new(&*files, table_id);
        let mut loaded = BTreeMap::new();
        let mut tasks = Vec::new();
        let mut terms = None;
        let mut stats = CorpusStats::default();
        for (part_index, part) in parts.iter().enumerate() {
            if part.deleted != 0 {
                let reader = source.open(part.name, &schema.shape.def, &schema.shape.key)?;
                let selected = primary_ranges(&schema.shape.key, ranges, &reader, part)?;
                let step = morsel_rows.max(1).div_ceil(part.granularity).max(1);
                for selected in selected {
                    let mut first = selected.start;
                    while first < selected.end {
                        let end = (first + step).min(selected.end);
                        tasks.push(TextTask::Exact {
                            part: part_index,
                            granules: first..end,
                        });
                        first = end;
                    }
                }
                continue;
            }
            for ordinal in 0..part.marks.div_ceil(index.granularity as u64) {
                let reader = source.open(part.name, &schema.shape.def, &schema.shape.key)?;
                let block = crate::part::skipping::load_text(
                    &reader,
                    &index,
                    ordinal,
                    schema.shape.def.storage.metadata_revision,
                )?;
                if let Some(block) = &block {
                    if terms.is_none() {
                        terms = Some(block.terms(&probe.query)?);
                    }
                    if let Some(terms) = &terms {
                        block.add_stats(terms, &mut stats);
                    }
                    loaded.insert((part_index, ordinal), Arc::clone(block));
                    tasks.push(TextTask::Search {
                        part: part_index,
                        ordinal,
                    });
                } else {
                    let granules = ordinal * index.granularity as u64
                        ..((ordinal + 1) * index.granularity as u64).min(part.marks);
                    tasks.push(TextTask::Exact {
                        part: part_index,
                        granules,
                    });
                }
            }
        }
        Ok(Some(Self {
            snapshot: AddressSnapshot {
                files,
                table_id,
                schema,
                observer,
                indexes: Arc::from(indexes),
                parts: Arc::new(parts),
            },
            read,
            index,
            probe,
            stats,
            loaded,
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
        let scores = index.search(&self.probe.query, &self.stats)?;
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
                if let Some(block) = self.loaded.get(&(part, ordinal)) {
                    let scores = block.search(&self.probe.query, &self.stats)?;
                    let layout = self.parts[part].layout();
                    let granules: BTreeSet<_> = scores
                        .iter()
                        .map(|&(row, _)| layout.granule(row))
                        .collect();
                    for granule in granules {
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
            source: PartSource::new(&*self.files, self.table_id),
            shared_files: None,
            probe_read_ahead: false,
            block_schema: table_block_schema(&self.schema),
            schema: Arc::clone(&self.schema),
            observer: self.observer.as_deref(),
            read: self.read.clone(),
            ranges: Vec::new(),
            indexes: Arc::clone(&self.indexes),
            prewhere: None,
            parts: segments.into_iter(),
            current: None,
            emitted_row: None,
            sorted: None,
        }))
    }
}

fn score_reservation(scores: &[(u64, f64)], memory: &MemoryTracker) -> Result<Reservation> {
    let mut held = Reservation::batched(memory);
    held.grow((scores.len() * size_of::<(u64, f64)>()) as u64)?;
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
                let Some(block) = self.loaded.get(&(part, ordinal)) else {
                    let first = ordinal * self.index.granularity as u64;
                    let end = (first + self.index.granularity as u64).min(self.parts[part].marks);
                    return self.exact_cursor(part, first..end, filter_columns, memory);
                };
                (part, block.search(&self.probe.query, &self.stats)?)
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
        if let Some(observer) = &self.observer {
            observer.ann_rows_after_filter(&self.schema.shape.def.name, rows);
        }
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
