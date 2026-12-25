/*! Immutable data skipping index files. Each granule group has one checksummed block and
 * one fixed-width mark. The ordinal in the payload verifies that a mark names its own block. */

use std::sync::{Arc, OnceLock};

use coordinator_blocks::{Method, read_block, write_block};

use coordinator_catalog::{SkippingIndex, SkippingIndexKind, TableDef};
use coordinator_files::{FileStore, StoreFile};
use coordinator_storage::{SkipCompilerSlot, SkipPredicate, SkipProgram};
use coordinator_types::{Error, Result, Value};

use super::meta::IndexMeta;
use super::reader::PartReader;
use crate::skip_index::{BlockBuilder, may_match};
use crate::text_index::{LoadedTextIndex, TextBuilder};
use crate::vector_index::{LoadedVectorIndex, VectorBuilder};

const MARK_BYTES: u64 = 16;

/** Expressions compiled once for a table schema and shared by foreground and background writes. */
#[derive(Default)]
pub(crate) struct Programs(OnceLock<Result<Arc<Vec<SkipProgram>>>>);

impl Programs {
    pub fn get(&self, files: &dyn FileStore, table: &TableDef) -> Result<Arc<Vec<SkipProgram>>> {
        self.0
            .get_or_init(|| {
                if table.skipping_indexes().is_empty() {
                    Ok(Arc::new(Vec::new()))
                } else {
                    files
                        .caches()
                        .get::<SkipCompilerSlot>()
                        .compile(table)
                        .map(Arc::new)
                }
            })
            .clone()
    }
}

/** The files are keyed by a catalog generation, which survives column renames. */
pub(crate) fn file_names(id: u128) -> (String, String) {
    (
        format!("skip_{id:032x}.idx"),
        format!("skip_{id:032x}.marks"),
    )
}

/** A streaming writer retaining one unfinished block for this expression. */
pub(crate) struct IndexWriter {
    pub program: SkipProgram,
    builder: Option<BlockBuilder>,
    vector: Option<VectorBuilder>,
    text: Option<TextBuilder>,
    data: Box<dyn StoreFile>,
    marks: Box<dyn StoreFile>,
    meta: IndexMeta,
    granules: usize,
}

impl IndexWriter {
    pub fn create(files: &dyn FileStore, dir: &str, program: SkipProgram) -> Result<Self> {
        let id = program.index.id;
        let (data, marks) = file_names(id);
        let vector = match program.index.kind {
            SkippingIndexKind::VectorSimilarity(def) => {
                Some(VectorBuilder::new(def, &program.index.data_type)?)
            }
            _ => None,
        };
        let text = match program.index.kind {
            SkippingIndexKind::FullText(def) => {
                Some(TextBuilder::new(def, &program.index.data_type)?)
            }
            _ => None,
        };
        Ok(Self {
            data: files.create(&format!("{dir}/{data}"))?,
            marks: files.create(&format!("{dir}/{marks}"))?,
            meta: IndexMeta {
                id,
                bytes: 0,
                raw_bytes: 0,
                marks_bytes: 0,
                invalid: Vec::new(),
                projection_rows: 0,
                projection_input_rows: 0,
                separated_granules: 0,
                projection_version: 0,
                default_revision: None,
            },
            program,
            builder: None,
            vector,
            text,
            granules: 0,
        })
    }

    /** A summary computed with schema-supplied values is valid only for that definition. */
    pub fn uses_defaults(&mut self, revision: u128) {
        self.meta.default_revision = Some(revision);
    }

    /** Observe one logical row at its physical part row address. */
    pub fn push(&mut self, row: &[Value], physical_row: u64) -> Result<()> {
        let value = self.program.expression.eval(row)?;
        if let SkippingIndexKind::VectorSimilarity(def) = self.program.index.kind {
            if self.vector.is_none() {
                self.vector = Some(VectorBuilder::new(def, &self.program.index.data_type)?);
            }
            return self
                .vector
                .as_mut()
                .expect("initialized vector builder")
                .push(physical_row, &value);
        }
        if let SkippingIndexKind::FullText(def) = self.program.index.kind {
            if self.text.is_none() {
                self.text = Some(TextBuilder::new(def, &self.program.index.data_type)?);
            }
            return self
                .text
                .as_mut()
                .expect("initialized full-text builder")
                .push(physical_row, &value);
        }
        let def = &self.program.index;
        if self.builder.is_none() {
            self.builder = Some(BlockBuilder::new(&def.kind, &def.data_type)?);
        }
        self.builder
            .as_mut()
            .expect("initialized block")
            .push(&value)
    }

    /** Finish a physical table granule, including one containing only deleted rows. */
    pub fn end_granule(&mut self) -> Result<()> {
        self.granules += 1;
        if self.granules == self.program.index.granularity {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if self.granules == 0 {
            return Ok(());
        }
        let ordinal = self.meta.marks_bytes / MARK_BYTES;
        let mut payload = ordinal.to_le_bytes().to_vec();
        let method = if let SkippingIndexKind::VectorSimilarity(def) = self.program.index.kind {
            let vector = match self.vector.take() {
                Some(vector) => vector,
                None => VectorBuilder::new(def, &self.program.index.data_type)?,
            };
            payload.extend(vector.finish()?);
            Method::None
        } else if let SkippingIndexKind::FullText(def) = self.program.index.kind {
            let text = match self.text.take() {
                Some(text) => text,
                None => TextBuilder::new(def, &self.program.index.data_type)?,
            };
            payload.extend(text.finish()?);
            Method::None
        } else {
            let def = &self.program.index;
            let builder = match self.builder.take() {
                Some(builder) => builder,
                None => BlockBuilder::new(&def.kind, &def.data_type)?,
            };
            payload.extend(builder.finish()?);
            Method::Lz4
        };
        let mut encoded = Vec::new();
        write_block(method, &payload, &mut encoded)?;
        let mut mark = [0u8; MARK_BYTES as usize];
        mark[..8].copy_from_slice(&self.meta.bytes.to_le_bytes());
        mark[8..].copy_from_slice(&(encoded.len() as u64).to_le_bytes());
        self.data.write_all_at(&encoded, self.meta.bytes)?;
        self.marks.write_all_at(&mark, self.meta.marks_bytes)?;
        self.meta.bytes += encoded.len() as u64;
        self.meta.raw_bytes += payload.len() as u64;
        self.meta.marks_bytes += MARK_BYTES;
        self.granules = 0;
        Ok(())
    }

    /** Recompute a just-written index when column expiration replaced an entire input by its default.
     * Only dependencies that still have physical values are read, one granule at a time. */
    pub(crate) fn rebuild_after_expiration(
        self,
        reader: &PartReader<'_>,
        stored: &[usize],
        row: &mut [Value],
    ) -> Result<Self> {
        let (files, dir) = reader.location();
        let program = self.program.clone();
        drop(self);
        let mut writer = Self::create(files, dir, program)?;
        let mut inputs = Vec::new();
        for &position in writer.program.expression.reads() {
            let physical = stored
                .iter()
                .position(|&p| p == position)
                .ok_or_else(|| Error::internal("missing index dependency"))?;
            let column = &reader.meta().columns[physical];
            if column.expired {
                row[position] = column.ty.default_value();
            } else {
                inputs.push((position, reader.column(physical)?, Vec::new()));
            }
        }
        for granule in 0..reader.meta().granules {
            let first = reader.meta().layout().first(granule);
            for (_, column, values) in &mut inputs {
                values.clear();
                column.read_granule(granule, values)?;
            }
            for at in 0..reader.granule_rows(granule) {
                for (position, _, values) in &mut inputs {
                    row[*position] = std::mem::replace(&mut values[at], Value::Null);
                }
                writer.push(row, first + at as u64)?;
            }
            writer.end_granule()?;
        }
        Ok(writer)
    }

    pub fn finish(mut self) -> Result<(IndexMeta, [Box<dyn StoreFile>; 2])> {
        self.flush()?;
        Ok((self.meta, [self.data, self.marks]))
    }
}

/** Share unchanged files with a new part version. Invalid blocks remain local to its metadata. */
pub(crate) fn link(
    files: &dyn FileStore,
    from: &str,
    to: &str,
    indexes: &[IndexMeta],
) -> Result<()> {
    for index in indexes {
        let (data, marks) = file_names(index.id);
        for file in [data, marks] {
            files.hard_link(&format!("{from}/{file}"), &format!("{to}/{file}"))?;
        }
    }
    Ok(())
}

/** Load one valid HNSW block, or `None` when its generation is absent or invalidated. */
pub(crate) fn load_vector(
    reader: &PartReader<'_>,
    def: &SkippingIndex,
    ordinal: u64,
    revision: u128,
) -> Result<Option<Arc<LoadedVectorIndex>>> {
    let SkippingIndexKind::VectorSimilarity(_) = def.kind else {
        return Err(Error::internal("load_vector requires a vector index"));
    };
    let Some(meta) =
        reader.meta().indexes.iter().find(|index| {
            index.id == def.id && index.default_revision.is_none_or(|r| r == revision)
        })
    else {
        return Ok(None);
    };
    if meta.invalid.binary_search(&ordinal).is_ok() || reader.is_index_block_invalid(def, ordinal) {
        return Ok(None);
    }
    let loaded = if let Some((cache, key)) = reader.cache_entry() {
        cache.vector_with_metrics(key, def.id, ordinal, reader.metrics(), || {
            load_vector_file(reader, def, ordinal)
        })
    } else {
        load_vector_file(reader, def, ordinal).map(Arc::new)
    };
    match loaded {
        Ok(index) => Ok(Some(index)),
        Err(error)
            if matches!(
                error.error_code(),
                coordinator_types::ErrorCode::FormatError
                    | coordinator_types::ErrorCode::ChecksumDoesntMatch
                    | coordinator_types::ErrorCode::CannotDecompress
            ) =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

fn load_vector_file(
    reader: &PartReader<'_>,
    def: &SkippingIndex,
    ordinal: u64,
) -> Result<LoadedVectorIndex> {
    let SkippingIndexKind::VectorSimilarity(vector) = def.kind else {
        return Err(Error::internal("load_vector requires a vector index"));
    };
    let decoded = load_file(reader, def, ordinal)?;
    LoadedVectorIndex::load(vector, &def.data_type, &decoded)
}

/** Load one valid full-text block, or `None` when its generation is absent or invalidated. */
pub(crate) fn load_text(
    reader: &PartReader<'_>,
    def: &SkippingIndex,
    ordinal: u64,
    revision: u128,
) -> Result<Option<Arc<LoadedTextIndex>>> {
    let SkippingIndexKind::FullText(text) = def.kind else {
        return Err(Error::internal("load_text requires a full-text index"));
    };
    let Some(meta) =
        reader.meta().indexes.iter().find(|index| {
            index.id == def.id && index.default_revision.is_none_or(|r| r == revision)
        })
    else {
        return Ok(None);
    };
    if meta.invalid.binary_search(&ordinal).is_ok() || reader.is_index_block_invalid(def, ordinal) {
        return Ok(None);
    }
    let loaded = if let Some((cache, key)) = reader.cache_entry() {
        cache.text_with_metrics(key, def.id, ordinal, reader.metrics(), || {
            load_file(reader, def, ordinal)
                .and_then(|decoded| LoadedTextIndex::load(text, &decoded))
        })
    } else {
        load_file(reader, def, ordinal)
            .and_then(|decoded| LoadedTextIndex::load(text, &decoded))
            .map(Arc::new)
    };
    match loaded {
        Ok(index) => Ok(Some(index)),
        Err(error)
            if matches!(
                error.error_code(),
                coordinator_types::ErrorCode::FormatError
                    | coordinator_types::ErrorCode::ChecksumDoesntMatch
                    | coordinator_types::ErrorCode::CannotDecompress
            ) =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

/** Read and authenticate one index payload after removing its block ordinal. */
fn load_file(reader: &PartReader<'_>, def: &SkippingIndex, ordinal: u64) -> Result<Vec<u8>> {
    let Some(meta) = reader
        .meta()
        .indexes
        .iter()
        .find(|index| index.id == def.id)
    else {
        return Err(Error::format("index metadata disappeared"));
    };
    let (files, dir) = reader.location();
    let (data_name, mark_name) = file_names(def.id);
    let data = files.open(&format!("{dir}/{data_name}"))?;
    let marks = files.open(&format!("{dir}/{mark_name}"))?;
    let data_len = data.len()?;
    if ordinal
        .checked_mul(MARK_BYTES)
        .is_none_or(|end| end >= meta.marks_bytes)
    {
        return Err(Error::format("index block ordinal is outside its marks"));
    }
    let mut mark = [0u8; MARK_BYTES as usize];
    marks.read_exact_at(&mut mark, ordinal * MARK_BYTES)?;
    let offset = u64::from_le_bytes(mark[..8].try_into().expect("mark offset"));
    let len = u64::from_le_bytes(mark[8..].try_into().expect("mark length"));
    if offset
        .checked_add(len)
        .is_none_or(|end| end > meta.bytes || end > data_len)
    {
        return Err(Error::format("index mark outside payload"));
    }
    let mut encoded =
        vec![0; usize::try_from(len).map_err(|_| Error::format("index block is too large"))?];
    data.read_exact_at(&mut encoded, offset)?;
    let mut decoded = Vec::new();
    if read_block(&encoded, &mut decoded)? != encoded.len()
        || decoded.get(..8) != Some(&ordinal.to_le_bytes())
    {
        return Err(Error::format("index mark names the wrong block"));
    }
    if let Some(m) = reader.metrics() {
        m.add_bytes_compressed(encoded.len() as u64);
        m.add_bytes_uncompressed(decoded.len() as u64);
    }
    Ok(decoded[8..].to_vec())
}

/** Filter ascending granule numbers in place, reading each candidate block at most once. */
pub(crate) fn prune(
    reader: &PartReader<'_>,
    def: &SkippingIndex,
    predicate: &SkipPredicate,
    revision: u128,
    selected: &mut Vec<u64>,
) -> Result<bool> {
    visit_index(
        reader,
        def,
        revision,
        selected,
        |bytes| may_match(&def.kind, &def.data_type, bytes, predicate),
        |_, matched| matched.is_none_or(|matched| *matched),
    )
}

/**
 * Compute part-wide `(min, max)` from a single-column `MinMax` skipping index when the part
 * has at most `max_blocks` index blocks and none are invalidated.
 *
 * # Returns
 *
 * `Ok(Some((min, max, blocks_read)))` when all blocks were valid and at least one non-NULL
 * value existed; `Ok(None)` when unavailable, invalidated, or exceeding `max_blocks`.
 */
pub(crate) fn minmax_bounds(
    reader: &PartReader<'_>,
    def: &SkippingIndex,
    revision: u128,
    max_blocks: usize,
) -> Result<Option<(Value, Value, usize)>> {
    if def.kind != SkippingIndexKind::MinMax
        || matches!(def.data_type.base(), coordinator_types::DataType::Tuple(_))
    {
        return Ok(None);
    }
    let Some(meta) =
        reader.meta().indexes.iter().find(|index| {
            index.id == def.id && index.default_revision.is_none_or(|r| r == revision)
        })
    else {
        return Ok(None);
    };
    if !meta.invalid.is_empty() {
        return Ok(None);
    }
    let step = (def.granularity as u64).max(1);
    let blocks = reader.meta().granules.div_ceil(step) as usize;
    if blocks == 0 || blocks > max_blocks {
        return Ok(None);
    }
    let mut best: Option<(Value, Value)> = None;
    for ordinal in 0..blocks as u64 {
        if reader.is_index_block_invalid(def, ordinal) {
            return Ok(None);
        }
        let decoded = load_file(reader, def, ordinal)?;
        if let Some((lo, hi)) = crate::skip_index::decode_minmax_bounds(&def.data_type, &decoded)? {
            best = Some(match best {
                None => (lo, hi),
                Some((cur_lo, cur_hi)) => {
                    let next_lo =
                        if crate::key::compare_key_values(&def.data_type, &lo, &cur_lo).is_lt() {
                            lo
                        } else {
                            cur_lo
                        };
                    let next_hi =
                        if crate::key::compare_key_values(&def.data_type, &hi, &cur_hi).is_gt() {
                            hi
                        } else {
                            cur_hi
                        };
                    (next_lo, next_hi)
                }
            });
        }
    }
    Ok(best.map(|(lo, hi)| (lo, hi, blocks)))
}

/** Read each checksummed index slot once and share its classification across its granules. */
fn visit_index<T>(
    reader: &PartReader<'_>,
    def: &SkippingIndex,
    revision: u128,
    selected: &mut Vec<u64>,
    mut classify: impl FnMut(&[u8]) -> Result<T>,
    mut keep: impl FnMut(u64, Option<&mut T>) -> bool,
) -> Result<bool> {
    let Some(meta) =
        reader.meta().indexes.iter().find(|index| {
            index.id == def.id && index.default_revision.is_none_or(|r| r == revision)
        })
    else {
        return Ok(false);
    };
    let Some(&last) = selected.last() else {
        return Ok(false);
    };
    let step = (def.granularity as u64).max(1);
    if !meta.invalid.is_empty()
        && selected
            .iter()
            .all(|&g| meta.invalid.binary_search(&(g / step)).is_ok())
    {
        return Ok(false);
    }
    let (files, dir) = reader.location();
    let (data_name, mark_name) = file_names(def.id);
    let data = files.open(&format!("{dir}/{data_name}"))?;
    let marks = files.open(&format!("{dir}/{mark_name}"))?;
    let data_len = data.len()?;
    let count = reader.meta().granules.div_ceil(step);
    if count.checked_mul(MARK_BYTES) != Some(meta.marks_bytes) {
        return Err(Error::format("invalid data skipping index mark count"));
    }
    let mut write = 0;
    let mut mark_window = Vec::new();
    let mut window_start = u64::MAX;
    let mut encoded = Vec::new();
    let mut data_start = 0u64;
    let mut decoded = Vec::new();
    let mut previous = None;
    let mut summary = None;
    for read in 0..selected.len() {
        let granule = selected[read];
        let block = granule / step;
        if previous != Some(block) {
            previous = Some(block);
            summary = if meta.invalid.binary_search(&block).is_ok()
                || reader.is_index_block_invalid(def, block)
            {
                None
            } else {
                if window_start == u64::MAX
                    || block - window_start >= (mark_window.len() as u64 / MARK_BYTES)
                {
                    window_start = block;
                    mark_window.resize(
                        (((last / step) + 1 - block).min(1024) * MARK_BYTES) as usize,
                        0,
                    );
                    marks.read_exact_at(&mut mark_window, block * MARK_BYTES)?;
                }
                let at = ((block - window_start) * MARK_BYTES) as usize;
                let offset =
                    u64::from_le_bytes(mark_window[at..at + 8].try_into().expect("mark offset"));
                let len = u64::from_le_bytes(
                    mark_window[at + 8..at + 16]
                        .try_into()
                        .expect("mark length"),
                );
                let bound = meta.bytes.min(data_len);
                if offset.checked_add(len).is_none_or(|end| end > bound) {
                    return Err(Error::format("data skipping index mark outside payload"));
                }
                let end = offset + len;
                if offset < data_start || end > data_start + encoded.len() as u64 {
                    // Amortize adjacent small reads. A sparse selection fetches just its own block.
                    let next = selected[read..].partition_point(|&g| g / step == block);
                    let adjacent = selected
                        .get(read + next)
                        .is_some_and(|&g| g / step == block + 1);
                    let ahead = if adjacent {
                        (64 << 10).min(bound - offset)
                    } else {
                        0
                    };
                    encoded.resize(
                        usize::try_from(len.max(ahead)).map_err(|_| {
                            Error::format("data skipping index block exceeds address space")
                        })?,
                        0,
                    );
                    data.read_exact_at(&mut encoded, offset)?;
                    data_start = offset;
                }
                let raw = &encoded[(offset - data_start) as usize..(end - data_start) as usize];
                decoded.clear();
                if read_block(raw, &mut decoded)? != raw.len()
                    || decoded.get(..8) != Some(&block.to_le_bytes())
                {
                    return Err(Error::format(
                        "data skipping index mark names the wrong block",
                    ));
                }
                if let Some(m) = reader.metrics() {
                    m.add_bytes_compressed(raw.len() as u64);
                    m.add_bytes_uncompressed(decoded.len() as u64);
                }
                Some(classify(&decoded[8..])?)
            };
        }
        if keep(granule, summary.as_mut()) {
            selected[write] = granule;
            write += 1;
        }
    }
    selected.truncate(write);
    Ok(true)
}

/** Move the most promising granule to the front of a physical scan. */
pub(crate) fn ranked_granules(
    reader: &PartReader<'_>,
    def: &SkippingIndex,
    revision: u128,
    range: std::ops::Range<u64>,
    desc: bool,
    held: &mut coordinator_memory::Reservation,
) -> Result<Option<Vec<(u64, Value)>>> {
    let count = range.end - range.start;
    // Keep index ordering memory bounded for exceptionally large parts.
    if count > 8192 || def.granularity != 1 {
        return Ok(None);
    }
    let Some(meta) = reader.meta().indexes.iter().find(|meta| meta.id == def.id) else {
        return Ok(None);
    };
    let bytes = count * (std::mem::size_of::<(u64, Value)>() + std::mem::size_of::<u64>()) as u64;
    if held.grow(bytes.saturating_add(meta.raw_bytes)).is_err() {
        return Ok(None);
    }
    let mut selected = range.collect::<Vec<_>>();
    let mut schedule = Vec::with_capacity(selected.len());
    let applied = visit_index(
        reader,
        def,
        revision,
        &mut selected,
        |bytes| crate::skip_index::rank_bound(&def.data_type, bytes, desc),
        |granule, bound| {
            if let Some(bound) = bound.and_then(Option::take) {
                schedule.push((granule, bound));
            }
            true
        },
    )?;
    if !applied || schedule.len() != selected.len() {
        return Ok(None);
    }
    if let Some((best, _)) = schedule
        .iter()
        .enumerate()
        .min_by(|(_, (_, a)), (_, (_, b))| {
            let cmp = crate::key::compare_key_values(&def.data_type, a, b);
            if desc { cmp.reverse() } else { cmp }
        })
    {
        schedule[..=best].rotate_right(1);
    }
    Ok(Some(schedule))
}
