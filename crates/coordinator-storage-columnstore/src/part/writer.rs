/*!
 * [`PartWriter`]: writes a part, one granule at a time, into a directory of its own.
 */

use std::sync::Arc;

use super::projection::{self, ProjectionWriter};
use super::skipping::IndexWriter;
use coordinator_blocks::{
    CompiledZstdDict, Method, NumericStream, encode_transforms, pack_numeric, train_zstd_dict,
    try_pack_rle, try_pack_strings, write_alp_block, write_bitpack_block, write_block,
    write_block_chain_with_dict, write_block_with_dict, write_block_with_level,
    write_chain_wrapper, write_rle_block, write_string_block_from_rowbinary,
};
use coordinator_catalog::TableDef;
use coordinator_columns::{ColumnBuffer, ColumnViewWithNulls};
use coordinator_fileformat::leb128::read_var_uint;
use coordinator_fileformat::value_codec::{fixed_size, write_value};
use coordinator_files::{FileStore, StoreFile};
use coordinator_storage::{SkipProgram, TtlProgram};
use coordinator_types::{DataType, Error, Result, Value};

use super::meta::{
    ColumnMeta, PartMeta, PartTtl, PrefixStats, PrimaryPage, STATS_HOT_KEYS, STATS_PREFIXES,
    STRING_MARK_ROWS, StreamMeta, StringMarks,
};
use super::{
    MARK_SIZE, MARKS_PER_BLOCK, META_FILE, Mark, PRIMARY_FILE, PartName, dict_file, marks_file,
    stream_file,
};
use crate::codec::{
    StreamCodecPlan, StructuralCodec, default_column_stream_plans, lifecycle_column_stream_plans,
    validate_and_resolve_column_codec,
};
use crate::key::Key;
use crate::parts::{PartEntry, unix_seconds};
use crate::settings::Settings;

/** Maximum uncompressed bytes buffered per `ZstdDict` stream before training its dictionary. */
const ZDICT_SAMPLE_BUDGET: usize = 2 * 1024 * 1024;
/** Minimum uncompressed bytes required to attempt ZSTD dictionary training. */
const ZDICT_MIN_BYTES: usize = 16 * 1024;
/** Minimum trained dictionary size target (4 KiB). */
const ZDICT_MIN_TARGET: usize = 4 * 1024;
/** Maximum trained dictionary size target (64 KiB). */
const ZDICT_MAX_TARGET: usize = 64 * 1024;

/** Minimum merged-part bytes that trigger explicit synchronization; zero disables it. */
pub(crate) const MIN_MERGE_BYTES_TO_SYNC: u64 = 0;

/** What a finished part holds, for the table's list of parts. */
#[derive(Debug, Clone, PartialEq)]
pub struct WrittenPart {
    /** Its rows. */
    pub rows: u64,
    key_stats: Arc<[PrefixStats]>,

    /** The total length of its files. */
    pub bytes: u64,
    /** Its granules. */
    pub marks: u64,
    /** Physical rows per full granule in this part. */
    pub granularity: u64,
    pub granule_ends: Option<Arc<[u64]>>,
    /** When it was written, in seconds since the Unix epoch. */
    pub modified: u64,
    /** The primary key of its first row; empty for a part of no rows. */
    pub min_key: Vec<Value>,
    /** The primary key of its last row; empty for a part of no rows. */
    pub max_key: Vec<Value>,
    /** Lifecycle ranges computed from the output rows. */
    pub ttl: PartTtl,
    /** Partition identity, display value, key tuple, and partition-column bounds. */
    pub partition: crate::partition::PartPartitionMeta,
}

impl WrittenPart {
    /** The part's entry in the table's list, under the name `name`. */
    pub fn entry(self, name: PartName) -> PartEntry {
        let WrittenPart {
            rows,
            key_stats,
            bytes,
            marks,
            granularity,
            granule_ends,
            modified,
            min_key,
            max_key,
            ttl,
            partition,
        } = self;
        PartEntry {
            name,
            rows,
            key_stats,
            bytes,
            marks,
            granularity,
            granule_ends,
            modified,
            deleted: 0,
            references: std::sync::Arc::new(crate::parts::PartReferences::default()),
            min_key,
            max_key,
            ttl,
            partition,
        }
    }
}

/**
 * A part whose files are all written, none of them durable yet. A statement makes it durable
 * ([`sync`](FinishedPart::sync)) when `sync_on_insert` says so. A background merge
 * does not request this synchronization.
 */
pub struct FinishedPart<'f> {
    /** What the part holds. */
    pub part: WrittenPart,
    files: &'f dyn FileStore,
    dir: String,
    /** The part's open files, but its `meta`. */
    open: Vec<Box<dyn StoreFile>>,
}

impl FinishedPart<'_> {
    /**
     * Make every file of the part and its directory durable.
     *
     * # Errors
     *
     * `IO_ERROR` when a file cannot be synced.
     */
    pub fn sync(&self) -> Result<()> {
        for file in &self.open {
            file.sync()?;
        }
        self.files
            .open(&format!("{}/{META_FILE}", self.dir))?
            .sync()?;
        self.files.sync_dir(&self.dir)
    }

    /**
     * Make a merged part durable when its size reaches [`MIN_MERGE_BYTES_TO_SYNC`].
     * Zero disables explicit merge synchronization.
     *
     * # Errors
     *
     * `IO_ERROR` when a file cannot be synced.
     */
    pub(crate) fn sync_merged(&self) -> Result<()> {
        match MIN_MERGE_BYTES_TO_SYNC {
            0 => Ok(()),
            threshold => {
                if self.part.bytes >= threshold {
                    self.sync()?;
                }
                Ok(())
            }
        }
    }
}

/** Explicit lifecycle state of per-stream ZSTD dictionary training. */
enum ZstdDictState {
    /** Stream does not use `Method::ZstdDict` (or fell back to plain `Method::Zstd`). */
    Inactive,
    /** Buffering initial raw blocks up to [`ZDICT_SAMPLE_BUDGET`] before training. */
    Buffering {
        blocks: Vec<Vec<u8>>,
        buffered_bytes: usize,
    },
    /** Trained dictionary persisted on disk; subsequent blocks encode with `Method::ZstdDict`. */
    Trained {
        dict: Arc<CompiledZstdDict>,
        dict_file: Box<dyn StoreFile>,
        dict_bytes: u64,
    },
}

/** A file written as a sequence of blocks, each appended at the end. */
struct BlockFile {
    /** The store path, for messages. */
    path: String,
    /** The sibling `.zdict` store path, created only if dictionary training succeeds. */
    dict_path: String,
    file: Box<dyn StoreFile>,
    /** The bytes written so far: where the next block goes. */
    written: u64,
    /** The bytes passed to the codec, before any compression. */
    uncompressed: u64,
    /** Scratch for one block. */
    block: Vec<u8>,
    /** Per-stream codec plan (auto-packing, explicit structural codec, transforms, outer). */
    plan: StreamCodecPlan,
    /** Streaming ZSTD dictionary state machine. */
    zstd_dict: ZstdDictState,
}

impl BlockFile {
    fn create(files: &dyn FileStore, path: String) -> Result<BlockFile> {
        Self::create_with_dict(
            files,
            path,
            String::new(),
            StreamCodecPlan::plain(Method::Lz4, 3),
        )
    }

    fn create_with_dict(
        files: &dyn FileStore,
        path: String,
        dict_path: String,
        plan: StreamCodecPlan,
    ) -> Result<BlockFile> {
        let file = files.create(&path)?;
        let zstd_dict = if plan.uses_zstd_dict() {
            ZstdDictState::Buffering {
                blocks: Vec::new(),
                buffered_bytes: 0,
            }
        } else {
            ZstdDictState::Inactive
        };
        Ok(BlockFile {
            path,
            dict_path,
            file,
            written: 0,
            uncompressed: 0,
            block: Vec::new(),
            plan,
            zstd_dict,
        })
    }

    fn set_plan(&mut self, plan: StreamCodecPlan) {
        self.zstd_dict = if plan.uses_zstd_dict() {
            ZstdDictState::Buffering {
                blocks: Vec::new(),
                buffered_bytes: 0,
            }
        } else {
            ZstdDictState::Inactive
        };
        self.plan = plan;
    }

    fn is_buffering_zdict(&self) -> bool {
        matches!(self.zstd_dict, ZstdDictState::Buffering { .. })
    }

    fn buffered_block_count(&self) -> usize {
        match &self.zstd_dict {
            ZstdDictState::Buffering { blocks, .. } => blocks.len(),
            _ => 0,
        }
    }

    fn zdict_budget_reached(&self) -> bool {
        matches!(
            self.zstd_dict,
            ZstdDictState::Buffering { buffered_bytes, .. } if buffered_bytes >= ZDICT_SAMPLE_BUDGET
        )
    }

    fn dict_bytes(&self) -> u64 {
        match &self.zstd_dict {
            ZstdDictState::Trained { dict_bytes, .. } => *dict_bytes,
            _ => 0,
        }
    }

    /** Append one block holding `data` using an explicit plain method/level (for marks/primary). */
    fn append(&mut self, method: Method, level: i32, data: &[u8]) -> Result<()> {
        let effective = if method == Method::ZstdDict {
            Method::Zstd
        } else {
            method
        };
        self.block.clear();
        write_block_with_level(effective, level, data, &mut self.block)?;
        self.file
            .write_all_at(&self.block, self.written)
            .map_err(|e| e.with_context(format_args!("part file {}", self.path)))?;
        self.written += self.block.len() as u64;
        self.uncompressed += data.len() as u64;
        Ok(())
    }

    /** Encode `data` according to `plan` and optional compiled ZSTD dictionary into `out`. */
    fn encode_with_plan(
        plan: &StreamCodecPlan,
        outer_override: Option<Method>,
        dict: Option<&CompiledZstdDict>,
        data: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<()> {
        out.clear();
        let outer = outer_override.unwrap_or(plan.outer);
        let effective_outer = if outer == Method::ZstdDict && dict.is_none() {
            Method::Zstd
        } else {
            outer
        };
        match plan.structural {
            StructuralCodec::None => {
                if plan.transforms.is_empty() {
                    write_block_with_dict(effective_outer, plan.level, dict, data, out)?;
                    if let Some(stream) = plan.auto_numeric {
                        if effective_outer == Method::Lz4 {
                            pack_numeric(stream, data, out);
                        } else if stream == NumericStream::NullMap
                            && effective_outer != Method::None
                        {
                            let _ = try_pack_rle(1, data, out);
                        }
                    } else if plan.auto_string && effective_outer == Method::Lz4 {
                        let _ = try_pack_strings(data, out);
                    }
                } else {
                    write_block_chain_with_dict(
                        &plan.transforms,
                        effective_outer,
                        plan.level,
                        dict,
                        data,
                        out,
                    )?;
                }
            }
            StructuralCodec::StringPacked(mode) => {
                write_string_block_from_rowbinary(
                    data,
                    mode,
                    effective_outer,
                    plan.level,
                    dict,
                    out,
                )?;
            }
            StructuralCodec::Rle { elem_width } => {
                if plan.transforms.is_empty() {
                    write_rle_block(elem_width, effective_outer, plan.level, dict, data, out)?;
                } else {
                    let transformed = encode_transforms(&plan.transforms, data)?;
                    let mut inner = Vec::new();
                    write_rle_block(
                        elem_width,
                        effective_outer,
                        plan.level,
                        dict,
                        &transformed,
                        &mut inner,
                    )?;
                    write_chain_wrapper(&plan.transforms, data.len(), &inner, out)?;
                }
            }
            StructuralCodec::BitPacked {
                elem_width,
                signed,
                mode,
            } => {
                write_bitpack_block(
                    elem_width,
                    signed,
                    mode,
                    effective_outer,
                    plan.level,
                    dict,
                    data,
                    out,
                )?;
            }
            StructuralCodec::Alp { elem_width } => {
                write_alp_block(elem_width, effective_outer, plan.level, dict, data, out)?;
            }
        }
        Ok(())
    }

    /** Append one data block using the stream's configured plan, buffering if training a dict. */
    fn append_planned(&mut self, data: &[u8]) -> Result<()> {
        if let ZstdDictState::Buffering {
            blocks,
            buffered_bytes,
        } = &mut self.zstd_dict
        {
            blocks.push(data.to_vec());
            *buffered_bytes += data.len();
            return Ok(());
        }
        let dict = match &self.zstd_dict {
            ZstdDictState::Trained { dict, .. } => Some(dict.as_ref()),
            _ => None,
        };
        Self::encode_with_plan(&self.plan, None, dict, data, &mut self.block)?;
        self.file
            .write_all_at(&self.block, self.written)
            .map_err(|e| e.with_context(format_args!("part file {}", self.path)))?;
        self.written += self.block.len() as u64;
        self.uncompressed += data.len() as u64;
        Ok(())
    }

    /**
     * Train (or reject) the ZSTD dictionary from buffered blocks, persist `<stem>.zdict` if
     * beneficial, write all buffered blocks, and return each block's starting file offset.
     */
    fn finalize_zstd_dict(&mut self, files: &dyn FileStore, at_finish: bool) -> Result<Vec<u64>> {
        let ZstdDictState::Buffering {
            blocks,
            buffered_bytes,
        } = std::mem::replace(&mut self.zstd_dict, ZstdDictState::Inactive)
        else {
            return Ok(Vec::new());
        };
        if blocks.is_empty() {
            self.plan.outer = Method::Zstd;
            return Ok(Vec::new());
        }

        let mut trained: Option<(CompiledZstdDict, Vec<u8>, Vec<Vec<u8>>)> = None;
        if buffered_bytes >= ZDICT_MIN_BYTES && !self.dict_path.is_empty() {
            let chunk_size = (buffered_bytes / 64).clamp(256, 8192);
            let mut samples: Vec<&[u8]> = Vec::new();
            'collect: for blk in &blocks {
                for slice in blk.chunks(chunk_size) {
                    if !slice.is_empty() {
                        samples.push(slice);
                        if samples.len() >= 256 {
                            break 'collect;
                        }
                    }
                }
            }
            let target_dict = (buffered_bytes / 16).clamp(ZDICT_MIN_TARGET, ZDICT_MAX_TARGET);
            if let Ok(raw_dict) = train_zstd_dict(&samples, target_dict)
                && let Ok(compiled) = CompiledZstdDict::new(&raw_dict, self.plan.level)
            {
                let mut dict_block = Vec::new();
                write_block(Method::Zstd, &raw_dict, &mut dict_block)?;

                let mut dict_encoded = Vec::with_capacity(blocks.len());
                let mut dict_total = 0usize;
                let mut plain_total = 0usize;
                let mut scratch = Vec::new();
                let mut encode_ok = true;
                for blk in &blocks {
                    let mut encoded = Vec::new();
                    if Self::encode_with_plan(
                        &self.plan,
                        Some(Method::ZstdDict),
                        Some(&compiled),
                        blk,
                        &mut encoded,
                    )
                    .is_err()
                    {
                        encode_ok = false;
                        break;
                    }
                    dict_total += encoded.len();
                    dict_encoded.push(encoded);

                    if Self::encode_with_plan(
                        &self.plan,
                        Some(Method::Zstd),
                        None,
                        blk,
                        &mut scratch,
                    )
                    .is_err()
                    {
                        encode_ok = false;
                        break;
                    }
                    plain_total += scratch.len();
                }

                let beneficial = if at_finish {
                    dict_block.len().saturating_add(dict_total) < plain_total
                } else {
                    dict_total < plain_total
                };
                if encode_ok && beneficial {
                    trained = Some((compiled, dict_block, dict_encoded));
                }
            }
        }

        let mut offsets = Vec::with_capacity(blocks.len());
        if let Some((compiled, dict_block, dict_encoded)) = trained {
            let dict_file = files.create(&self.dict_path)?;
            dict_file
                .write_all_at(&dict_block, 0)
                .map_err(|e| e.with_context(format_args!("part file {}", self.dict_path)))?;
            let dict_bytes = dict_block.len() as u64;
            self.zstd_dict = ZstdDictState::Trained {
                dict: Arc::new(compiled),
                dict_file,
                dict_bytes,
            };
            for (raw, encoded) in blocks.iter().zip(dict_encoded) {
                offsets.push(self.written);
                self.file
                    .write_all_at(&encoded, self.written)
                    .map_err(|e| e.with_context(format_args!("part file {}", self.path)))?;
                self.written += encoded.len() as u64;
                self.uncompressed += raw.len() as u64;
            }
        } else {
            self.plan.outer = Method::Zstd;
            for raw in &blocks {
                offsets.push(self.written);
                Self::encode_with_plan(&self.plan, Some(Method::Zstd), None, raw, &mut self.block)?;
                self.file
                    .write_all_at(&self.block, self.written)
                    .map_err(|e| e.with_context(format_args!("part file {}", self.path)))?;
                self.written += self.block.len() as u64;
                self.uncompressed += raw.len() as u64;
            }
        }
        Ok(offsets)
    }

    /** Extract the open stream handle and optional `.zdict` handle for final fsyncing. */
    fn into_open_files(self) -> (Box<dyn StoreFile>, Option<Box<dyn StoreFile>>) {
        let dict_handle = match self.zstd_dict {
            ZstdDictState::Trained { dict_file, .. } => Some(dict_file),
            _ => None,
        };
        (self.file, dict_handle)
    }
}

/** Deferred mark entry recorded while any stream of a column is buffering for ZSTD dict training. */
enum PendingMark {
    Direct(Mark),
    Buffered { block_index: usize, offset: u64 },
}

struct ColumnWriter {
    name: String,
    ty: DataType,
    /** The stream paths, in `coordinator_columns::streams` order. */
    paths: Vec<String>,
    /** The stream files, in the same order. */
    files: Vec<BlockFile>,
    /** Bytes of each stream not yet in a block: the open block. */
    open: Vec<Vec<u8>>,
    /** The marks file. */
    marks: BlockFile,
    /** The marks of the granules not yet in a block of the marks file. */
    pending_marks: Vec<u8>,
    /** Granule marks deferred until ZSTD dictionary training flushes buffered blocks. */
    deferred_marks: Vec<Vec<PendingMark>>,
    string_marks: Vec<StringMarks>,
    bounds: Option<[u64; 2]>,
    bound_rows: [u64; 2],
    string_cycle: Vec<Vec<u8>>,
}

impl ColumnWriter {
    fn has_buffering_zdict(&self) -> bool {
        self.files.iter().any(BlockFile::is_buffering_zdict)
    }

    fn flush_zstd_dicts(&mut self, files: &dyn FileStore, at_finish: bool) -> Result<()> {
        // Flush any open bytes of buffering streams first so every Buffered mark resolves
        // to an actual block index inside `blocks`.
        for (open, file) in self.open.iter_mut().zip(&mut self.files) {
            if file.is_buffering_zdict() && !open.is_empty() {
                file.append_planned(open)?;
                open.clear();
            }
        }
        let mut block_offsets: Vec<Vec<u64>> = Vec::with_capacity(self.files.len());
        for file in &mut self.files {
            if file.is_buffering_zdict() {
                block_offsets.push(file.finalize_zstd_dict(files, at_finish)?);
            } else {
                block_offsets.push(Vec::new());
            }
        }
        let deferred = std::mem::take(&mut self.deferred_marks);
        let mark_page_bytes = MARKS_PER_BLOCK as usize * MARK_SIZE * self.files.len();
        for granule_marks in deferred {
            for (stream_idx, pm) in granule_marks.into_iter().enumerate() {
                let mark = match pm {
                    PendingMark::Direct(m) => m,
                    PendingMark::Buffered {
                        block_index,
                        offset,
                    } => {
                        let block = block_offsets[stream_idx]
                            .get(block_index)
                            .copied()
                            .unwrap_or(self.files[stream_idx].written);
                        Mark { block, offset }
                    }
                };
                self.pending_marks
                    .extend_from_slice(&mark.block.to_le_bytes());
                self.pending_marks
                    .extend_from_slice(&mark.offset.to_le_bytes());
            }
            if self.pending_marks.len() == mark_page_bytes {
                self.marks.append(Method::None, 0, &self.pending_marks)?;
                self.pending_marks.clear();
            }
        }
        Ok(())
    }
}

/** What finished columns hold. */
pub struct WrittenColumns {
    /** Each column's record, in the order they were asked for. */
    pub metas: Vec<ColumnMeta>,
    /** The total length of their files. */
    pub bytes: u64,
    /** Their open files. */
    pub open: Vec<Box<dyn StoreFile>>,
}

/**
 * Writes columns into a directory, granule by granule. Each stream goes into compressed blocks
 * the way `ColumnStore` writer cuts them: a granule starts a new block once the open
 * one holds `min_compression_block_size` bytes, and a block is cut at `max_compression_block_size`
 * bytes, inside a granule if need be. Before each granule it records, per stream, the
 * [`Mark`](super::Mark) where the granule starts. A mutation that changes a few columns of a part
 * writes those with it alone; [`PartWriter`] writes a whole part with it.
 *
 * # Examples
 *
 * ```ignore
 * let mut writer = ColumnsWriter::create(files, "store/000/00000000-0000-0000-0000-000000000007/tmp_mutate_all_1_1_0_2", &[("b".to_string(), DataType::String)], &settings)?;
 * writer.write_granule(&[values], &[0, 1])?;
 * let written = writer.finish()?;
 * assert_eq!(written.metas[0].name, "b");
 * ```
 */
pub struct ColumnsWriter<'f> {
    files: &'f dyn FileStore,
    min_compress: usize,
    max_compress: usize,
    columns: Vec<ColumnWriter>,
    granules: u64,
    rows: u64,
    sparse_strings: bool,
}

impl<'f> ColumnsWriter<'f> {
    /**
     * Create the files of `columns`, each a name and a type, in the existing directory `dir`.
     *
     * # Errors
     *
     * `IO_ERROR` when a file cannot be created.
     */
    pub fn create(
        files: &'f dyn FileStore,
        dir: &str,
        columns: &[(String, DataType)],
        settings: &Settings,
    ) -> Result<ColumnsWriter<'f>> {
        let mut writers = Vec::with_capacity(columns.len());
        for (name, ty) in columns {
            let paths = coordinator_columns::streams(ty);
            let plans = default_column_stream_plans(ty);
            debug_assert_eq!(paths.len(), plans.len());
            let files_of = paths
                .iter()
                .zip(plans)
                .map(|(p, plan)| {
                    BlockFile::create_with_dict(
                        files,
                        format!("{dir}/{}", stream_file(name, p)),
                        format!("{dir}/{}", dict_file(name, p)),
                        plan,
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            writers.push(ColumnWriter {
                name: name.clone(),
                ty: ty.clone(),
                open: vec![Vec::new(); paths.len()],
                paths,
                files: files_of,
                marks: BlockFile::create(files, format!("{dir}/{}", marks_file(name)))?,
                pending_marks: Vec::new(),
                deferred_marks: Vec::new(),
                bounds: None,
                bound_rows: [0; 2],
                string_cycle: Vec::new(),
                string_marks: Vec::new(),
            });
        }
        Ok(ColumnsWriter {
            files,
            min_compress: settings.min_compression_block_size,
            max_compress: settings.max_compression_block_size,
            columns: writers,
            granules: 0,
            rows: 0,
            sparse_strings: settings.max_granule_bytes != 0,
        })
    }

    /** Select the lifecycle recompression codec for subsequently written blocks. */
    fn set_codec(&mut self, method: Method, level: i32) {
        for column in &mut self.columns {
            let plans = lifecycle_column_stream_plans(&column.ty, method, level);
            for (file, plan) in column.files.iter_mut().zip(plans) {
                file.set_plan(plan);
            }
        }
    }

    /**
     * Configure explicit per-column `CODEC(...)` plans for columns matching `stored` positions
     * in `table`.
     *
     * # Errors
     *
     * Returns validation errors from [`validate_and_resolve_column_codec`].
     */
    pub(crate) fn set_column_codecs(&mut self, table: &TableDef, stored: &[usize]) -> Result<()> {
        for (writer, &position) in self.columns.iter_mut().zip(stored) {
            let specs = &table.columns[position].codec;
            if specs.is_empty() {
                continue;
            }
            let plans = validate_and_resolve_column_codec(&writer.ty, specs)?;
            for (file, plan) in writer.files.iter_mut().zip(plans) {
                file.set_plan(plan);
            }
        }
        Ok(())
    }

    /** Configure explicit per-column `CODEC(...)` plans by looking up each column name in `table`. */
    pub(crate) fn set_column_codecs_by_name(&mut self, table: &TableDef) -> Result<()> {
        for writer in &mut self.columns {
            let Some(col_def) = table.columns.iter().find(|c| c.name == writer.name) else {
                continue;
            };
            if col_def.codec.is_empty() {
                continue;
            }
            let plans = validate_and_resolve_column_codec(&writer.ty, &col_def.codec)?;
            for (file, plan) in writer.files.iter_mut().zip(plans) {
                file.set_plan(plan);
            }
        }
        Ok(())
    }

    /** How many columns it writes. */
    fn len(&self) -> usize {
        self.columns.len()
    }

    /**
     * Write one granule: the rows `rows` of `columns`, the buffers of the writer's columns, in
     * that order.
     *
     * # Errors
     *
     * * `INTERNAL_ERROR` - a wrong count of columns, a row a column does not hold, or a value
     *   held by a column that is not of its type.
     * * `IO_ERROR` - a file cannot be written.
     */
    pub fn write_granule(&mut self, columns: &[ColumnBuffer], rows: &[u32]) -> Result<()> {
        if columns.len() != self.columns.len() {
            return Err(Error::internal(format!(
                "a granule of {} columns for {} columns",
                columns.len(),
                self.columns.len()
            )));
        }
        let last_row = rows.iter().copied().max().unwrap_or(0) as usize;
        if let Some((column, buffer)) = self
            .columns
            .iter()
            .zip(columns)
            .find(|(_, buffer)| buffer.len() <= last_row)
        {
            return Err(Error::internal(format!(
                "row {last_row} of column {}, which holds {}",
                column.name,
                buffer.len()
            )));
        }
        for (column, buffer) in self.columns.iter_mut().zip(columns) {
            if column.ty == DataType::String && (self.rows == 0 || !column.string_cycle.is_empty())
            {
                column.observe_string_cycle(buffer, rows, self.rows);
            }
            column.include_bounds(buffer, rows, self.rows);
            let buffering_zdict = column.has_buffering_zdict();
            let seek_strings = self.sparse_strings
                && !buffering_zdict
                && column.ty == DataType::String
                && rows.len() > STRING_MARK_ROWS;
            let prior = if seek_strings && column.open[0].len() < self.min_compress {
                column.open[0].len()
            } else {
                0
            };
            let mut deferred_row = if buffering_zdict {
                Some(Vec::with_capacity(column.files.len()))
            } else {
                None
            };
            for (open, file) in column.open.iter_mut().zip(&mut column.files) {
                if open.len() >= self.min_compress {
                    file.append_planned(open)?;
                    open.clear();
                }
                if let Some(row_marks) = &mut deferred_row {
                    if file.is_buffering_zdict() {
                        row_marks.push(PendingMark::Buffered {
                            block_index: file.buffered_block_count(),
                            offset: open.len() as u64,
                        });
                    } else {
                        row_marks.push(PendingMark::Direct(Mark {
                            block: file.written,
                            offset: open.len() as u64,
                        }));
                    }
                } else {
                    column
                        .pending_marks
                        .extend_from_slice(&file.written.to_le_bytes());
                    column
                        .pending_marks
                        .extend_from_slice(&(open.len() as u64).to_le_bytes());
                }
            }
            if let Some(row_marks) = deferred_row {
                column.deferred_marks.push(row_marks);
            }
            buffer
                .encode_streams(rows, &mut column.open)
                .map_err(|e| e.with_context(format_args!("column {}", column.name)))?;
            if seek_strings && column.open[0].len().saturating_sub(prior) >= self.max_compress {
                column.write_sparse_string(
                    self.granules,
                    prior,
                    self.max_compress,
                    &buffer.view(),
                    rows,
                )?;
            }
            for (open, file) in column.open.iter_mut().zip(&mut column.files) {
                if file.plan.whole_string_blocks {
                    while open.len() >= self.max_compress {
                        let cut = whole_string_cut(open, self.max_compress);
                        if cut == 0 {
                            break;
                        }
                        file.append_planned(&open[..cut])?;
                        open.drain(..cut);
                    }
                } else {
                    let alignment = file.plan.block_alignment();
                    let chunk_size = self.max_compress.max(alignment) / alignment * alignment;
                    let full = open.len() / chunk_size * chunk_size;
                    for chunk in open[..full].chunks(chunk_size) {
                        file.append_planned(chunk)?;
                    }
                    open.drain(..full);
                }
            }
            if column.has_buffering_zdict()
                && column.files.iter().any(BlockFile::zdict_budget_reached)
            {
                column.flush_zstd_dicts(self.files, false)?;
            }
            if !column.has_buffering_zdict()
                && !column.pending_marks.is_empty()
                && column.pending_marks.len()
                    == MARKS_PER_BLOCK as usize * MARK_SIZE * column.files.len()
            {
                column
                    .marks
                    .append(Method::None, 0, &column.pending_marks)?;
                column.pending_marks.clear();
            }
        }
        self.granules += 1;
        self.rows += rows.len() as u64;
        Ok(())
    }

    /**
     * Write what is still open.
     *
     * # Errors
     *
     * `IO_ERROR` when a file cannot be written.
     */
    pub fn finish(self) -> Result<WrittenColumns> {
        let mut metas = Vec::with_capacity(self.columns.len());
        let mut bytes = 0;
        let mut open = Vec::with_capacity(self.columns.len() * 2 + 1);
        for mut column in self.columns {
            for (buffered, file) in column.open.iter_mut().zip(&mut column.files) {
                if !buffered.is_empty() {
                    file.append_planned(buffered)?;
                    buffered.clear();
                }
            }
            if column.has_buffering_zdict() {
                column.flush_zstd_dicts(self.files, true)?;
            }
            if !column.pending_marks.is_empty() {
                column
                    .marks
                    .append(Method::None, 0, &column.pending_marks)?;
            }
            let streams: Vec<StreamMeta> = column
                .paths
                .iter()
                .zip(&column.files)
                .map(|(p, f)| StreamMeta {
                    path: p.clone(),
                    bytes: f.written,
                    uncompressed_bytes: f.uncompressed,
                    dict_bytes: f.dict_bytes(),
                })
                .collect();
            bytes +=
                column.marks.written + streams.iter().map(|s| s.bytes + s.dict_bytes).sum::<u64>();
            let bounds = column.bounds.filter(|words| {
                column.ty != DataType::Float64 || !f64::from_bits(words[0]).is_nan()
            });
            metas.push(ColumnMeta {
                bound_rows: bounds.map(|_| column.bound_rows),
                string_cycle: column.string_cycle,
                bounds,
                name: column.name,
                ty: column.ty,
                expired: false,
                marks_bytes: column.marks.written,
                streams,
                string_marks: column.string_marks,
            });
            for f in column.files {
                let (data_handle, dict_handle) = f.into_open_files();
                open.push(data_handle);
                if let Some(dh) = dict_handle {
                    open.push(dh);
                }
            }
            open.push(column.marks.file);
        }
        Ok(WrittenColumns { metas, bytes, open })
    }
}

impl ColumnWriter {
    /** Keep a cycle only when every written row agrees. Sample in physical
     * output order so sorting, merges and adaptive granules use the same position. */
    fn observe_string_cycle(&mut self, buffer: &ColumnBuffer, rows: &[u32], start: u64) {
        use super::meta::{MAX_CYCLE_BYTES, MAX_CYCLE_ROWS};
        let view = buffer.view();
        let at = |row: u32| view.values.as_bytes(row as usize).expect("plain String");
        if start == 0 {
            let sample = &rows[..rows.len().min(2 * MAX_CYCLE_ROWS)];
            let Some(period) = (1..=sample.len() / 2).find(|&p| {
                sample[p..]
                    .iter()
                    .zip(sample)
                    .all(|(&a, &b)| at(a) == at(b))
            }) else {
                return;
            };
            let prefix = &sample[..period];
            if prefix.iter().map(|&row| at(row).len()).sum::<usize>() > MAX_CYCLE_BYTES {
                return;
            }
            self.string_cycle = prefix.iter().map(|&row| at(row).to_vec()).collect();
        }
        let period = self.string_cycle.len();
        let mut next = (start % period as u64) as usize;
        for &row in rows {
            if at(row) != self.string_cycle[next] {
                self.string_cycle = Vec::new();
                return;
            }
            next += 1;
            if next == period {
                next = 0;
            }
        }
    }

    /** Include exactly the rows written, even when a merge writes a permutation. A NaN
     * makes floating point bounds unavailable for the lifetime of this part. */
    fn include_bounds(&mut self, buffer: &ColumnBuffer, rows: &[u32], start: u64) {
        use coordinator_columns::ColumnView;
        let Some(&first) = rows.first() else { return };
        if !matches!(
            self.ty,
            DataType::UInt64 | DataType::Int64 | DataType::Float64
        ) {
            return;
        }
        macro_rules! track {
            ($values:expr, $decode:expr, $encode:expr, $invalid:expr) => {{
                let values = $values;
                let [mut lo, mut hi] = match self.bounds {
                    Some(pair) => pair.map($decode),
                    None => {
                        self.bound_rows = [start, start];
                        [values[first as usize]; 2]
                    }
                };
                if $invalid(lo) {
                    self.bounds = Some([$encode(lo); 2]);
                    return;
                }
                for (offset, &source) in rows.iter().enumerate() {
                    let value = values[source as usize];
                    if $invalid(value) {
                        self.bounds = Some([$encode(value); 2]);
                        return;
                    }
                    if value < lo {
                        lo = value;
                        self.bound_rows[0] = start + offset as u64;
                    }
                    if value > hi {
                        hi = value;
                        self.bound_rows[1] = start + offset as u64;
                    }
                }
                Some([$encode(lo), $encode(hi)])
            }};
        }
        self.bounds = match buffer.view().values {
            ColumnView::UInt64(v) => track!(v, |x| x, |x| x, |_| false),
            ColumnView::Int64(v) => track!(v, |x| x as i64, |x| x as u64, |_| false),
            ColumnView::Float64(v) => track!(v, f64::from_bits, f64::to_bits, f64::is_nan),
            _ => None,
        };
    }

    /** Flush each 64-row String slice at a compressed block boundary for address reads. */
    fn write_sparse_string(
        &mut self,
        granule: u64,
        prior: usize,
        max_block: usize,
        values: &ColumnViewWithNulls<'_>,
        rows: &[u32],
    ) -> Result<()> {
        let open = &mut self.open[0];
        let file = &mut self.files[0];
        let mut offsets = Vec::with_capacity((rows.len() - 1) / STRING_MARK_ROWS);
        let mut first = 0;
        let mut end = prior;
        for (i, chunk) in rows.chunks(STRING_MARK_ROWS).enumerate() {
            if i > 0 {
                offsets.push(file.written);
            }
            for &row in chunk {
                let bytes = values
                    .as_bytes(row as usize)
                    .expect("String has a byte slice");
                end += string_bytes(bytes.len());
            }
            if file.plan.whole_string_blocks {
                let mut slice = &open[first..end];
                while !slice.is_empty() {
                    let cut = if slice.len() <= max_block {
                        slice.len()
                    } else {
                        whole_string_cut(slice, max_block)
                    };
                    if cut == 0 {
                        file.append_planned(slice)?;
                        break;
                    }
                    file.append_planned(&slice[..cut])?;
                    slice = &slice[cut..];
                }
            } else {
                for block in open[first..end].chunks(max_block) {
                    file.append_planned(block)?;
                }
            }
            first = end;
        }
        debug_assert_eq!(end, open.len());
        open.clear();
        self.string_marks.push(StringMarks { granule, offsets });
        Ok(())
    }
}

/**
 * Find the largest whole-string-aligned byte prefix of a `RowBinary` string buffer that
 * fits within `max_bytes`. If the very first string exceeds `max_bytes`, returns the end of
 * that first complete string so no block ever cuts mid-string.
 */
fn whole_string_cut(buf: &[u8], max_bytes: usize) -> usize {
    let mut at = 0usize;
    while at < buf.len() {
        let mut slice = &buf[at..];
        let Ok(len) = read_var_uint(&mut slice) else {
            return at;
        };
        let prefix_len = (buf.len() - at) - slice.len();
        let Some(str_len) = usize::try_from(len).ok() else {
            return at;
        };
        let Some(next) = at
            .checked_add(prefix_len)
            .and_then(|v| v.checked_add(str_len))
        else {
            return at;
        };
        if next > buf.len() {
            return at;
        }
        if next > max_bytes {
            return if at > 0 { at } else { next };
        }
        at = next;
    }
    at
}

/** Bytes of a String plus its VarUInt length prefix. */
fn string_bytes(bytes: usize) -> usize {
    bytes
        + bytes
            .checked_ilog2()
            .map_or(1, |n| (n as usize + 1).div_ceil(7))
}

#[derive(Default)]
struct KeyRuns {
    stats: PrefixStats,
    rows: u64,
}

impl KeyRuns {
    fn finish_run(&mut self, key: impl FnOnce() -> Result<u64>) -> Result<()> {
        self.stats.distinct += 1;
        if self.rows > 1 {
            let hot = &mut self.stats.hot;
            if hot.len() < STATS_HOT_KEYS {
                hot.push((key()?, self.rows));
            } else if let Some(index) = hot
                .iter()
                .enumerate()
                .min_by_key(|(_, (_, rows))| rows)
                .filter(|(_, (_, rows))| self.rows > *rows)
                .map(|(index, _)| index)
            {
                hot[index] = (key()?, self.rows);
            }
        }
        self.rows = 0;
        Ok(())
    }
}

/** Fingerprint a sorted key only when it enters the bounded list of frequent keys. */
fn key_fingerprint(values: impl IntoIterator<Item = Result<Value>>) -> Result<u64> {
    use std::hash::{Hash, Hasher};
    let mut hasher = siphasher::sip::SipHasher13::new();
    for value in values {
        value?.hash(&mut hasher);
    }
    Ok(hasher.finish())
}

/**
 * Writes one part into a directory of its own, granule by granule: the table's stored columns
 * ([`ColumnsWriter`]), and the first primary key of each granule in `primary.idx`.
 *
 * The caller gives every granule `index_step` rows but the last, which may hold
 * fewer, and calls [`finish`](PartWriter::finish), and then
 * [`sync`](FinishedPart::sync) when the part must be durable. On an error the directory
 * holds a partial part: the caller removes it.
 *
 * # Examples
 *
 * ```ignore
 * let mut writer = PartWriter::create(files, "store/000/00000000-0000-0000-0000-000000000007/tmp_insert_all_1_1_0", &table, &key, &settings, "default")?;
 * writer.write_granule(&[a, b], &[1, 0])?; // two stored columns, their rows 1 and 0
 * let finished = writer.finish()?;
 * assert_eq!(finished.part.rows, 2);
 * ```
 */
pub struct PartWriter<'f> {
    files: &'f dyn FileStore,
    dir: String,
    disk: String,
    granularity: usize,
    max_granule_bytes: usize,
    granule_ends: Vec<u64>,
    primary_pages: Vec<PrimaryPage>,
    primary_page_bytes: usize,
    method: Method,
    level: i32,
    key: Key,
    /** The index into the stored columns of each primary key column, in key order. */
    primary: Vec<usize>,
    key_stats: Vec<KeyRuns>,
    /** Logical positions of the stored column buffers. */
    stored: Vec<usize>,
    columns: ColumnsWriter<'f>,
    primary_file: BlockFile,
    /** The primary index entries not yet in a block. */
    pending_primary: Vec<u8>,
    rows: u64,
    granules: u64,
    /** A granule shorter than `granularity` was written: it must be the last. */
    ended: bool,
    min_key: Option<Vec<Value>>,
    max_key: Vec<Value>,
    /** The lifecycle program and statistics accumulated from output rows. */
    ttl: Option<(Arc<TtlProgram>, crate::ttl::LifecycleStats)>,
    /** Partition metadata persisted in `meta` v17+. */
    partition: crate::partition::PartPartitionMeta,
    /** Scratch row shared by index expressions and lifecycle rules. */
    row: Vec<Value>,
    indexes: Vec<IndexWriter>,
    projections: Vec<ProjectionWriter>,
    inputs: Vec<(usize, usize)>,
}

impl<'f> PartWriter<'f> {
    /**
     * Create the directory `dir` and every file of a part of `table`, sorted by `key`,
     * on `disk`. The destination is routed before the first file is opened, so one part
     * cannot be split between disks.
     *
     * # Errors
     *
     * `IO_ERROR` when the directory or a file cannot be created.
     */
    pub fn create(
        files: &'f dyn FileStore,
        dir: &str,
        table: &TableDef,
        key: &Key,
        settings: &Settings,
        disk: &str,
    ) -> Result<PartWriter<'f>> {
        files.place_on_disk(disk, dir)?;
        files.create_dir(dir)?;
        let stored: Vec<usize> = (0..table.columns.len())
            .filter(|&c| table.stores_column(c))
            .collect();
        let named: Vec<(String, DataType)> = stored
            .iter()
            .map(|&position| {
                (
                    table.columns[position].name.clone(),
                    table.columns[position].data_type.clone(),
                )
            })
            .collect();
        let mut columns = ColumnsWriter::create(files, dir, &named, settings)?;
        columns.set_column_codecs(table, &stored)?;
        let primary = key.columns[..key.primary_len]
            .iter()
            .map(|c| {
                stored
                    .iter()
                    .position(|s| s == c)
                    .ok_or_else(|| Error::internal("a key column is not stored"))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut inputs = Vec::new();
        let mut projections = Vec::with_capacity(table.projections().len());
        for definition in table.projections() {
            for p in projection::inputs(definition) {
                if !inputs.iter().any(|&(_, seen)| seen == p) {
                    let input = stored
                        .iter()
                        .position(|&stored| stored == p)
                        .ok_or_else(|| {
                            Error::internal("projection depends on an unstored column")
                        })?;
                    inputs.push((input, p));
                }
            }
            projections.push(ProjectionWriter::new(files, dir, table, definition)?);
        }
        let key_stats = key
            .primary_types()
            .iter()
            .take(STATS_PREFIXES)
            .take_while(|ty| coordinator_storage::supports_join_key_stats(ty))
            .map(|_| KeyRuns::default())
            .collect();
        Ok(PartWriter {
            files,
            dir: dir.to_string(),
            disk: disk.to_string(),
            granularity: settings.index_step,
            max_granule_bytes: settings.max_granule_bytes,
            granule_ends: Vec::new(),
            primary_pages: Vec::new(),
            primary_page_bytes: settings.min_compression_block_size,
            method: Method::Lz4,
            level: 3,
            key: key.clone(),
            primary,
            key_stats,
            stored,
            columns,
            primary_file: BlockFile::create(files, format!("{dir}/{PRIMARY_FILE}"))?,
            pending_primary: Vec::new(),
            rows: 0,
            granules: 0,
            ended: false,
            min_key: None,
            max_key: Vec::new(),
            ttl: None,
            partition: crate::partition::PartPartitionMeta::default(),
            indexes: Vec::new(),
            projections,
            inputs,
            row: vec![Value::Null; table.columns.len()],
        })
    }

    /** Collect lifecycle ranges and physical state with this compiled definition. */
    pub fn with_ttl(mut self, program: Arc<TtlProgram>, table: &TableDef) -> Self {
        let mut stats = crate::ttl::LifecycleStats::new(&program, table);
        stats.part.disk = self.disk.clone();
        if !program.rules.is_empty() || !program.columns.is_empty() {
            self.inputs = self.stored.iter().copied().enumerate().collect();
        }
        self.ttl = Some((program, stats));
        self
    }

    /** Attach persisted partition metadata for this part. */
    pub fn with_partition(mut self, partition: crate::partition::PartPartitionMeta) -> Self {
        self.partition = partition;
        self
    }

    /** Open one streaming writer per definition. Read only physical expression dependencies. */
    pub(crate) fn with_indexes(mut self, programs: Arc<Vec<SkipProgram>>) -> Result<Self> {
        for program in programs.iter() {
            for &position in program.expression.reads() {
                if !self.inputs.iter().any(|&(_, seen)| seen == position) {
                    let input = self
                        .stored
                        .iter()
                        .position(|&stored| stored == position)
                        .ok_or_else(|| {
                            Error::internal("data skipping index depends on an unstored column")
                        })?;
                    self.inputs.push((input, position));
                }
            }
            self.indexes
                .push(IndexWriter::create(self.files, &self.dir, program.clone())?);
        }
        Ok(self)
    }

    /** Rewrite this part with a validated lifecycle codec. */
    pub fn with_codec(mut self, spec: &coordinator_sql::CodecSpec) -> Result<Self> {
        let codec = crate::ttl::codec(spec)?;
        self.method = codec.method;
        self.level = codec.level;
        self.columns.set_codec(codec.method, codec.level);
        if let Some((_, stats)) = &mut self.ttl {
            stats.part.codec = codec.name;
        }
        Ok(self)
    }

    /**
     * Write one granule: the rows `rows` of `columns`, the buffers of the stored columns
     * in stored order, in that order, sorted by the key with the rows before.
     *
     * # Errors
     *
     * * `INTERNAL_ERROR` - an empty granule, one longer than `index_step`, one
     *   after a shorter granule, a wrong count of columns, a row a column does not hold,
     *   or a value held by a column that is not of its type.
     * * `IO_ERROR` - a file cannot be written.
     */
    pub fn write_granule(&mut self, columns: &[ColumnBuffer], rows: &[u32]) -> Result<()> {
        let count = rows.len();
        if count == 0
            || count > self.granularity
            || self.ended
            || columns.len() != self.columns.len()
        {
            return Err(Error::internal(format!(
                "a granule of {count} rows and {} columns in a part of granularity {} with {} columns{}",
                columns.len(),
                self.granularity,
                self.columns.len(),
                if self.ended {
                    ", after its last granule"
                } else {
                    ""
                }
            )));
        }
        if self.max_granule_bytes == 0 || count == 1 {
            self.write_physical_granule(columns, rows)?;
        } else {
            self.write_size_limited(columns, rows)?;
        }
        self.ended = count < self.granularity;
        Ok(())
    }

    /** Split a row-limited batch before any stream, index or projection sees it. */
    fn write_size_limited(&mut self, columns: &[ColumnBuffer], rows: &[u32]) -> Result<()> {
        let mut fixed = 0usize;
        let mut variable = Vec::new();
        for (column, writer) in columns.iter().zip(&self.columns.columns) {
            if writer.files.len() == 1
                && !matches!(writer.ty, DataType::LowCardinality(_))
                && let Some(size) = fixed_size(&writer.ty)
            {
                fixed = fixed.saturating_add(size);
            } else if writer.ty == DataType::String {
                variable.push((column, Some(column.view()), Vec::new()));
            } else {
                variable.push((column, None, vec![Vec::new(); writer.files.len()]));
            }
        }
        let mut first = 0;
        let mut bytes = 0usize;
        for (i, &row) in rows.iter().enumerate() {
            let mut size = fixed;
            for (column, string, streams) in &mut variable {
                if let Some(string) = string {
                    let data = string
                        .as_bytes(row as usize)
                        .ok_or_else(|| Error::internal("a String granule row is missing"))?;
                    size = size.saturating_add(string_bytes(data.len()));
                } else {
                    streams.iter_mut().for_each(Vec::clear);
                    column.encode_streams(&[row], streams)?;
                    size = size.saturating_add(streams.iter().map(Vec::len).sum());
                }
            }
            if i != first && bytes.saturating_add(size) > self.max_granule_bytes {
                if self.granule_ends.is_empty() {
                    self.granule_ends
                        .extend((1..=self.granules).map(|g| g * self.granularity as u64));
                }
                self.write_physical_granule(columns, &rows[first..i])?;
                if self.granule_ends.is_empty() {
                    self.granule_ends.push(self.rows);
                }
                first = i;
                bytes = 0;
            }
            bytes = bytes.saturating_add(size);
        }
        self.write_physical_granule(columns, &rows[first..])
    }

    /** Count runs of each indexed prefix in the part's physical order. */
    fn observe_keys(
        &mut self,
        columns: &[ColumnBuffer],
        rows: &[u32],
        first: &[Value],
        last: &[Value],
    ) -> Result<()> {
        let width = self.key_stats.len();
        let views = self.primary[..width]
            .iter()
            .map(|&i| columns[i].view())
            .collect::<Vec<_>>();
        for (index, runs) in self.key_stats.iter_mut().enumerate() {
            let prefix = index + 1;
            if runs.rows != 0 && self.max_key[..prefix] != first[..prefix] {
                runs.finish_run(|| {
                    key_fingerprint(self.max_key[..prefix].iter().cloned().map(Ok))
                })?;
            }
            if first[..prefix] == last[..prefix] {
                runs.rows += rows.len() as u64;
                continue;
            }
            let same = |left: usize, right: usize| {
                views[..prefix]
                    .iter()
                    .zip(&self.key.primary_types()[..prefix])
                    .all(|(view, ty)| {
                        if view.is_null(left) || view.is_null(right) {
                            return view.is_null(left) == view.is_null(right);
                        }
                        if ty.remove_nullable().is_string_or_fixed_string() {
                            view.as_bytes(left) == view.as_bytes(right)
                        } else {
                            view.as_u64(left) == view.as_u64(right)
                        }
                    })
            };
            runs.rows += 1;
            for pair in rows.windows(2) {
                let (left, right) = (pair[0] as usize, pair[1] as usize);
                if !same(left, right) {
                    runs.finish_run(|| {
                        key_fingerprint(
                            self.primary[..prefix]
                                .iter()
                                .map(|&i| columns[i].value(left)),
                        )
                    })?;
                }
                runs.rows += 1;
            }
        }
        Ok(())
    }

    fn write_physical_granule(&mut self, columns: &[ColumnBuffer], rows: &[u32]) -> Result<()> {
        let count = rows.len();
        self.observe_granule(columns, rows)?;
        self.columns.write_granule(columns, rows)?;
        let first = self.primary_key(columns, rows[0])?;
        let last = self.primary_key(columns, *rows.last().expect("nonempty granule"))?;
        if !self.key_stats.is_empty() {
            self.observe_keys(columns, rows, &first, &last)?;
        }
        if !first.is_empty()
            && self
                .primary_pages
                .last()
                .is_none_or(|p| p.offset != self.primary_file.written)
        {
            self.primary_pages.push(PrimaryPage {
                granule: self.granules,
                offset: self.primary_file.written,
                first: first.clone(),
            });
        }
        for (ty, value) in self.key.primary_types().iter().zip(&first) {
            write_value(ty, value, &mut self.pending_primary)?;
        }
        if !first.is_empty()
            && ((self.granules + 1).is_multiple_of(MARKS_PER_BLOCK)
                || self.pending_primary.len() >= self.primary_page_bytes)
        {
            self.primary_file
                .append(self.method, self.level, &self.pending_primary)?;
            self.pending_primary.clear();
        }
        if self.min_key.is_none() {
            self.min_key = Some(first);
        }
        self.max_key = last;
        self.rows += count as u64;
        self.granules += 1;
        if !self.granule_ends.is_empty() {
            self.granule_ends.push(self.rows);
        }
        Ok(())
    }

    /** Populate the logical row once for all indexes and lifecycle rules. */
    fn observe_granule(&mut self, columns: &[ColumnBuffer], rows: &[u32]) -> Result<()> {
        let mut ttl = self
            .ttl
            .as_mut()
            .filter(|(p, _)| !p.rules.is_empty() || !p.columns.is_empty());
        if ttl.is_none() && self.indexes.is_empty() && self.projections.is_empty() {
            return Ok(());
        }
        for (offset, &at) in rows.iter().enumerate() {
            for &(input, position) in &self.inputs {
                self.row[position] = columns[input].value(at as usize)?;
            }
            if let Some((program, stats)) = ttl.as_deref_mut() {
                for (index, rule) in program.rules.iter().enumerate() {
                    let value = rule.expr.eval(&self.row)?;
                    stats.table_value(index, &rule.ty, &value)?;
                }
                for (index, rule) in program.columns.iter().enumerate() {
                    let value = rule.expr.eval(&self.row)?;
                    stats.column_value(index, &rule.ty, &value)?;
                }
            }
            let physical_row = self.rows + offset as u64;
            for index in &mut self.indexes {
                index.push(&self.row, physical_row)?;
            }
            for writer in &mut self.projections {
                writer.push(&self.row, physical_row)?;
            }
        }
        for writer in &mut self.projections {
            writer.end_granule()?;
        }
        for index in &mut self.indexes {
            index.end_granule()?;
        }
        Ok(())
    }

    /** The primary key of row `row` of `columns`. */
    fn primary_key(&self, columns: &[ColumnBuffer], row: u32) -> Result<Vec<Value>> {
        self.primary
            .iter()
            .map(|&c| columns[c].value(row as usize))
            .collect()
    }

    /**
     * Write what is still open and the part's `meta` file. A part of no rows is written all
     * the same: a merge whose every input row is removed leaves one, which stays to cover
     * the inputs.
     *
     * # Returns
     *
     * What the part holds, not yet durable.
     *
     * # Errors
     *
     * `IO_ERROR` when a file cannot be written.
     */
    pub fn finish(mut self) -> Result<FinishedPart<'f>> {
        let WrittenColumns {
            mut metas,
            mut bytes,
            mut open,
        } = self.columns.finish()?;
        if self.rows > 0
            && let Some((program, stats)) = &mut self.ttl
        {
            let now = crate::ttl::unix_nanos();
            for (index, rule) in program.columns.iter().enumerate() {
                if !stats.part.columns[index]
                    .range
                    .max
                    .is_some_and(|expiration| expiration <= now)
                {
                    continue;
                }
                let stored = self
                    .stored
                    .iter()
                    .position(|position| *position == rule.position)
                    .ok_or_else(|| Error::internal("TTL column is not stored"))?;
                let column = &mut metas[stored];
                let name = column.name.clone();
                for stream in &column.streams {
                    self.files.remove_file(&format!(
                        "{}/{}",
                        self.dir,
                        stream_file(&name, &stream.path)
                    ))?;
                    if stream.dict_bytes > 0 {
                        self.files.remove_file(&format!(
                            "{}/{}",
                            self.dir,
                            dict_file(&name, &stream.path)
                        ))?;
                    }
                }
                self.files
                    .remove_file(&format!("{}/{}", self.dir, marks_file(&name)))?;
                bytes = bytes.saturating_sub(
                    column.marks_bytes
                        + column
                            .streams
                            .iter()
                            .map(|stream| stream.bytes + stream.dict_bytes)
                            .sum::<u64>(),
                );
                column.expired = true;
                column.marks_bytes = 0;
                column.streams.clear();
                column.string_marks.clear();
                stats.part.columns[index].expired = true;
            }
        }
        if self
            .primary_pages
            .last()
            .is_some_and(|p| p.offset == self.primary_file.written)
        {
            self.primary_file
                .append(self.method, self.level, &self.pending_primary)?;
        }
        bytes += self.primary_file.written;
        let primary_bytes = self.primary_file.written;
        open.push(self.primary_file.file);
        let modified = unix_seconds();
        let min_key = self.min_key.take().unwrap_or_default();
        let max_key = std::mem::take(&mut self.max_key);
        let ttl = self.ttl.map(|(_, stats)| stats.part).unwrap_or_default();
        let mut key_stats = Vec::new();
        for (index, mut runs) in self.key_stats.into_iter().enumerate() {
            if runs.rows != 0 {
                runs.finish_run(|| key_fingerprint(max_key[..=index].iter().cloned().map(Ok)))?;
                key_stats.push(runs.stats);
            }
        }
        let mut meta = PartMeta {
            rows: self.rows,
            key_stats: key_stats.into(),
            granularity: self.granularity as u64,
            granule_ends: (!self.granule_ends.is_empty()).then(|| self.granule_ends.into()),
            granules: self.granules,
            deleted: 0,
            bytes,
            modified,
            patch_bytes: 0,
            key_columns: self.key.names.clone(),
            primary_len: self.key.primary_len,
            primary_bytes,
            primary_pages: self.primary_pages,
            columns: metas,
            indexes: Vec::with_capacity(self.indexes.len()),
            ttl,
            partition: self.partition,
            min_key,
            max_key,
        };
        let staged = std::cell::OnceCell::new();
        for mut writer in self.indexes {
            let expired = writer.program.expression.reads().iter().any(|position| {
                self.stored
                    .iter()
                    .position(|p| p == position)
                    .is_some_and(|i| meta.columns[i].expired)
            });
            if expired {
                let reader = staged.get_or_init(|| {
                    super::reader::PartReader::staged(self.files, &self.dir, meta.clone())
                });
                writer = writer.rebuild_after_expiration(reader, &self.stored, &mut self.row)?;
            }
            let (record, handles) = writer.finish()?;
            meta.bytes += record.bytes + record.marks_bytes;
            open.extend(handles);
            meta.indexes.push(record);
        }
        for writer in self.projections {
            let (record, handles) = writer.finish()?;
            meta.bytes += record.bytes + record.marks_bytes;
            open.extend(handles);
            meta.indexes.push(record);
        }
        let bytes = meta.bytes;
        let meta_len = meta.write(self.files, &self.dir, false)?;
        let PartMeta {
            rows,
            key_stats,
            granules,
            granule_ends,
            min_key,
            max_key,
            ttl,
            partition,
            ..
        } = meta;
        Ok(FinishedPart {
            part: WrittenPart {
                rows,
                key_stats,
                bytes: bytes + meta_len,
                marks: granules,
                granularity: self.granularity as u64,
                granule_ends,
                modified,
                min_key,
                max_key,
                ttl,
                partition,
            },
            files: self.files,
            dir: self.dir,
            open,
        })
    }
}
