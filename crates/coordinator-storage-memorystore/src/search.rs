/*!
 * In-memory HNSW (`vector_similarity`) and BM25 (`full_text`) search indexes for `ENGINE = MemoryStore`.
 *
 * Indexes stay resident in RAM per immutable [`Block`](crate::block::Block) inside [`SearchIndexCache`]
 * so warm queries perform zero disk I/O or FFI handle reconstruction. When a `MemoryStore` table is durable,
 * serialized index artifacts are stored beside `memory.bin` in [`FileStore`] so cold restarts reload
 * pre-built HNSW graphs and inverted indexes without rebuilding them from scratch.
 */

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use coordinator_catalog::{SkippingIndex, SkippingIndexKind, TableDef};
use coordinator_files::FileStore;
use coordinator_memory::MemoryTracker;
use coordinator_storage::{
    AddressedRows, Bm25TermStats, OwnedTextScan, OwnedVectorScan, RowAddress, RowLocator,
    ScanCursor, ScanMetrics, ScanMorsels, VectorAddress, VectorCandidate, VectorCandidateCursor,
    VectorMaterialization, VectorScanMorsels,
};
use coordinator_types::{
    DataType, Error, ErrorCode, Result, Row, TextIndexDef, Value, VectorIndexDef, VectorMetric,
    VectorQuantization, bf16_from_f64, bf16_to_f32, f16_from_f64, f16_to_f64, table_data_path,
    vector_distance, vector_metric_uses_f32,
};
use roaring::RoaringTreemap;
use tantivy::collector::{Collector, SegmentCollector};
use tantivy::directory::error::{DeleteError, OpenReadError, OpenWriteError};
use tantivy::directory::{
    Directory, FileHandle, FileSlice, RamDirectory, WatchCallback, WatchHandle, WritePtr,
};
use tantivy::query::QueryParser;
use tantivy::schema::{FAST, Field, IndexRecordOption, Schema, TextFieldIndexing, TextOptions};
use tantivy::{
    DocId, Index as TantivyIndex, IndexReader, IndexSettings, Score, SegmentReader, Term, doc,
};
use usearch::{Index as HnswIndex, IndexOptions, MetricKind, ScalarKind};

use crate::block::{Block, BlockRef};
use crate::columns::{BlockLayout, ReadColumn};
use crate::version::Version;

const VEC_MAGIC: &[u8; 4] = b"MVI\x02";
const TXT_MAGIC: &[u8; 4] = b"MTI\x02";
const ROW_FIELD: &str = "_coordinator_row";
const TEXT_FIELD: &str = "_coordinator_text";
const WRITER_MEMORY: usize = 32 << 20;

static NEXT_INDEX_TMP: AtomicU64 = AtomicU64::new(1);

type CacheKey = (u64, u128, u64);

/** Process-wide RAM cache of immutable per-block vector and full-text indexes owned by one [`MemTable`](crate::store::MemTable). */
#[derive(Default)]
pub struct SearchIndexCache {
    vectors: RwLock<HashMap<CacheKey, Arc<MemoryStoreVectorIndex>>>,
    texts: RwLock<HashMap<CacheKey, Arc<MemoryStoreTextIndex>>>,
}

impl SearchIndexCache {
    fn key(block: &BlockRef, index_id: u128) -> CacheKey {
        (block.id(), index_id, block.block.generation)
    }

    /** Evict entries whose block generation is no longer present in `version`. */
    pub fn retain_version(&self, version: &Version) {
        let live: HashSet<(u64, u64)> = version
            .blocks
            .iter()
            .map(|b| (b.id(), b.block.generation))
            .collect();
        self.vectors
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|&(id, _, gen_id), _| live.contains(&(id, gen_id)));
        self.texts
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|&(id, _, gen_id), _| live.contains(&(id, gen_id)));
    }

    /** Return the live in-RAM HNSW index for `(block, index)`, loading from disk or building on miss. */
    pub fn vector_for(
        &self,
        files: &dyn FileStore,
        table_id: u128,
        block: &BlockRef,
        index: &SkippingIndex,
        column_name: &str,
    ) -> Result<Arc<MemoryStoreVectorIndex>> {
        let key = Self::key(block, index.id);
        if let Some(found) = self
            .vectors
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&key)
            .cloned()
        {
            return Ok(found);
        }
        let SkippingIndexKind::VectorSimilarity(def) = index.kind else {
            return Err(Error::internal(
                "vector_for requires a vector_similarity index",
            ));
        };
        let content_hash = column_fingerprint(&block.block, column_name, &index.data_type)?;
        let file_name = vector_file_name(table_id, index.id, block.id());
        let built = if files.durable()
            && files.exists(&file_name)?
            && let Ok(loaded) = read_store_file(files, &file_name)
                .and_then(|bytes| MemoryStoreVectorIndex::from_bytes(def, &index.data_type, &bytes))
            && loaded.rows == block.block.rows
            && loaded.content_hash == content_hash
        {
            loaded
        } else {
            let built = build_vector_index(
                def,
                &index.data_type,
                &block.block,
                column_name,
                content_hash,
            )?;
            if files.durable() {
                let bytes = built.to_bytes()?;
                write_store_file(files, table_id, &file_name, &bytes)?;
            }
            built
        };
        let arc = Arc::new(built);
        let mut guard = self.vectors.write().unwrap_or_else(PoisonError::into_inner);
        Ok(Arc::clone(guard.entry(key).or_insert(arc)))
    }

    /** Return the live in-RAM full-text BM25 index for `(block, index)`, loading from disk or building on miss. */
    pub fn text_for(
        &self,
        files: &dyn FileStore,
        table_id: u128,
        block: &BlockRef,
        index: &SkippingIndex,
        column_name: &str,
    ) -> Result<Arc<MemoryStoreTextIndex>> {
        let key = Self::key(block, index.id);
        if let Some(found) = self
            .texts
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&key)
            .cloned()
        {
            return Ok(found);
        }
        let SkippingIndexKind::FullText(def) = index.kind else {
            return Err(Error::internal("text_for requires a full_text index"));
        };
        let content_hash = column_fingerprint(&block.block, column_name, &index.data_type)?;
        let file_name = text_file_name(table_id, index.id, block.id());
        let built = if files.durable()
            && files.exists(&file_name)?
            && let Ok(loaded) = read_store_file(files, &file_name)
                .and_then(|bytes| MemoryStoreTextIndex::from_bytes(def, &bytes))
            && loaded.doc_lengths.len() as u64 == block.block.rows
            && loaded.content_hash == content_hash
        {
            loaded
        } else {
            let built = build_text_index(
                def,
                &index.data_type,
                &block.block,
                column_name,
                content_hash,
            )?;
            if files.durable() {
                let bytes = built.to_bytes()?;
                write_store_file(files, table_id, &file_name, &bytes)?;
            }
            built
        };
        let arc = Arc::new(built);
        let mut guard = self.texts.write().unwrap_or_else(PoisonError::into_inner);
        Ok(Arc::clone(guard.entry(key).or_insert(arc)))
    }

    /**
     * Eagerly warm (build or reload from disk) all vector and full-text indexes for `blocks`.
     *
     * Called on commit, `OPTIMIZE TABLE FINAL`, and durable recovery so queries hit live RAM
     * indexes immediately without cold-build stalls.
     */
    pub fn warm_blocks(
        &self,
        files: &dyn FileStore,
        def: &TableDef,
        blocks: &[BlockRef],
    ) -> Result<()> {
        if def.skipping_indexes().is_empty() || blocks.is_empty() {
            return Ok(());
        }
        for index in def.skipping_indexes() {
            let Some(&col_pos) = index.dependencies.first() else {
                continue;
            };
            let Some(column) = def.columns.get(col_pos) else {
                continue;
            };
            match index.kind {
                SkippingIndexKind::VectorSimilarity(_) => {
                    for block in blocks {
                        if block.block.rows > 0 {
                            let _ = self.vector_for(
                                files,
                                def.storage.table_id,
                                block,
                                index,
                                &column.name,
                            )?;
                        }
                    }
                }
                SkippingIndexKind::FullText(_) => {
                    for block in blocks {
                        if block.block.rows > 0 {
                            let _ = self.text_for(
                                files,
                                def.storage.table_id,
                                block,
                                index,
                                &column.name,
                            )?;
                        }
                    }
                }
                SkippingIndexKind::MinMax
                | SkippingIndexKind::Set(_)
                | SkippingIndexKind::BloomFilter(_) => {}
            }
        }
        Ok(())
    }
}

fn vector_file_name(table_id: u128, index_id: u128, block_id: u64) -> String {
    format!(
        "{}/mem-vec-{index_id:032x}-{block_id}.cvi",
        table_data_path(table_id)
    )
}

fn text_file_name(table_id: u128, index_id: u128, block_id: u64) -> String {
    format!(
        "{}/mem-txt-{index_id:032x}-{block_id}.cti",
        table_data_path(table_id)
    )
}

fn read_store_file(files: &dyn FileStore, path: &str) -> Result<Vec<u8>> {
    let file = files.open(path)?;
    let len = usize::try_from(file.len()?)
        .map_err(|_| Error::format("memory search index file is too large"))?;
    let mut bytes = vec![0u8; len];
    file.read_exact_at(&mut bytes, 0)?;
    Ok(bytes)
}

/** Compute a deterministic 64-bit content fingerprint of `column_name` inside `block`. */
fn column_fingerprint(block: &Block, column_name: &str, data_type: &DataType) -> Result<u64> {
    let source = crate::columns::ColumnSource::of(&block.schema, column_name, data_type)?;
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    let mix = |h: &mut u64, bytes: &[u8]| {
        for &b in bytes {
            *h ^= u64::from(b);
            *h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
    };
    let type_name = data_type.to_string();
    mix(&mut hash, &(type_name.len() as u64).to_le_bytes());
    mix(&mut hash, type_name.as_bytes());
    mix(&mut hash, &block.rows.to_le_bytes());
    for row in 0..block.rows as usize {
        let val = source.value(&block.columns, row)?;
        mix_value_hash(&mut hash, &val, mix);
    }
    Ok(hash)
}

fn mix_value_hash(hash: &mut u64, val: &Value, mix: impl Fn(&mut u64, &[u8]) + Copy) {
    match val {
        Value::Null => mix(hash, &[0]),
        Value::String(bytes) => {
            mix(hash, &[1]);
            mix(hash, &(bytes.len() as u64).to_le_bytes());
            mix(hash, bytes);
        }
        Value::Float64(v) => {
            mix(hash, &[2]);
            mix(hash, &v.to_bits().to_le_bytes());
        }
        Value::Int64(v) => {
            mix(hash, &[3]);
            mix(hash, &v.to_le_bytes());
        }
        Value::UInt64(v) => {
            mix(hash, &[4]);
            mix(hash, &v.to_le_bytes());
        }
        Value::Array(elems) => {
            mix(hash, &[5]);
            mix(hash, &(elems.len() as u64).to_le_bytes());
            for elem in elems {
                mix_value_hash(hash, elem, mix);
            }
        }
        other => {
            mix(hash, &[6]);
            let text = format!("{other:?}");
            mix(hash, &(text.len() as u64).to_le_bytes());
            mix(hash, text.as_bytes());
        }
    }
}

fn write_store_file(files: &dyn FileStore, table_id: u128, path: &str, bytes: &[u8]) -> Result<()> {
    let dir = table_data_path(table_id);
    files.create_dir(&dir)?;
    let tmp = format!(
        "{path}.tmp.{}",
        NEXT_INDEX_TMP.fetch_add(1, AtomicOrdering::Relaxed)
    );
    let write_res = (|| -> Result<()> {
        let file = files.create(&tmp)?;
        file.write_all_at(bytes, 0)?;
        file.sync()?;
        files.rename(&tmp, path)?;
        files.sync_dir(&dir)
    })();
    if write_res.is_err() {
        let _ = files.remove_file(&tmp);
    }
    write_res
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VectorScalar {
    F64,
    F32,
    BF16,
    F16,
}

impl VectorScalar {
    fn from_data_type(ty: &DataType) -> Result<Self> {
        let DataType::Array(element) = ty else {
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                "vector_similarity requires an array column",
            ));
        };
        match element.as_ref() {
            DataType::Float64 => Ok(Self::F64),
            DataType::Float32 => Ok(Self::F32),
            DataType::BFloat16 => Ok(Self::BF16),
            DataType::Float16 => Ok(Self::F16),
            _ => Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                "vector_similarity requires floating-point array elements",
            )),
        }
    }

    fn tag(self) -> u8 {
        match self {
            Self::F64 => 1,
            Self::F32 => 2,
            Self::BF16 => 3,
            Self::F16 => 4,
        }
    }

    fn size(self) -> usize {
        match self {
            Self::F64 => 8,
            Self::F32 => 4,
            Self::BF16 | Self::F16 => 2,
        }
    }

    #[inline]
    fn read(self, bytes: &[u8], index: usize) -> f64 {
        let offset = index * self.size();
        match self {
            Self::F64 => f64::from_le_bytes([
                bytes[offset],
                bytes[offset + 1],
                bytes[offset + 2],
                bytes[offset + 3],
                bytes[offset + 4],
                bytes[offset + 5],
                bytes[offset + 6],
                bytes[offset + 7],
            ]),
            Self::F32 => f32::from_le_bytes([
                bytes[offset],
                bytes[offset + 1],
                bytes[offset + 2],
                bytes[offset + 3],
            ]) as f64,
            Self::BF16 => {
                bf16_to_f32(u16::from_le_bytes([bytes[offset], bytes[offset + 1]])) as f64
            }
            Self::F16 => f16_to_f64(u16::from_le_bytes([bytes[offset], bytes[offset + 1]])),
        }
    }
}

struct LiveHnsw {
    index: HnswIndex,
    expansion_search: usize,
}

/** Live RAM-resident HNSW graph plus exact packed vectors for one immutable `MemoryStore` block. */
pub struct MemoryStoreVectorIndex {
    def: VectorIndexDef,
    scalar: VectorScalar,
    rows: u64,
    content_hash: u64,
    hnsw: RwLock<LiveHnsw>,
    exact: Arc<[u8]>,
}

impl MemoryStoreVectorIndex {
    fn search(&self, query: &[f64], count: usize, expansion_search: usize) -> Result<Vec<u64>> {
        if count == 0 || self.rows == 0 {
            return Ok(Vec::new());
        }
        if query.len() != self.def.dimensions as usize {
            return Err(Error::new(
                ErrorCode::SizesOfArraysDontMatch,
                format!(
                    "vector index requires dimension {}, got {}",
                    self.def.dimensions,
                    query.len()
                ),
            ));
        }
        let target_ef = expansion_search.max(count);
        let guard = {
            let read = self.hnsw.read().unwrap_or_else(PoisonError::into_inner);
            if read.expansion_search == target_ef {
                read
            } else {
                drop(read);
                let mut write = self.hnsw.write().unwrap_or_else(PoisonError::into_inner);
                if write.expansion_search != target_ef {
                    write.index.change_expansion_search(target_ef);
                    write.expansion_search = target_ef;
                }
                drop(write);
                self.hnsw.read().unwrap_or_else(PoisonError::into_inner)
            }
        };
        let matches = if self.def.quantization == VectorQuantization::F64 {
            guard
                .index
                .search(query, count)
                .map_err(ffi_error(ErrorCode::InvalidArgument))?
        } else {
            let query_f32: Vec<f32> = query.iter().map(|&v| v as f32).collect();
            guard
                .index
                .search(&query_f32, count)
                .map_err(ffi_error(ErrorCode::InvalidArgument))?
        };
        Ok(matches.keys)
    }

    #[inline]
    fn distance_for_row(&self, row: u64, query: &[f64], single: bool) -> Result<f64> {
        let dims = self.def.dimensions as usize;
        let stride = dims * self.scalar.size();
        let start = row as usize * stride;
        let slice = &self.exact[start..start + stride];
        Ok(vector_distance(
            self.def.metric,
            single,
            dims,
            |d| self.scalar.read(slice, d),
            |d| query[d],
        ))
    }

    fn to_bytes(&self) -> Result<Vec<u8>> {
        let guard = self.hnsw.read().unwrap_or_else(PoisonError::into_inner);
        let graph_len = guard.index.serialized_length();
        let mut graph = vec![0u8; graph_len];
        guard
            .index
            .save_to_buffer(&mut graph)
            .map_err(ffi_error(ErrorCode::InternalError))?;
        let mut out = Vec::with_capacity(33 + graph.len() + self.exact.len());
        out.extend_from_slice(VEC_MAGIC);
        out.push(self.scalar.tag());
        out.extend_from_slice(&self.def.dimensions.to_le_bytes());
        out.extend_from_slice(&self.rows.to_le_bytes());
        out.extend_from_slice(&self.content_hash.to_le_bytes());
        out.extend_from_slice(&(graph.len() as u64).to_le_bytes());
        out.extend_from_slice(&graph);
        out.extend_from_slice(&self.exact);
        Ok(out)
    }

    fn from_bytes(def: VectorIndexDef, data_type: &DataType, bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 33 || &bytes[..4] != VEC_MAGIC {
            return Err(Error::format("invalid memory vector index header"));
        }
        let scalar = VectorScalar::from_data_type(data_type)?;
        if bytes[4] != scalar.tag() {
            return Err(Error::format("memory vector index scalar mismatch"));
        }
        let dims = u32::from_le_bytes([bytes[5], bytes[6], bytes[7], bytes[8]]);
        if dims != def.dimensions {
            return Err(Error::format("memory vector index dimension mismatch"));
        }
        let rows = u64::from_le_bytes([
            bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15], bytes[16],
        ]);
        let content_hash = u64::from_le_bytes([
            bytes[17], bytes[18], bytes[19], bytes[20], bytes[21], bytes[22], bytes[23], bytes[24],
        ]);
        let graph_len = usize::try_from(u64::from_le_bytes([
            bytes[25], bytes[26], bytes[27], bytes[28], bytes[29], bytes[30], bytes[31], bytes[32],
        ]))
        .map_err(|_| Error::format("memory vector index graph length overflow"))?;
        let graph_end = 33usize
            .checked_add(graph_len)
            .ok_or_else(|| Error::format("memory vector index graph overflow"))?;
        let exact_len = usize::try_from(rows)
            .ok()
            .and_then(|r| r.checked_mul(dims as usize))
            .and_then(|n| n.checked_mul(scalar.size()))
            .ok_or_else(|| Error::format("memory vector index exact size overflow"))?;
        if graph_end.checked_add(exact_len) != Some(bytes.len()) {
            return Err(Error::format("memory vector index payload length mismatch"));
        }
        let index =
            HnswIndex::new(&hnsw_options(def)).map_err(ffi_error(ErrorCode::FormatError))?;
        index
            .load_from_buffer(&bytes[33..graph_end])
            .map_err(ffi_error(ErrorCode::FormatError))?;
        let exact = Arc::from(&bytes[graph_end..]);
        Ok(Self {
            def,
            scalar,
            rows,
            content_hash,
            hnsw: RwLock::new(LiveHnsw {
                index,
                expansion_search: 0,
            }),
            exact,
        })
    }
}

fn hnsw_options(def: VectorIndexDef) -> IndexOptions {
    let metric = match def.metric {
        VectorMetric::L2Distance => MetricKind::L2sq,
        VectorMetric::CosineDistance => MetricKind::Cos,
        VectorMetric::DotProduct => MetricKind::IP,
    };
    let quantization = match def.quantization {
        VectorQuantization::F64 => ScalarKind::F64,
        VectorQuantization::F32 => ScalarKind::F32,
        VectorQuantization::F16 => ScalarKind::F16,
        VectorQuantization::BF16 => ScalarKind::BF16,
        VectorQuantization::I8 => ScalarKind::I8,
        VectorQuantization::B1 => ScalarKind::B1,
    };
    IndexOptions {
        dimensions: def.dimensions as usize,
        metric,
        quantization,
        connectivity: def.connectivity as usize,
        expansion_add: def.expansion_add as usize,
        expansion_search: 64,
        multi: false,
    }
}

fn build_vector_index(
    def: VectorIndexDef,
    data_type: &DataType,
    block: &Block,
    column_name: &str,
    content_hash: u64,
) -> Result<MemoryStoreVectorIndex> {
    let scalar = VectorScalar::from_data_type(data_type)?;
    let source = crate::columns::ColumnSource::of(&block.schema, column_name, data_type)?;
    let rows = block.rows;
    let dims = def.dimensions as usize;
    let index =
        HnswIndex::new(&hnsw_options(def)).map_err(ffi_error(ErrorCode::InvalidArgument))?;
    index
        .reserve((rows as usize).max(1))
        .map_err(ffi_error(ErrorCode::InvalidArgument))?;
    let mut exact = Vec::with_capacity(rows as usize * dims * scalar.size());
    let mut scratch_f32 = vec![0.0f32; dims];
    let mut scratch_f64 = vec![0.0f64; dims];

    for row in 0..rows {
        let value = source.value(&block.columns, row as usize)?;
        let Value::Array(elements) = value else {
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                "vector_similarity requires an array value",
            ));
        };
        if elements.len() != dims {
            return Err(Error::new(
                ErrorCode::SizesOfArraysDontMatch,
                format!(
                    "vector index requires dimension {dims}, got {}",
                    elements.len()
                ),
            ));
        }
        for (d, element) in elements.iter().enumerate() {
            let v = value_to_f64(element)?;
            scratch_f64[d] = v;
            scratch_f32[d] = v as f32;
            match scalar {
                VectorScalar::F64 => exact.extend_from_slice(&v.to_le_bytes()),
                VectorScalar::F32 => exact.extend_from_slice(&(v as f32).to_le_bytes()),
                VectorScalar::BF16 => exact.extend_from_slice(&bf16_from_f64(v).to_le_bytes()),
                VectorScalar::F16 => exact.extend_from_slice(&f16_from_f64(v).to_le_bytes()),
            }
        }
        if def.quantization == VectorQuantization::F64 {
            index
                .add(row, &scratch_f64)
                .map_err(ffi_error(ErrorCode::InvalidArgument))?;
        } else {
            index
                .add(row, &scratch_f32)
                .map_err(ffi_error(ErrorCode::InvalidArgument))?;
        }
    }

    Ok(MemoryStoreVectorIndex {
        def,
        scalar,
        rows,
        content_hash,
        hnsw: RwLock::new(LiveHnsw {
            index,
            expansion_search: 64,
        }),
        exact: Arc::from(exact),
    })
}

fn value_to_f64(value: &Value) -> Result<f64> {
    match value {
        Value::Float64(v) => Ok(*v),
        Value::Int64(v) => Ok(*v as f64),
        Value::UInt64(v) => Ok(*v as f64),
        _ => Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "vector_similarity requires numeric elements",
        )),
    }
}

fn query_to_f64(reference: &Value) -> Result<Vec<f64>> {
    let Value::Array(elements) = reference else {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "vector search reference must be an array",
        ));
    };
    elements.iter().map(value_to_f64).collect()
}

fn ffi_error<E: std::fmt::Display>(code: ErrorCode) -> impl FnOnce(E) -> Error {
    move |error| Error::new(code, format!("vector index error: {error}"))
}

/** Adaptive parallel vector morsels over an immutable `MemoryStore` [`Version`]. */
pub struct MemoryStoreVectorMorsels {
    version: Arc<Version>,
    blocks: Vec<BlockRef>,
    indexes: Vec<Option<Arc<MemoryStoreVectorIndex>>>,
    read: Arc<[ReadColumn]>,
    width: usize,
    def: VectorIndexDef,
    reference: Arc<[f64]>,
    single_precision: bool,
    probe: OwnedVectorScan,
    max_block_rows: u64,
    metrics: Option<Arc<ScanMetrics>>,
    first_round: bool,
}

impl MemoryStoreVectorMorsels {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        files: &dyn FileStore,
        table: &TableDef,
        cache: &SearchIndexCache,
        version: Arc<Version>,
        read: Arc<[ReadColumn]>,
        probe: OwnedVectorScan,
        metrics: Option<Arc<ScanMetrics>>,
    ) -> Result<Option<Self>> {
        let Some(index) = table
            .skipping_indexes()
            .iter()
            .find(|i| i.id == probe.index)
        else {
            return Ok(None);
        };
        let SkippingIndexKind::VectorSimilarity(def) = index.kind else {
            return Err(Error::internal(
                "MemoryStoreVectorMorsels requires a vector_similarity index",
            ));
        };
        let Some(&col_pos) = index.dependencies.first() else {
            return Ok(None);
        };
        let column_name = &table.columns[col_pos].name;
        let reference = query_to_f64(&probe.reference)?;
        if reference.len() != def.dimensions as usize {
            return Err(Error::new(
                ErrorCode::SizesOfArraysDontMatch,
                format!(
                    "vector index requires dimension {}, got {}",
                    def.dimensions,
                    reference.len()
                ),
            ));
        }
        let single_precision =
            vector_metric_uses_f32(def.metric, &index.data_type, &probe.reference_type)?;
        let blocks: Vec<BlockRef> = version.blocks.iter().cloned().collect();
        let mut indexes = Vec::with_capacity(blocks.len());
        let mut max_block_rows = 0u64;
        for block in &blocks {
            if block.block.rows == 0 {
                indexes.push(None);
                continue;
            }
            max_block_rows = max_block_rows.max(block.block.rows);
            let idx = cache.vector_for(files, table.storage.table_id, block, index, column_name)?;
            indexes.push(Some(idx));
        }
        let first_round = if let Some(m) = &metrics {
            let prev = m
                .search_rounds
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if prev == 0 {
                m.add_parts_total(blocks.len() as u64);
            }
            m.set_search_strategy(if probe.exact { "exact" } else { "hnsw" });
            prev == 0
        } else {
            false
        };
        Ok(Some(Self {
            version,
            blocks,
            indexes,
            read,
            width: table.columns.len(),
            def,
            reference: Arc::from(reference),
            single_precision,
            probe,
            max_block_rows,
            metrics,
            first_round,
        }))
    }
}

impl ScanMorsels for MemoryStoreVectorMorsels {
    fn len(&self) -> usize {
        self.blocks.len()
    }

    fn open(&self, morsel: usize) -> Result<Box<dyn ScanCursor + Send + '_>> {
        let Some(block) = self.blocks.get(morsel).cloned() else {
            return Err(Error::internal("memory vector morsel out of bounds"));
        };
        Ok(Box::new(SingleBlockCursor {
            block,
            row: 0,
            read: Arc::clone(&self.read),
            layout: None,
            width: self.width,
            metrics: self.metrics.clone(),
        }))
    }
}

impl VectorScanMorsels for MemoryStoreVectorMorsels {
    fn open_candidates(
        &self,
        morsel: usize,
        filter_columns: &[usize],
        _memory: &MemoryTracker,
    ) -> Result<Box<dyn VectorCandidateCursor + '_>> {
        let Some(block_ref) = self.blocks.get(morsel) else {
            return Err(Error::internal("memory vector morsel out of bounds"));
        };
        let Some(index) = self.indexes.get(morsel).and_then(Option::as_ref) else {
            return Ok(Box::new(VecCandidateCursor {
                items: Vec::new().into_iter(),
            }));
        };
        let removed = block_ref.removed.as_deref();
        let mut candidates = Vec::new();
        let examined: u64;
        if self.probe.exact {
            candidates.reserve(block_ref.live() as usize);
            for row in 0..block_ref.block.rows {
                if removed.is_some_and(|m| m.contains(row)) {
                    continue;
                }
                let distance =
                    index.distance_for_row(row, &self.reference, self.single_precision)?;
                let filter_row =
                    read_filter_row(block_ref, row, filter_columns, &self.read, self.width)?;
                candidates.push(VectorCandidate {
                    address: VectorAddress { part: morsel, row },
                    distance,
                    row: filter_row,
                });
            }
            examined = candidates.len() as u64;
        } else {
            let fetch = self.probe.candidates.min(block_ref.block.rows) as usize;
            let ef = (self.probe.expansion_search as usize).max(fetch);
            let keys = index.search(&self.reference, fetch, ef)?;
            examined = keys.len() as u64;
            candidates.reserve(keys.len());
            for row in keys {
                if row >= block_ref.block.rows || removed.is_some_and(|m| m.contains(row)) {
                    continue;
                }
                let distance =
                    index.distance_for_row(row, &self.reference, self.single_precision)?;
                let filter_row =
                    read_filter_row(block_ref, row, filter_columns, &self.read, self.width)?;
                candidates.push(VectorCandidate {
                    address: VectorAddress { part: morsel, row },
                    distance,
                    row: filter_row,
                });
            }
        }
        if let Some(m) = &self.metrics {
            if self.first_round {
                m.add_parts_read(1);
            }
            let rescored = candidates.len() as u64;
            m.add_search_candidates(examined);
            m.add_search_rescored(rescored);
            m.add_rows_scanned(rescored);
            let vec_bytes = rescored
                .saturating_mul(self.def.dimensions as u64)
                .saturating_mul(index.scalar.size() as u64);
            m.add_bytes_uncompressed(vec_bytes);
        }
        Ok(Box::new(VecCandidateCursor {
            items: candidates.into_iter(),
        }))
    }

    fn materialize(
        &self,
        addresses: &[VectorAddress],
        columns: &[usize],
        _memory: &MemoryTracker,
    ) -> Result<Box<dyn VectorMaterialization + '_>> {
        let mut rows = Vec::with_capacity(addresses.len());
        let selected: Vec<&ReadColumn> = self
            .read
            .iter()
            .filter(|c| columns.is_empty() || columns.contains(&c.position))
            .collect();
        let mut mat_bytes = 0u64;
        let track_bytes = self.metrics.is_some();
        for &address in addresses {
            let block_ref = self
                .blocks
                .get(address.part)
                .ok_or_else(|| Error::internal("memory materialize block out of bounds"))?;
            let row = materialize_row(block_ref, address.row, &selected, self.width)?;
            if track_bytes && block_ref.block.rows > 0 {
                mat_bytes = mat_bytes.saturating_add(block_ref.block.bytes / block_ref.block.rows);
            }
            rows.push((address, row));
        }
        if let Some(m) = &self.metrics
            && mat_bytes > 0
        {
            m.add_bytes_uncompressed(mat_bytes);
        }
        let _ = &self.version;
        Ok(Box::new(VecAddressedRows {
            items: rows.into_iter(),
        }))
    }

    fn rows_after_filter(&self, rows: u64) {
        if let Some(m) = &self.metrics {
            m.add_search_after_filter(rows);
        }
    }

    fn row_locator(&self, address: VectorAddress) -> Option<RowLocator> {
        self.blocks
            .get(address.part)
            .map(|block_ref| RowLocator::new(block_ref.id(), address.row))
    }

    fn next_candidate_limit(&self) -> Option<u64> {
        if self.probe.exact || self.probe.candidates >= self.max_block_rows {
            return None;
        }
        Some(
            self.probe
                .candidates
                .saturating_mul(2)
                .max(self.probe.candidates + 1)
                .min(self.max_block_rows),
        )
    }

    fn materialization_granules(&self, addresses: &[VectorAddress]) -> u64 {
        let mut granules = BTreeSet::new();
        for address in addresses {
            granules.insert((address.part, address.row / 8192));
        }
        granules.len() as u64
    }
}

// ---------------------------------------------------------------------------
// Full-text BM25 index for `ENGINE = MemoryStore`
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default)]
struct TrackedDirectory {
    inner: RamDirectory,
    paths: Arc<Mutex<BTreeSet<PathBuf>>>,
}

impl TrackedDirectory {
    fn paths(&self) -> Vec<PathBuf> {
        self.paths
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .cloned()
            .collect()
    }
}

impl Directory for TrackedDirectory {
    fn get_file_handle(
        &self,
        path: &Path,
    ) -> std::result::Result<Arc<dyn FileHandle>, OpenReadError> {
        self.inner.get_file_handle(path)
    }
    fn open_read(&self, path: &Path) -> std::result::Result<FileSlice, OpenReadError> {
        self.inner.open_read(path)
    }
    fn delete(&self, path: &Path) -> std::result::Result<(), DeleteError> {
        self.paths
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(path);
        self.inner.delete(path)
    }
    fn exists(&self, path: &Path) -> std::result::Result<bool, OpenReadError> {
        self.inner.exists(path)
    }
    fn open_write(&self, path: &Path) -> std::result::Result<WritePtr, OpenWriteError> {
        let writer = self.inner.open_write(path)?;
        self.paths
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(path.to_owned());
        Ok(writer)
    }
    fn atomic_read(&self, path: &Path) -> std::result::Result<Vec<u8>, OpenReadError> {
        self.inner.atomic_read(path)
    }
    fn atomic_write(&self, path: &Path, data: &[u8]) -> std::io::Result<()> {
        self.inner.atomic_write(path, data)?;
        self.paths
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(path.to_owned());
        Ok(())
    }
    fn sync_directory(&self) -> std::io::Result<()> {
        self.inner.sync_directory()
    }
    fn watch(&self, callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        self.inner.watch(callback)
    }
}

#[derive(Debug, Clone, Default)]
struct CorpusStats {
    documents: u64,
    tokens: u64,
    frequencies: BTreeMap<String, u64>,
}

impl CorpusStats {
    #[inline]
    fn average_length(&self) -> f64 {
        if self.documents == 0 {
            0.0
        } else {
            // Clamp total tokens to >= 1 so `dl / average` stays finite even when `tokens == 0`.
            self.tokens.max(1) as f64 / self.documents as f64
        }
    }
}

/** Fast Tantivy collector that gathers matching physical row IDs into a flat `Vec<u32>`. */
struct RowVecCollector {
    row_field: &'static str,
}

impl Collector for RowVecCollector {
    type Fruit = Vec<u32>;
    type Child = RowVecSegmentCollector;

    fn for_segment(
        &self,
        _segment_local_id: u32,
        segment: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        let column = segment.fast_fields().u64(self.row_field)?;
        Ok(RowVecSegmentCollector {
            column,
            rows: Vec::new(),
        })
    }

    fn requires_scoring(&self) -> bool {
        false
    }

    fn merge_fruits(&self, segment_fruits: Vec<Vec<u32>>) -> tantivy::Result<Vec<u32>> {
        let total: usize = segment_fruits.iter().map(Vec::len).sum();
        let mut merged = Vec::with_capacity(total);
        for mut part in segment_fruits {
            merged.append(&mut part);
        }
        Ok(merged)
    }
}

struct RowVecSegmentCollector {
    column: tantivy::columnar::Column<u64>,
    rows: Vec<u32>,
}

impl SegmentCollector for RowVecSegmentCollector {
    type Fruit = Vec<u32>;

    #[inline]
    fn collect(&mut self, doc: DocId, _score: Score) {
        if let Some(row) = self.column.first(doc) {
            self.rows.push(row as u32);
        }
    }

    fn harvest(self) -> Vec<u32> {
        self.rows
    }
}

/**
 * Live RAM-resident BM25 full-text index for one immutable `MemoryStore` block.
 *
 * Keeps a pre-warmed Tantivy `IndexReader` for arbitrary Boolean/phrase query parsing alongside
 * compact flat postings (`postings[term_id] = Vec<(row, tf)>`) and `doc_lengths` for fast
 * zero-allocation exact BM25 scoring.
 */
pub struct MemoryStoreTextIndex {
    def: TextIndexDef,
    content_hash: u64,
    directory: TrackedDirectory,
    index: TantivyIndex,
    reader: IndexReader,
    text_field: Field,
    doc_lengths: Vec<u32>,
    term_ids: HashMap<String, u32>,
    postings: Vec<Vec<(u32, u32)>>,
    tokens: u64,
}

impl MemoryStoreTextIndex {
    fn terms(&self, query: &str) -> Result<Vec<String>> {
        let parsed = self.parse(query)?;
        let mut terms = BTreeSet::new();
        parsed.query_terms(&mut |term: &Term, _| {
            if term.field() == self.text_field
                && let Some(text) = term.value().as_str()
            {
                terms.insert(text.to_owned());
            }
        });
        Ok(terms.into_iter().collect())
    }

    fn add_stats(&self, terms: &[String], stats: &mut CorpusStats) {
        stats.documents += self.doc_lengths.len() as u64;
        stats.tokens += self.tokens;
        for term in terms {
            let df = self
                .term_ids
                .get(term)
                .map_or(0, |&id| self.postings[id as usize].len() as u64);
            *stats.frequencies.entry(term.clone()).or_default() += df;
        }
    }

    fn parse(&self, query: &str) -> Result<Box<dyn tantivy::query::Query>> {
        QueryParser::for_index(&self.index, vec![self.text_field])
            .parse_query(query)
            .map_err(|error| {
                Error::new(
                    ErrorCode::CannotParseText,
                    format!("cannot parse full-text query: {error}"),
                )
            })
    }

    fn search(
        &self,
        query: &str,
        stats: &CorpusStats,
        removed: Option<&RoaringTreemap>,
        top_k: Option<usize>,
    ) -> Result<(Vec<(u64, f64)>, u64)> {
        if stats.documents == 0 || self.doc_lengths.is_empty() {
            return Ok((Vec::new(), 0));
        }
        let parsed = self.parse(query)?;
        let mut term_set = BTreeSet::new();
        parsed.query_terms(&mut |term: &Term, _| {
            if term.field() == self.text_field
                && let Some(text) = term.value().as_str()
            {
                term_set.insert(text.to_owned());
            }
        });
        let query_terms: Vec<(Option<u32>, f64)> = term_set
            .into_iter()
            .map(|term| {
                let df = stats
                    .frequencies
                    .get(&term)
                    .copied()
                    .unwrap_or(0)
                    .min(stats.documents) as f64;
                let idf = (1.0 + (stats.documents as f64 - df + 0.5) / (df + 0.5)).ln();
                (self.term_ids.get(&term).copied(), idf)
            })
            .collect();

        let average = stats.average_length();
        let k1 = self.def.k1;
        let b = self.def.b;

        // Fast path for plain single-term queries: scan postings directly without Tantivy
        // collector overhead. Non-alphanumeric queries (fuzzy `~`, wildcards `*`/`?`, phrases,
        // underscores that Tantivy tokenizes as adjacent phrases, fields, negation) fall through
        // to Tantivy's searcher so query semantics are preserved.
        if query_terms.len() == 1 && is_plain_single_term(query) {
            let (Some(tid), idf) = query_terms[0] else {
                return Ok((Vec::new(), 0));
            };
            let list = &self.postings[tid as usize];
            let examined = list.len() as u64;
            return Ok((
                collect_scores(
                    list.iter().filter_map(|&(row, tf)| {
                        if removed.is_some_and(|m| m.contains(row as u64)) {
                            return None;
                        }
                        let dl = self.doc_lengths[row as usize] as f64;
                        let norm = 1.0 - b + b * dl / average;
                        let tf_f = tf as f64;
                        let score = idf * tf_f * (k1 + 1.0) / (tf_f + k1 * norm);
                        Some((row as u64, score))
                    }),
                    top_k,
                ),
                examined,
            ));
        }

        // Fast path for pure two-term AND queries (e.g. `database AND topic1`): intersect sorted postings.
        if let Some(and_terms) = parse_pure_and(query)
            && and_terms.len() == query_terms.len()
            && and_terms.len() >= 2
        {
            let mut lists: Vec<(&[(u32, u32)], f64)> = Vec::with_capacity(query_terms.len());
            for &(opt_tid, idf) in &query_terms {
                let Some(tid) = opt_tid else {
                    return Ok((Vec::new(), 0));
                };
                lists.push((&self.postings[tid as usize], idf));
            }
            lists.sort_unstable_by_key(|(list, _)| list.len());
            let (shortest, shortest_idf) = lists[0];
            let rest = &lists[1..];
            let mut cursors = vec![0usize; rest.len()];
            let mut scored = Vec::new();
            for &(row, tf0) in shortest {
                if removed.is_some_and(|m| m.contains(row as u64)) {
                    continue;
                }
                let mut matched = true;
                let dl = self.doc_lengths[row as usize] as f64;
                let norm = 1.0 - b + b * dl / average;
                let tf0_f = tf0 as f64;
                let mut total = shortest_idf * tf0_f * (k1 + 1.0) / (tf0_f + k1 * norm);
                for (i, &(other, idf)) in rest.iter().enumerate() {
                    let mut pos = cursors[i];
                    if pos < other.len() && other[pos].0 < row {
                        match other[pos..].binary_search_by_key(&row, |&(r, _)| r) {
                            Ok(offset) => pos += offset,
                            Err(offset) => {
                                cursors[i] = pos + offset;
                                matched = false;
                                break;
                            }
                        }
                    }
                    cursors[i] = pos;
                    if pos >= other.len() || other[pos].0 != row {
                        matched = false;
                        break;
                    }
                    let tf_f = other[pos].1 as f64;
                    total += idf * tf_f * (k1 + 1.0) / (tf_f + k1 * norm);
                }
                if matched {
                    scored.push((row as u64, total));
                }
            }
            let examined = scored.len() as u64;
            return Ok((collect_scores(scored.into_iter(), top_k), examined));
        }

        // General path (phrases, OR, NOT, nested Boolean): use Tantivy's pre-warmed searcher.
        let searcher = self.reader.searcher();
        let mut matched_rows = searcher
            .search(
                &parsed,
                &RowVecCollector {
                    row_field: ROW_FIELD,
                },
            )
            .map_err(tantivy_error)?;
        matched_rows.sort_unstable();
        matched_rows.dedup();
        let examined = matched_rows.len() as u64;

        // Advance per-term posting cursors linearly across the sorted matched rows.
        let mut cursors = vec![0usize; query_terms.len()];
        let iter = matched_rows.into_iter().filter_map(|row| {
            if removed.is_some_and(|m| m.contains(row as u64)) {
                return None;
            }
            let dl = self.doc_lengths[row as usize] as f64;
            let norm = 1.0 - b + b * dl / average;
            let mut total = 0.0f64;
            for (i, &(opt_tid, idf)) in query_terms.iter().enumerate() {
                let Some(tid) = opt_tid else {
                    continue;
                };
                let list = &self.postings[tid as usize];
                let mut pos = cursors[i];
                if pos < list.len() && list[pos].0 < row {
                    match list[pos..].binary_search_by_key(&row, |&(r, _)| r) {
                        Ok(offset) => pos += offset,
                        Err(offset) => pos += offset,
                    }
                }
                cursors[i] = pos;
                if pos < list.len() && list[pos].0 == row {
                    let tf_f = list[pos].1 as f64;
                    total += idf * tf_f * (k1 + 1.0) / (tf_f + k1 * norm);
                }
            }
            Some((row as u64, total))
        });
        Ok((collect_scores(iter, top_k), examined))
    }

    fn to_bytes(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        out.extend_from_slice(TXT_MAGIC);
        out.extend_from_slice(&self.content_hash.to_le_bytes());
        out.extend_from_slice(&self.tokens.to_le_bytes());
        let paths = self.directory.paths();
        out.extend_from_slice(&(paths.len() as u64).to_le_bytes());
        for path in paths {
            let name = path
                .to_str()
                .ok_or_else(|| Error::internal("non-UTF-8 tantivy filename"))?;
            let data = self
                .directory
                .atomic_read(&path)
                .map_err(tantivy_io_error)?;
            out.extend_from_slice(&(name.len() as u64).to_le_bytes());
            out.extend_from_slice(name.as_bytes());
            out.extend_from_slice(&(data.len() as u64).to_le_bytes());
            out.extend_from_slice(&data);
        }
        out.extend_from_slice(&(self.doc_lengths.len() as u64).to_le_bytes());
        for &len in &self.doc_lengths {
            out.extend_from_slice(&len.to_le_bytes());
        }
        let mut ordered_terms: Vec<(&str, u32)> = self
            .term_ids
            .iter()
            .map(|(k, &v)| (k.as_str(), v))
            .collect();
        ordered_terms.sort_unstable_by_key(|&(_, id)| id);
        out.extend_from_slice(&(ordered_terms.len() as u64).to_le_bytes());
        for (term, id) in ordered_terms {
            out.extend_from_slice(&(term.len() as u64).to_le_bytes());
            out.extend_from_slice(term.as_bytes());
            let list = &self.postings[id as usize];
            out.extend_from_slice(&(list.len() as u64).to_le_bytes());
            for &(row, tf) in list {
                out.extend_from_slice(&row.to_le_bytes());
                out.extend_from_slice(&tf.to_le_bytes());
            }
        }
        Ok(out)
    }

    fn from_bytes(def: TextIndexDef, bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 20 || &bytes[..4] != TXT_MAGIC {
            return Err(Error::format("invalid memory full-text index header"));
        }
        let mut pos = 4usize;
        let content_hash = read_u64(bytes, &mut pos)?;
        let tokens = read_u64(bytes, &mut pos)?;
        let file_count = read_bounded_count(bytes, &mut pos, 16)?;
        let directory = TrackedDirectory::default();
        for _ in 0..file_count {
            let name = read_str(bytes, &mut pos)?;
            let data_len = usize::try_from(read_u64(bytes, &mut pos)?)
                .map_err(|_| Error::format("memory text index file length overflow"))?;
            let data = read_slice(bytes, &mut pos, data_len)?;
            directory
                .atomic_write(Path::new(name), data)
                .map_err(tantivy_io_error)?;
        }
        let doc_count = read_bounded_count(bytes, &mut pos, 4)?;
        let mut doc_lengths = Vec::with_capacity(doc_count);
        for _ in 0..doc_count {
            doc_lengths.push(read_u32(bytes, &mut pos)?);
        }
        let term_count = read_bounded_count(bytes, &mut pos, 16)?;
        let mut term_ids = HashMap::with_capacity(term_count);
        let mut postings = Vec::with_capacity(term_count);
        for id in 0..term_count {
            let term = read_str(bytes, &mut pos)?.to_owned();
            term_ids.insert(term, id as u32);
            let list_len = read_bounded_count(bytes, &mut pos, 8)?;
            let mut list = Vec::with_capacity(list_len);
            for _ in 0..list_len {
                let row = read_u32(bytes, &mut pos)?;
                let tf = read_u32(bytes, &mut pos)?;
                list.push((row, tf));
            }
            postings.push(list);
        }
        if pos != bytes.len() {
            return Err(Error::format("trailing bytes in memory full-text index"));
        }
        let index = TantivyIndex::open(directory.clone()).map_err(tantivy_error)?;
        let text_field = index
            .schema()
            .get_field(TEXT_FIELD)
            .map_err(tantivy_error)?;
        let reader = index.reader().map_err(tantivy_error)?;
        Ok(Self {
            def,
            content_hash,
            directory,
            index,
            reader,
            text_field,
            doc_lengths,
            term_ids,
            postings,
            tokens,
        })
    }
}

fn is_plain_single_term(query: &str) -> bool {
    let trimmed = query.trim();
    !trimmed.is_empty()
        && trimmed.chars().all(|c| c.is_ascii_alphanumeric())
        && !matches!(trimmed, "AND" | "OR" | "NOT")
}

fn parse_pure_and(query: &str) -> Option<Vec<&str>> {
    let trimmed = query.trim();
    if trimmed.contains('"')
        || trimmed.contains('(')
        || trimmed.contains(')')
        || trimmed.contains("OR")
        || trimmed.contains("NOT")
        || trimmed.contains('-')
        || trimmed.contains('+')
        || trimmed.contains(':')
    {
        return None;
    }
    let parts: Vec<&str> = trimmed.split_whitespace().collect();
    if parts.len() < 3 || parts.len().is_multiple_of(2) {
        return None;
    }
    let mut terms = Vec::with_capacity(parts.len().div_ceil(2));
    for (i, &part) in parts.iter().enumerate() {
        if i % 2 == 1 {
            if part != "AND" {
                return None;
            }
        } else {
            if !part.chars().all(|c| c.is_ascii_alphanumeric())
                || matches!(part, "AND" | "OR" | "NOT")
            {
                return None;
            }
            terms.push(part);
        }
    }
    Some(terms)
}

#[derive(Clone, Copy)]
struct HeapEntry {
    row: u64,
    score: f64,
}

// Min-heap by `(score ASC, row DESC)` so popping removes the worst candidate first.
impl PartialEq for HeapEntry {
    fn eq(&self, other: &Self) -> bool {
        self.row == other.row && self.score.to_bits() == other.score.to_bits()
    }
}
impl Eq for HeapEntry {}
impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for HeapEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .score
            .total_cmp(&self.score)
            .then_with(|| self.row.cmp(&other.row))
    }
}

fn collect_scores(iter: impl Iterator<Item = (u64, f64)>, top_k: Option<usize>) -> Vec<(u64, f64)> {
    let Some(k) = top_k else {
        return iter.collect();
    };
    if k == 0 {
        return Vec::new();
    }
    let mut heap: BinaryHeap<HeapEntry> = BinaryHeap::with_capacity(k + 1);
    for (row, score) in iter {
        let entry = HeapEntry { row, score };
        if heap.len() < k {
            heap.push(entry);
        } else if let Some(&worst) = heap.peek()
            && entry < worst
        {
            heap.pop();
            heap.push(entry);
        }
    }
    let mut result: Vec<(u64, f64)> = heap.into_iter().map(|e| (e.row, e.score)).collect();
    result.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    result
}

fn build_text_index(
    def: TextIndexDef,
    data_type: &DataType,
    block: &Block,
    column_name: &str,
    content_hash: u64,
) -> Result<MemoryStoreTextIndex> {
    let source = crate::columns::ColumnSource::of(&block.schema, column_name, data_type)?;
    let mut schema = Schema::builder();
    let row_field = schema.add_u64_field(ROW_FIELD, FAST);
    let indexing = TextFieldIndexing::default()
        .set_tokenizer("default")
        .set_index_option(IndexRecordOption::WithFreqsAndPositions);
    let text_field = schema.add_text_field(
        TEXT_FIELD,
        TextOptions::default().set_indexing_options(indexing),
    );
    let directory = TrackedDirectory::default();
    let index = TantivyIndex::create(directory.clone(), schema.build(), IndexSettings::default())
        .map_err(tantivy_error)?;
    let mut writer = index
        .writer_with_num_threads(1, WRITER_MEMORY)
        .map_err(tantivy_error)?;
    let mut analyzer = index
        .tokenizer_for_field(text_field)
        .map_err(tantivy_error)?;

    let rows = block.rows as usize;
    let mut doc_lengths = Vec::with_capacity(rows);
    let mut term_ids: HashMap<String, u32> = HashMap::new();
    let mut postings: Vec<Vec<(u32, u32)>> = Vec::new();
    let mut tokens = 0u64;
    let mut doc_terms: HashMap<u32, u32> = HashMap::new();

    for row in 0..rows {
        let value = source.value(&block.columns, row)?;
        let text = match &value {
            Value::String(bytes) => std::str::from_utf8(bytes).map_err(|_| {
                Error::new(
                    ErrorCode::CannotParseText,
                    "full_text index requires valid UTF-8 text",
                )
            })?,
            Value::Null => "",
            _ => {
                return Err(Error::new(
                    ErrorCode::IllegalTypeOfArgument,
                    "full_text index requires a String column",
                ));
            }
        };
        writer
            .add_document(doc!(row_field => row as u64, text_field => text))
            .map_err(tantivy_error)?;
        doc_terms.clear();
        let mut doc_len = 0u32;
        let mut stream = analyzer.token_stream(text);
        while stream.advance() {
            doc_len = doc_len.saturating_add(1);
            let token = &stream.token().text;
            let tid = if let Some(&id) = term_ids.get(token.as_str()) {
                id
            } else {
                let id = postings.len() as u32;
                term_ids.insert(token.clone(), id);
                postings.push(Vec::new());
                id
            };
            *doc_terms.entry(tid).or_insert(0) += 1;
        }
        tokens += doc_len as u64;
        doc_lengths.push(doc_len);
        for (&tid, &tf) in &doc_terms {
            postings[tid as usize].push((row as u32, tf));
        }
    }
    writer.commit().map_err(tantivy_error)?;
    writer.wait_merging_threads().map_err(tantivy_error)?;
    let reader = index.reader().map_err(tantivy_error)?;
    Ok(MemoryStoreTextIndex {
        def,
        content_hash,
        directory,
        index,
        reader,
        text_field,
        doc_lengths,
        term_ids,
        postings,
        tokens,
    })
}

fn tantivy_error(error: impl std::fmt::Display) -> Error {
    Error::new(
        ErrorCode::InternalError,
        format!("full-text index error: {error}"),
    )
}

fn tantivy_io_error(error: impl std::fmt::Display) -> Error {
    Error::new(
        ErrorCode::IoError,
        format!("full-text index I/O error: {error}"),
    )
}

fn read_slice<'a>(bytes: &'a [u8], pos: &mut usize, len: usize) -> Result<&'a [u8]> {
    let end = pos
        .checked_add(len)
        .ok_or_else(|| Error::format("memory text index offset overflow"))?;
    let slice = bytes
        .get(*pos..end)
        .ok_or_else(|| Error::format("truncated memory text index payload"))?;
    *pos = end;
    Ok(slice)
}

fn read_u32(bytes: &[u8], pos: &mut usize) -> Result<u32> {
    let raw: [u8; 4] = read_slice(bytes, pos, 4)?
        .try_into()
        .map_err(|_| Error::format("truncated memory text index payload"))?;
    Ok(u32::from_le_bytes(raw))
}

fn read_u64(bytes: &[u8], pos: &mut usize) -> Result<u64> {
    let raw: [u8; 8] = read_slice(bytes, pos, 8)?
        .try_into()
        .map_err(|_| Error::format("truncated memory text index payload"))?;
    Ok(u64::from_le_bytes(raw))
}

fn read_bounded_count(bytes: &[u8], pos: &mut usize, min_entry_bytes: usize) -> Result<usize> {
    let raw = read_u64(bytes, pos)?;
    let count = usize::try_from(raw)
        .map_err(|_| Error::format("memory text index entry count overflow"))?;
    let max_possible = bytes.len().saturating_sub(*pos) / min_entry_bytes.max(1);
    if count > max_possible {
        return Err(Error::format("truncated memory text index payload"));
    }
    Ok(count)
}

fn read_str<'a>(bytes: &'a [u8], pos: &mut usize) -> Result<&'a str> {
    let len = usize::try_from(read_u64(bytes, pos)?)
        .map_err(|_| Error::format("memory text index string length overflow"))?;
    let slice = read_slice(bytes, pos, len)?;
    std::str::from_utf8(slice).map_err(|_| Error::format("non-UTF-8 string in memory text index"))
}

/**
 * Collect lightweight corpus-level BM25 term statistics across all blocks in `version`
 * without scanning posting lists or payload columns.
 *
 * # Returns
 *
 * `Ok(Some(stats))` when `index_id` refers to a `full_text` index on `table`, or `Ok(None)`
 * otherwise.
 */
pub fn collect_bm25_term_stats(
    files: &dyn FileStore,
    table: &TableDef,
    cache: &SearchIndexCache,
    version: &Version,
    index_id: u128,
    query: &str,
) -> Result<Option<Bm25TermStats>> {
    let Some(index) = table
        .skipping_indexes()
        .iter()
        .find(|i| i.id == index_id && matches!(i.kind, SkippingIndexKind::FullText(_)))
    else {
        return Ok(None);
    };
    let Some(&col_pos) = index.dependencies.first() else {
        return Ok(None);
    };
    let column_name = &table.columns[col_pos].name;
    let mut stats = CorpusStats::default();
    let mut terms: Option<Vec<String>> = None;
    for block in version.blocks.iter() {
        if block.block.rows == 0 {
            continue;
        }
        let idx = cache.text_for(files, table.storage.table_id, block, index, column_name)?;
        if terms.is_none() {
            terms = Some(idx.terms(query)?);
        }
        if let Some(terms) = &terms {
            idx.add_stats(terms, &mut stats);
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

/** Parallel BM25 full-text morsels over an immutable `MemoryStore` [`Version`]. */
pub struct MemoryStoreTextMorsels {
    version: Arc<Version>,
    blocks: Vec<BlockRef>,
    indexes: Vec<Option<Arc<MemoryStoreTextIndex>>>,
    stats: CorpusStats,
    read: Arc<[ReadColumn]>,
    width: usize,
    probe: OwnedTextScan,
    metrics: Option<Arc<ScanMetrics>>,
    first_round: bool,
}

impl MemoryStoreTextMorsels {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        files: &dyn FileStore,
        table: &TableDef,
        cache: &SearchIndexCache,
        version: Arc<Version>,
        read: Arc<[ReadColumn]>,
        probe: OwnedTextScan,
        metrics: Option<Arc<ScanMetrics>>,
    ) -> Result<Option<Self>> {
        let Some(index) = table
            .skipping_indexes()
            .iter()
            .find(|i| i.id == probe.index)
        else {
            return Ok(None);
        };
        let SkippingIndexKind::FullText(_) = index.kind else {
            return Err(Error::internal(
                "MemoryStoreTextMorsels requires a full_text index",
            ));
        };
        let Some(&col_pos) = index.dependencies.first() else {
            return Ok(None);
        };
        let column_name = &table.columns[col_pos].name;
        let blocks: Vec<BlockRef> = version.blocks.iter().cloned().collect();
        let mut indexes = Vec::with_capacity(blocks.len());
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
        let mut terms: Option<Vec<String>> = None;
        for block in &blocks {
            if block.block.rows == 0 {
                indexes.push(None);
                continue;
            }
            let idx = cache.text_for(files, table.storage.table_id, block, index, column_name)?;
            if !has_global_stats {
                if terms.is_none() {
                    terms = Some(idx.terms(&probe.query)?);
                }
                if let Some(terms) = &terms {
                    idx.add_stats(terms, &mut stats);
                }
            }
            indexes.push(Some(idx));
        }
        let first_round = if let Some(m) = &metrics {
            let prev = m
                .search_rounds
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if prev == 0 {
                m.add_parts_total(blocks.len() as u64);
            }
            m.set_search_strategy("bm25");
            prev == 0
        } else {
            false
        };
        Ok(Some(Self {
            version,
            blocks,
            indexes,
            stats,
            read,
            width: table.columns.len(),
            probe,
            metrics,
            first_round,
        }))
    }
}

impl ScanMorsels for MemoryStoreTextMorsels {
    fn len(&self) -> usize {
        self.blocks.len()
    }

    fn open(&self, morsel: usize) -> Result<Box<dyn ScanCursor + Send + '_>> {
        let Some(block) = self.blocks.get(morsel).cloned() else {
            return Err(Error::internal("memory text morsel out of bounds"));
        };
        Ok(Box::new(SingleBlockCursor {
            block,
            row: 0,
            read: Arc::clone(&self.read),
            layout: None,
            width: self.width,
            metrics: self.metrics.clone(),
        }))
    }
}

impl VectorScanMorsels for MemoryStoreTextMorsels {
    fn open_candidates(
        &self,
        morsel: usize,
        filter_columns: &[usize],
        _memory: &MemoryTracker,
    ) -> Result<Box<dyn VectorCandidateCursor + '_>> {
        let Some(block_ref) = self.blocks.get(morsel) else {
            return Err(Error::internal("memory text morsel out of bounds"));
        };
        let Some(index) = self.indexes.get(morsel).and_then(Option::as_ref) else {
            return Ok(Box::new(VecCandidateCursor {
                items: Vec::new().into_iter(),
            }));
        };
        let top_k = if filter_columns.is_empty() && self.probe.candidates > 0 {
            Some(self.probe.candidates as usize)
        } else {
            None
        };
        let (scores, examined) = index.search(
            &self.probe.query,
            &self.stats,
            block_ref.removed.as_deref(),
            top_k,
        )?;
        let mut candidates = Vec::with_capacity(scores.len());
        for (row, score) in scores {
            let filter_row =
                read_filter_row(block_ref, row, filter_columns, &self.read, self.width)?;
            candidates.push(VectorCandidate {
                address: VectorAddress { part: morsel, row },
                distance: score,
                row: filter_row,
            });
        }
        if let Some(m) = &self.metrics {
            if self.first_round {
                m.add_parts_read(1);
            }
            let rescored = candidates.len() as u64;
            m.add_search_candidates(examined);
            m.add_search_rescored(rescored);
            m.add_rows_scanned(rescored);
            if block_ref.block.rows > 0 && rescored > 0 {
                let approx_bytes = ((u128::from(block_ref.block.bytes) * u128::from(rescored))
                    / u128::from(block_ref.block.rows)) as u64;
                m.add_bytes_uncompressed(approx_bytes);
            }
        }
        Ok(Box::new(VecCandidateCursor {
            items: candidates.into_iter(),
        }))
    }

    fn materialize(
        &self,
        addresses: &[VectorAddress],
        columns: &[usize],
        _memory: &MemoryTracker,
    ) -> Result<Box<dyn VectorMaterialization + '_>> {
        let mut rows = Vec::with_capacity(addresses.len());
        let selected: Vec<&ReadColumn> = self
            .read
            .iter()
            .filter(|c| columns.is_empty() || columns.contains(&c.position))
            .collect();
        let mut mat_bytes = 0u64;
        let track_bytes = self.metrics.is_some();
        for &address in addresses {
            let block_ref = self
                .blocks
                .get(address.part)
                .ok_or_else(|| Error::internal("memory text materialize block out of bounds"))?;
            let row = materialize_row(block_ref, address.row, &selected, self.width)?;
            if track_bytes && block_ref.block.rows > 0 {
                mat_bytes = mat_bytes.saturating_add(block_ref.block.bytes / block_ref.block.rows);
            }
            rows.push((address, row));
        }
        if let Some(m) = &self.metrics
            && mat_bytes > 0
        {
            m.add_bytes_uncompressed(mat_bytes);
        }
        let _ = &self.version;
        Ok(Box::new(VecAddressedRows {
            items: rows.into_iter(),
        }))
    }

    fn rows_after_filter(&self, rows: u64) {
        if let Some(m) = &self.metrics {
            m.add_search_after_filter(rows);
        }
    }

    fn row_locator(&self, address: VectorAddress) -> Option<RowLocator> {
        self.blocks
            .get(address.part)
            .map(|block_ref| RowLocator::new(block_ref.id(), address.row))
    }

    fn materialization_granules(&self, addresses: &[VectorAddress]) -> u64 {
        let mut granules = BTreeSet::new();
        for address in addresses {
            granules.insert((address.part, address.row / 8192));
        }
        granules.len() as u64
    }
}

// ---------------------------------------------------------------------------
// Shared row-reading helpers for `MemoryStoreVectorMorsels` and `MemoryStoreTextMorsels`
// ---------------------------------------------------------------------------

fn read_filter_row(
    block_ref: &BlockRef,
    row: u64,
    filter_columns: &[usize],
    read: &[ReadColumn],
    width: usize,
) -> Result<Row> {
    if filter_columns.is_empty() {
        return Ok(Vec::new());
    }
    let selected: Vec<&ReadColumn> = read
        .iter()
        .filter(|c| filter_columns.contains(&c.position))
        .collect();
    materialize_row(block_ref, row, &selected, width)
}

fn materialize_row(
    block_ref: &BlockRef,
    row: u64,
    selected: &[&ReadColumn],
    width: usize,
) -> Result<Row> {
    let mut out = vec![Value::Null; width];
    let schema = &block_ref.block.schema;
    for col in selected {
        let source = crate::columns::ColumnSource::of(schema, &col.name, &col.ty)?;
        out[col.position] = source.value(&block_ref.block.columns, row as usize)?;
    }
    Ok(out)
}

struct VecCandidateCursor {
    items: std::vec::IntoIter<VectorCandidate>,
}

impl VectorCandidateCursor for VecCandidateCursor {
    fn next_candidate(&mut self) -> Result<Option<VectorCandidate>> {
        Ok(self.items.next())
    }
}

struct VecAddressedRows {
    items: std::vec::IntoIter<(RowAddress, Row)>,
}

impl AddressedRows for VecAddressedRows {
    fn next_addressed_row(&mut self) -> Result<Option<(RowAddress, Row)>> {
        Ok(self.items.next())
    }
}

struct SingleBlockCursor {
    block: BlockRef,
    row: u64,
    read: Arc<[ReadColumn]>,
    layout: Option<BlockLayout>,
    width: usize,
    metrics: Option<Arc<ScanMetrics>>,
}

impl ScanCursor for SingleBlockCursor {
    fn next_row(&mut self) -> Result<Option<Row>> {
        while self.row < self.block.block.rows {
            let row = self.row;
            self.row += 1;
            if let Some(m) = &self.metrics
                && row == 0
            {
                m.add_parts_read(1);
                m.add_bytes_uncompressed(self.block.block.bytes);
            }
            if self
                .block
                .removed
                .as_deref()
                .is_some_and(|m| m.contains(row))
            {
                continue;
            }
            if let Some(m) = &self.metrics {
                m.add_rows_scanned(1);
            }
            if self.layout.is_none() {
                self.layout = Some(BlockLayout::of(&self.block.block.schema, &self.read)?);
            }
            let layout = self.layout.as_ref().expect("initialized layout");
            let mut out = vec![Value::Null; self.width];
            for (col, source) in self.read.iter().zip(&layout.sources) {
                out[col.position] = source.value(&self.block.block.columns, row as usize)?;
            }
            return Ok(Some(out));
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block::BlockSchema;
    use coordinator_columns::ColumnBuffer;

    #[test]
    fn text_index_handles_missing_column_in_older_block_and_respects_query_syntax() {
        // Older block created before `ALTER TABLE ADD COLUMN body String`.
        let mut id_col = ColumnBuffer::new(&DataType::Int64);
        id_col.push(Value::Int64(1)).unwrap();
        let old_block = Block::new(
            1,
            Arc::new(BlockSchema {
                names: vec!["id".to_owned()],
                types: vec![DataType::Int64],
            }),
            vec![id_col],
        );
        let fp = column_fingerprint(&old_block, "body", &DataType::String).unwrap();
        let old_idx = build_text_index(
            TextIndexDef::default(),
            &DataType::String,
            &old_block,
            "body",
            fp,
        )
        .unwrap();
        assert_eq!(old_idx.doc_lengths, vec![0]);

        // Newer block containing `body` strings to test fast-path vs Tantivy semantics.
        let mut body_col = ColumnBuffer::new(&DataType::String);
        body_col.push(Value::string("hello world")).unwrap();
        body_col.push(Value::string("hello hello world")).unwrap();
        body_col.push(Value::string("bar middle foo")).unwrap();
        body_col.push(Value::string("foo bar extra")).unwrap();
        let block = Block::new(
            2,
            Arc::new(BlockSchema {
                names: vec!["body".to_owned()],
                types: vec![DataType::String],
            }),
            vec![body_col],
        );
        let fp2 = column_fingerprint(&block, "body", &DataType::String).unwrap();
        let idx = build_text_index(
            TextIndexDef::default(),
            &DataType::String,
            &block,
            "body",
            fp2,
        )
        .unwrap();

        let mut stats = CorpusStats::default();
        let terms = idx.terms("hello world foo bar").unwrap();
        idx.add_stats(&terms, &mut stats);

        // `hello_hello` splits into an adjacent phrase `"hello hello"`, so only row 1 matches.
        assert!(!is_plain_single_term("hello_hello"));
        let (hits, _) = idx.search("hello_hello", &stats, None, None).unwrap();
        let rows: Vec<u64> = hits.into_iter().map(|(r, _)| r).collect();
        assert_eq!(rows, vec![1]);

        // `foo_bar AND foo` requires the adjacent phrase `"foo bar"`, so row 2 ("bar middle foo")
        // must NOT match via the pure-AND fast path; only row 3 matches.
        assert!(parse_pure_and("foo_bar AND foo").is_none());
        let (hits_and, _) = idx.search("foo_bar AND foo", &stats, None, None).unwrap();
        let rows_and: Vec<u64> = hits_and.into_iter().map(|(r, _)| r).collect();
        assert_eq!(rows_and, vec![3]);

        // Plain single-term and plain pure-AND still take the fast paths.
        assert!(is_plain_single_term("hello"));
        assert!(!is_plain_single_term("hello~1"));
        assert_eq!(parse_pure_and("foo AND bar"), Some(vec!["foo", "bar"]));
    }
}
