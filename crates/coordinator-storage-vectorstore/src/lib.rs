/*!
 * `VectorStore`: disk-backed, low-RSS vector, BM25 full-text, and filtered hybrid search
 * table engine for CoordinatorDB.
 *
 * Raw payload columns and exact vectors stay on disk in row-addressable segment files
 * accessed via [`FileStore`](coordinator_files::FileStore) positioned reads (`pread`),
 * keeping heap RSS minimal and cold restarts near-instant. In-RAM memory holds only
 * compact quantized vector codes (`SQ8`/`BQ`/`F16`/`BF16`/`F32`), zero-duplicate-vector
 * CSR HNSW graphs with native ACORN 2-hop filter-aware traversal, and lazy-loaded Roaring
 * payload indexes. Full-text BM25 indexes run on native disk-backed Tantivy segments over
 * `FileStore`.
 */

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

mod backup;
mod codec;
mod compaction;
mod graph;
mod payload_index;
mod quantizer;
mod scan;
mod segment;
mod settings;
mod store;
mod table;
mod text;

use std::sync::Arc;

use coordinator_catalog::{Capabilities, Capability, IndexDef, SkippingIndexKind, TableDef};
use coordinator_files::FileStore;
use coordinator_sql::StorageClause;
use coordinator_storage::{
    EngineState, ReadCtx, ReplicationBootstrapMode, RestoreTableMode, StorageEngine, StorageTable,
    TableBackupHandle, TableRestoreSession, WriteCtx,
};
use coordinator_types::{Error, ErrorCode, Result};

pub use settings::{QuantizationMode, Settings};

use store::VectorStoreRegistry;
use table::VectorStoreTable;

/** The engine's name, as `ENGINE = VectorStore` spells it. Spelled only here and in the registry. */
pub const ENGINE_NAME: &str = "VectorStore";

/** The `VectorStore` storage engine. */
#[derive(Clone, Default, Debug)]
pub struct VectorStoreEngine;

impl VectorStoreEngine {
    /** Construct the `VectorStore` engine. */
    pub fn new() -> Self {
        Self
    }
}

impl StorageEngine for VectorStoreEngine {
    fn name(&self) -> &'static str {
        ENGINE_NAME
    }

    fn capabilities(&self) -> Capabilities {
        Capability::Persistence
            | Capability::DataSkippingIndex
            | Capability::TextIndex
            | Capability::ParallelScan
            | Capability::LightweightDelete
            | Capability::LightweightUpdate
            | Capability::AlterColumns
            | Capability::AlterSettings
            | Capability::Mutations
    }

    fn own_files(&self) -> bool {
        true
    }

    fn replication_bootstrap_mode(&self) -> ReplicationBootstrapMode {
        ReplicationBootstrapMode::PartFiles
    }

    fn validate(&self, table: &TableDef, clause: Option<&StorageClause>) -> Result<()> {
        for index in table.skipping_indexes() {
            if !matches!(
                index.kind,
                SkippingIndexKind::VectorSimilarity(_)
                    | SkippingIndexKind::FullText(_)
                    | SkippingIndexKind::MinMax
                    | SkippingIndexKind::Set(_)
                    | SkippingIndexKind::BloomFilter(_)
            ) {
                return Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    format!(
                        "table engine {ENGINE_NAME} does not support {} index {}",
                        index.kind.name(),
                        index.name
                    ),
                ));
            }
        }
        Settings::validate(table, clause)?;
        Ok(())
    }

    fn create_table(&self, ctx: &mut WriteCtx<'_>, table: &TableDef) -> Result<()> {
        let reg = ctx.files().caches().get::<VectorStoreRegistry>();
        reg.create_empty(ctx.files(), table.storage.table_id)?;
        Ok(())
    }

    fn recover(&self, ctx: ReadCtx<'_>, tables: &[&TableDef]) -> Result<()> {
        let reg = ctx.files().caches().get::<VectorStoreRegistry>();
        let mut all_segments = Vec::new();
        for table in tables {
            let shared = reg.recover_table(ctx.shared_files(), table)?;
            all_segments.extend(shared.current().segments.iter().cloned());
        }
        if !all_segments.is_empty() {
            // Pre-warm lightweight handles & compact indexes in parallel under a strict 76 MiB
            // startup RAM cap (3-phase: metadata/text/payload first so large vector files never
            // starve BM25 or filters; then quantized codes — promoting up to 18 MiB/seg when the
            // full database fits in budget, or 8 MiB/seg otherwise; then Layer-0 HNSW tables up
            // to 10 MiB/seg if remaining budget allows).
            let budget = std::sync::atomic::AtomicU64::new(76 << 20);
            let total_vquant = std::sync::atomic::AtomicU64::new(0);
            let workers = std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(4)
                .min(8)
                .min(all_segments.len());
            if workers <= 1 {
                for seg in &all_segments {
                    total_vquant.fetch_add(
                        seg.prewarm_meta(&budget),
                        std::sync::atomic::Ordering::Relaxed,
                    );
                }
                let rem = budget.load(std::sync::atomic::Ordering::Relaxed);
                let per_seg_cap = if total_vquant.load(std::sync::atomic::Ordering::Relaxed) <= rem
                {
                    18 << 20
                } else {
                    8 << 20
                };
                for seg in &all_segments {
                    seg.prewarm_vectors(&budget, per_seg_cap);
                }
                for seg in &all_segments {
                    seg.prewarm_graph_l0(&budget);
                }
            } else {
                let next1 = std::sync::atomic::AtomicUsize::new(0);
                std::thread::scope(|scope| {
                    for _ in 0..workers {
                        scope.spawn(|| {
                            loop {
                                let i = next1.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                if i >= all_segments.len() {
                                    break;
                                }
                                let vq = all_segments[i].prewarm_meta(&budget);
                                total_vquant.fetch_add(vq, std::sync::atomic::Ordering::Relaxed);
                            }
                        });
                    }
                });
                let rem = budget.load(std::sync::atomic::Ordering::Relaxed);
                let per_seg_cap = if total_vquant.load(std::sync::atomic::Ordering::Relaxed) <= rem
                {
                    18 << 20
                } else {
                    8 << 20
                };
                let next2 = std::sync::atomic::AtomicUsize::new(0);
                std::thread::scope(|scope| {
                    for _ in 0..workers {
                        scope.spawn(|| {
                            loop {
                                let i = next2.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                if i >= all_segments.len() {
                                    break;
                                }
                                all_segments[i].prewarm_vectors(&budget, per_seg_cap);
                            }
                        });
                    }
                });
                let next3 = std::sync::atomic::AtomicUsize::new(0);
                std::thread::scope(|scope| {
                    for _ in 0..workers {
                        scope.spawn(|| {
                            loop {
                                let i = next3.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                if i >= all_segments.len() {
                                    break;
                                }
                                all_segments[i].prewarm_graph_l0(&budget);
                            }
                        });
                    }
                });
            }
        }
        Ok(())
    }

    fn table_gone(&self, files: &dyn FileStore, table_id: u128) {
        files
            .caches()
            .get::<VectorStoreRegistry>()
            .remove(table_id, files.snapshots());
    }

    fn open_table(
        &self,
        state: &EngineState,
        table: &TableDef,
        indexes: &[&IndexDef],
    ) -> Result<Box<dyn StorageTable>> {
        Ok(Box::new(VectorStoreTable::open(state, table, indexes)?))
    }

    fn tx_lock_order(&self) -> u8 {
        30
    }

    fn supports_online_backup(&self) -> bool {
        true
    }

    fn backup_supports_partitions(&self) -> bool {
        false
    }

    fn backup_table_has_data(&self, files: &dyn FileStore, table: &TableDef) -> Result<bool> {
        backup::table_has_data(files, table)
    }

    fn pin_table_backup(
        &self,
        files: &Arc<dyn FileStore>,
        table: &TableDef,
        snapshot_lsn: u64,
        partition_ids: Option<&[String]>,
    ) -> Result<Box<dyn TableBackupHandle>> {
        backup::pin_table_backup(files, table, snapshot_lsn, partition_ids)
    }

    fn restore_table_begin(
        &self,
        files: &Arc<dyn FileStore>,
        table: &TableDef,
        mode: RestoreTableMode,
        partition_ids: Option<&[String]>,
    ) -> Result<Box<dyn TableRestoreSession>> {
        backup::restore_table_begin(files, table, mode, partition_ids)
    }
}
