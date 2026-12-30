/*!
 * Online SQL backup and restore implementation for `MemoryStore`.
 *
 * - Backup clones the table's immutable `Arc<Version>` (at `snapshot_lsn` when pinned via
 *   [`TxCommitLog`](coordinator_files::TxCommitLog)) together with a [`SnapshotPin`] without
 *   blocking concurrent writers, and streams a canonical self-contained `CMEMORY\0` base image
 *   with bounded memory usage.
 * - Restore validates the staged `CMEMORY\0` image (supporting cross-UUID restores such as
 *   `RESTORE TABLE src AS dst`), enforces `UNIQUE` and `FOREIGN KEY` constraints before
 *   publication, atomically installs `memory.bin` (or appends journal frames in `Append` mode)
 *   for durable tables, publishes the new `Arc<Version>`, and rebuilds/warms RAM HNSW and BM25
 *   search indexes.
 */

use std::collections::BTreeMap;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use coordinator_catalog::TableDef;
use coordinator_files::{FileStore, StoreFile, TxCommitLog};
use coordinator_snapshot::SnapshotPin;
use coordinator_storage::{
    BackupInlineFile, BackupPayloadKind, BackupUnit, RestoreTableMode, TableBackupHandle,
    TableRestoreSession,
};
use coordinator_types::{Error, ErrorCode, Result, table_data_path};

use crate::constraints::{self, TableIndex};
use crate::format::{self, BASE_SIZE, INDEX_ENTRY_SIZE};
use crate::persistence::{FILE_NAME, GroupCommit, Persistence};
use crate::store::MemoryStoreRegistry;
use crate::version::Version;

/** Above this table size, stream `CMEMORY\0` in two passes so at most one encoded block is held in RAM. */
const SINGLE_PASS_LIMIT_BYTES: u64 = 8 * 1024 * 1024;

static NEXT_BACKUP_TMP: AtomicU64 = AtomicU64::new(1);

/** Explicit lifecycle state of [`MemoryStoreRestoreSession`]. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RestoreSessionState {
    Staging,
    Committed,
    Aborted,
}

/**
 * RAII handle pinning an immutable `MemoryStore` table [`Version`] for online backup.
 *
 * Dropping this handle immediately releases the `Arc<Version>` and [`SnapshotPin`] so old
 * blocks and retired tables can be reclaimed without waiting for other tables to finish.
 */
pub(crate) struct MemoryStoreBackupHandle {
    _snapshot_pin: SnapshotPin,
    table_id: u128,
    version: Arc<Version>,
    sequence: u64,
}

impl TableBackupHandle for MemoryStoreBackupHandle {
    fn payload_kind(&self) -> BackupPayloadKind {
        BackupPayloadKind::SnapshotStream
    }

    fn pinned_bytes(&self) -> u64 {
        self.version.bytes
    }

    fn units(&self) -> &[BackupUnit] {
        &[]
    }

    fn inline_files(&self) -> &[BackupInlineFile] {
        &[]
    }

    fn snapshot_sequence(&self) -> Option<u64> {
        Some(self.sequence)
    }

    fn write_snapshot_stream(&self, writer: &mut dyn Write) -> Result<u64> {
        let count = self.version.blocks.len() as u64;
        let index_bytes = count
            .checked_mul(INDEX_ENTRY_SIZE)
            .ok_or_else(|| Error::internal("Memory backup snapshot index overflow"))?;
        let base_data_offset = (BASE_SIZE as u64)
            .checked_add(index_bytes)
            .ok_or_else(|| Error::internal("Memory backup snapshot offset overflow"))?;

        if self.version.bytes <= SINGLE_PASS_LIMIT_BYTES {
            // Single-pass path for small/medium tables: encode each block once.
            let mut encoded_blocks = Vec::with_capacity(self.version.blocks.len());
            let mut index_buf = Vec::with_capacity(index_bytes as usize);
            let mut offset = base_data_offset;
            for block in self.version.blocks.iter() {
                let encoded = format::encode_block(block)?;
                let len = encoded.len() as u64;
                index_buf.extend_from_slice(&offset.to_le_bytes());
                index_buf.extend_from_slice(&len.to_le_bytes());
                offset = offset
                    .checked_add(len)
                    .ok_or_else(|| Error::internal("Memory backup snapshot size overflow"))?;
                encoded_blocks.push(encoded);
            }
            let header = format::base_header(
                self.table_id,
                offset,
                self.sequence,
                self.version.next_block,
                count,
            );
            write_all_io(writer, &header)?;
            write_all_io(writer, &index_buf)?;
            for encoded in &encoded_blocks {
                write_all_io(writer, encoded)?;
            }
            return Ok(offset);
        }

        // Bounded-memory two-pass path for large tables: hold at most one encoded block in RAM.
        let mut index_buf = Vec::with_capacity(index_bytes as usize);
        let mut offset = base_data_offset;
        for block in self.version.blocks.iter() {
            let encoded = format::encode_block(block)?;
            let len = encoded.len() as u64;
            index_buf.extend_from_slice(&offset.to_le_bytes());
            index_buf.extend_from_slice(&len.to_le_bytes());
            offset = offset
                .checked_add(len)
                .ok_or_else(|| Error::internal("Memory backup snapshot size overflow"))?;
        }
        let header = format::base_header(
            self.table_id,
            offset,
            self.sequence,
            self.version.next_block,
            count,
        );
        write_all_io(writer, &header)?;
        write_all_io(writer, &index_buf)?;
        for block in self.version.blocks.iter() {
            let encoded = format::encode_block(block)?;
            write_all_io(writer, &encoded)?;
        }
        Ok(offset)
    }
}

fn write_all_io(writer: &mut dyn Write, bytes: &[u8]) -> Result<()> {
    writer.write_all(bytes).map_err(|e| {
        if let Some(inner) = e.get_ref().and_then(|err| err.downcast_ref::<Error>()) {
            return inner.clone();
        }
        Error::io(format!(
            "failed to write Memory backup snapshot stream: {e}"
        ))
    })
}

/** Return whether `table` currently holds at least one committed live row. */
pub(crate) fn table_has_data(files: &dyn FileStore, table: &TableDef) -> Result<bool> {
    let store = files.caches().get::<MemoryStoreRegistry>();
    Ok(store
        .existing(table.storage.table_id)
        .is_some_and(|shared| shared.current().rows > 0))
}

/**
 * Pin an immutable snapshot of `table` at `snapshot_lsn` without blocking concurrent writers.
 *
 * # Errors
 *
 * - `UNSUPPORTED_FEATURE` if `partition_ids` is `Some`.
 * - `UNKNOWN_TABLE` if the table has already been dropped.
 */
pub(crate) fn pin_table_backup(
    files: &Arc<dyn FileStore>,
    table: &TableDef,
    snapshot_lsn: u64,
    partition_ids: Option<&[String]>,
) -> Result<Box<dyn TableBackupHandle>> {
    if partition_ids.is_some() {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "table engine {} does not support PARTITION backups",
                crate::ENGINE_NAME
            ),
        ));
    }

    let table_id = table.storage.table_id;
    let snapshot_pin = files.snapshots().pin();
    let store = files.caches().get::<MemoryStoreRegistry>();
    store.bind_tx_log(TxCommitLog::of(files.as_ref()));

    if let Some(shared) = store.existing(table_id)
        && shared.is_gone()
    {
        return Err(Error::new(
            ErrorCode::UnknownTable,
            format!("table {} was dropped before backup snapshot", table.name),
        ));
    }

    let (version, sequence) = match store.snapshot_at_lsn(table_id, snapshot_lsn) {
        Some(entry) => (entry.version, entry.physical_seq),
        None => (Arc::new(Version::default()), 0),
    };

    Ok(Box::new(MemoryStoreBackupHandle {
        _snapshot_pin: snapshot_pin,
        table_id,
        version,
        sequence,
    }))
}

/** Transactional staging session for restoring a `MemoryStore` table from a `CMEMORY\0` image. */
pub(crate) struct MemoryStoreRestoreSession {
    files: Arc<dyn FileStore>,
    table: TableDef,
    mode: RestoreTableMode,
    state: RestoreSessionState,
    stage_path: Option<String>,
}

/**
 * Open a transactional restore session for a `MemoryStore` table.
 *
 * # Errors
 *
 * Returns `UNSUPPORTED_FEATURE` if `partition_ids` is `Some`.
 */
pub(crate) fn restore_table_begin(
    files: &Arc<dyn FileStore>,
    table: &TableDef,
    mode: RestoreTableMode,
    partition_ids: Option<&[String]>,
) -> Result<Box<dyn TableRestoreSession>> {
    if partition_ids.is_some() {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "table engine {} does not support PARTITION restores",
                crate::ENGINE_NAME
            ),
        ));
    }
    let store = files.caches().get::<MemoryStoreRegistry>();
    store.bind_tx_log(TxCommitLog::of(files.as_ref()));

    Ok(Box::new(MemoryStoreRestoreSession {
        files: Arc::clone(files),
        table: table.clone(),
        mode,
        state: RestoreSessionState::Staging,
        stage_path: None,
    }))
}

impl MemoryStoreRestoreSession {
    fn ensure_staging(&self) -> Result<()> {
        if self.state != RestoreSessionState::Staging {
            return Err(Error::internal(
                "Memory restore session is no longer in staging state",
            ));
        }
        Ok(())
    }

    fn cleanup_stage(&mut self) {
        if let Some(path) = self.stage_path.take() {
            let _ = self.files.remove_file(&path);
        }
    }
}

impl Drop for MemoryStoreRestoreSession {
    fn drop(&mut self) {
        if self.state == RestoreSessionState::Staging {
            self.cleanup_stage();
            self.state = RestoreSessionState::Aborted;
        }
    }
}

impl TableRestoreSession for MemoryStoreRestoreSession {
    fn stage_file_path(&mut self, _unit_name: &str, _rel_path: &str) -> Result<String> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "MemoryStore table restores from a snapshot stream, not unit files",
        ))
    }

    fn try_copy_remote_blob(
        &mut self,
        _unit_name: &str,
        _rel_path: &str,
        _src_bucket_root: &str,
        _src_key: &str,
        _expected_size: u64,
        _crc32c: u32,
    ) -> Result<bool> {
        Ok(false)
    }

    fn finish_unit(&mut self, _unit_name: &str, _metadata_json: Option<&str>) -> Result<()> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "MemoryStore table restores from a snapshot stream, not unit files",
        ))
    }

    fn stage_inline_file(&mut self, _rel_path: &str, _bytes: &[u8]) -> Result<()> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "MemoryStore table does not accept inline files during restore",
        ))
    }

    fn snapshot_stage_path(&mut self) -> Result<String> {
        self.ensure_staging()?;
        if let Some(existing) = &self.stage_path {
            return Ok(existing.clone());
        }
        let dir = table_data_path(self.table.storage.table_id);
        self.files.create_dir(&dir)?;
        let serial = NEXT_BACKUP_TMP.fetch_add(1, Ordering::Relaxed);
        let path = format!("{dir}/memory.bin.backup_tmp_{serial}");
        self.stage_path = Some(path.clone());
        Ok(path)
    }

    fn commit(mut self: Box<Self>, sync: bool) -> Result<()> {
        self.ensure_staging()?;
        let table_id = self.table.storage.table_id;
        let store = self.files.caches().get::<MemoryStoreRegistry>();
        store.bind_tx_log(TxCommitLog::of(self.files.as_ref()));

        let (restored_version, base_commit, stage_path_opt) =
            if let Some(stage_path) = self.stage_path.clone() {
                let (version, base) =
                    decode_and_validate_snapshot(self.files.as_ref(), &stage_path, &self.table)?;
                (version, base.commit, Some(stage_path))
            } else {
                (Version::default(), 0, None)
            };

        let shared = store.table(table_id);
        shared.set_replication(
            table_id,
            coordinator_replication::ReplicationHookSlot::of(self.files.as_ref()),
        );
        constraints::register(self.files.as_ref(), &self.table, &shared);

        let files_ref = Arc::clone(&self.files);
        let table_def = self.table.clone();

        let result: Result<(Arc<Version>, Vec<crate::block::BlockRef>)> = match self.mode {
            RestoreTableMode::Create | RestoreTableMode::Replace => {
                let published = shared.replace_for_restore(
                    &self.table.name,
                    restored_version,
                    base_commit,
                    |candidate| validate_constraints(files_ref.as_ref(), &table_def, candidate),
                    |target_commit| {
                        if files_ref.durable() && table_def.storage.own_files {
                            let persistence = install_durable_base(
                                files_ref.as_ref(),
                                table_id,
                                stage_path_opt.as_deref(),
                                target_commit,
                                sync,
                            )?;
                            Ok(Some(persistence))
                        } else {
                            if let Some(stage) = stage_path_opt.as_deref() {
                                let _ = files_ref.remove_file(stage);
                            }
                            Ok(None)
                        }
                    },
                )?;
                // Remove stale cached HNSW/BM25 disk files from prior blocks before warming.
                remove_stale_search_index_files(self.files.as_ref(), table_id);
                let blocks: Vec<_> = published.blocks.iter().cloned().collect();
                Ok((published, blocks))
            }
            RestoreTableMode::Append => {
                let (added, published) = shared.append_for_restore(
                    &self.table.name,
                    &restored_version,
                    |candidate| validate_constraints(files_ref.as_ref(), &table_def, candidate),
                )?;
                if let Some(stage) = stage_path_opt.as_deref() {
                    let _ = self.files.remove_file(stage);
                }
                Ok((published, added))
            }
        };

        match result {
            Ok((published, blocks_to_warm)) => {
                self.stage_path = None;
                constraints::sync_version(self.files.as_ref(), table_id, &shared);
                shared.search_cache().retain_version(&published);
                if !self.table.skipping_indexes().is_empty() && !blocks_to_warm.is_empty() {
                    shared.search_cache().warm_blocks(
                        self.files.as_ref(),
                        &self.table,
                        &blocks_to_warm,
                    )?;
                }
                self.state = RestoreSessionState::Committed;
                Ok(())
            }
            Err(err) => {
                self.cleanup_stage();
                self.state = RestoreSessionState::Aborted;
                Err(err)
            }
        }
    }

    fn abort(mut self: Box<Self>) {
        if self.state == RestoreSessionState::Staging {
            self.cleanup_stage();
            self.state = RestoreSessionState::Aborted;
        }
    }
}

/**
 * Decode and validate a staged `CMEMORY\0` snapshot image, verifying header integrity,
 * block index bounds, monotonic block IDs, block decoding, and column type compatibility.
 */
fn decode_and_validate_snapshot(
    files: &dyn FileStore,
    stage_path: &str,
    table: &TableDef,
) -> Result<(Version, format::Base)> {
    let file = files.open(stage_path)?;
    let len = file.len()?;
    if len < BASE_SIZE as u64 {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Memory backup snapshot header is truncated",
        ));
    }
    let mut header = vec![0u8; BASE_SIZE];
    file.read_exact_at(&mut header, 0)?;
    let (_source_uuid, base) = format::read_base_any_uuid(&header).map_err(map_corrupt)?;
    if base.journal != len {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            format!(
                "Memory backup snapshot length mismatch: header records {} bytes, file has {} bytes",
                base.journal, len
            ),
        ));
    }

    let mut version = Version {
        next_block: base.next_block,
        ..Version::default()
    };
    let mut expected_offset = (BASE_SIZE as u64)
        .checked_add(
            base.blocks
                .checked_mul(INDEX_ENTRY_SIZE)
                .ok_or_else(|| Error::new(ErrorCode::BackupCorrupted, "snapshot index overflow"))?,
        )
        .ok_or_else(|| Error::new(ErrorCode::BackupCorrupted, "snapshot offset overflow"))?;

    let mut previous_id = 0u64;
    let mut index_pos = 0u64;
    while index_pos < base.blocks {
        let count = (base.blocks - index_pos).min(4096);
        let chunk_bytes = usize::try_from(count * INDEX_ENTRY_SIZE)
            .map_err(|_| Error::new(ErrorCode::BackupCorrupted, "snapshot index too large"))?;
        let mut raw_index = vec![0u8; chunk_bytes];
        file.read_exact_at(
            &mut raw_index,
            BASE_SIZE as u64 + index_pos * INDEX_ENTRY_SIZE,
        )?;
        let (entries, trailing) = raw_index.as_chunks::<{ INDEX_ENTRY_SIZE as usize }>();
        if !trailing.is_empty() {
            return Err(Error::new(
                ErrorCode::BackupCorrupted,
                "Memory backup snapshot index has a partial entry",
            ));
        }
        for entry in entries {
            let offset = u64::from_le_bytes(entry[..8].try_into().unwrap_or_default());
            let block_len = u64::from_le_bytes(entry[8..16].try_into().unwrap_or_default());
            let end = offset.checked_add(block_len).ok_or_else(|| {
                Error::new(ErrorCode::BackupCorrupted, "snapshot block range overflow")
            })?;
            if offset != expected_offset || block_len == 0 || end > base.journal {
                return Err(Error::new(
                    ErrorCode::BackupCorrupted,
                    "Memory backup snapshot block index is invalid",
                ));
            }
            expected_offset = end;

            let size = usize::try_from(block_len).map_err(|_| {
                Error::new(ErrorCode::BackupCorrupted, "snapshot block is too large")
            })?;
            let mut encoded = vec![0u8; size];
            file.read_exact_at(&mut encoded, offset)?;
            let block = format::decode_block(&encoded).map_err(map_corrupt)?;
            if block.id() <= previous_id || block.id() >= base.next_block {
                return Err(Error::new(
                    ErrorCode::BackupCorrupted,
                    "Memory backup snapshot block IDs are out of order",
                ));
            }
            previous_id = block.id();
            validate_block_schema_compat(table, &block)?;
            version.blocks.push(block);
        }
        index_pos += count;
    }
    if expected_offset != base.journal {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Memory backup snapshot index does not cover its payload",
        ));
    }
    version.recount().map_err(map_corrupt)?;
    Ok((version, base))
}

fn validate_block_schema_compat(table: &TableDef, block: &crate::block::BlockRef) -> Result<()> {
    for (name, ty) in block
        .block
        .schema
        .names
        .iter()
        .zip(&block.block.schema.types)
    {
        if let Some(target_col) = table.columns.iter().find(|c| &c.name == name)
            && &target_col.data_type != ty
            && coordinator_types::Caster::new(
                ty,
                &target_col.data_type,
                coordinator_types::CastMode::Cast,
            )
            .is_err()
        {
            return Err(Error::new(
                ErrorCode::BackupSchemaMismatch,
                format!(
                    "backup column '{name}' has type {ty}, but target table {} expects {}",
                    table.name, target_col.data_type
                ),
            ));
        }
    }
    Ok(())
}

fn map_corrupt(err: Error) -> Error {
    match err.error_code() {
        ErrorCode::FormatError | ErrorCode::ChecksumDoesntMatch | ErrorCode::CannotDecompress => {
            Error::new(
                ErrorCode::BackupCorrupted,
                format!("corrupt Memory backup snapshot: {}", err.message()),
            )
        }
        _ => err,
    }
}

/**
 * Enforce all `UNIQUE` and `FOREIGN KEY` constraints involving `table` against `candidate`
 * before the restored version becomes durable or visible.
 */
fn validate_constraints(
    files: &dyn FileStore,
    table: &TableDef,
    candidate: &Version,
) -> Result<()> {
    let table_id = table.storage.table_id;
    let manager = constraints::manager(files);
    let has_local =
        !table.constraints.uniques.is_empty() || !table.constraints.foreign_keys.is_empty();
    let is_related = manager.related(table_id);
    if !has_local && !is_related {
        return Ok(());
    }

    let candidate_index = TableIndex::build(table, candidate)?;
    if table.constraints.foreign_keys.is_empty() && !is_related {
        return Ok(());
    }

    let mut defs = manager.defs_snapshot();
    defs.insert(table_id, table.clone());

    // Collect only the tables directly coupled to `table_id` via foreign keys (parents & children).
    let mut relevant_ids = vec![table_id];
    for fk in &table.constraints.foreign_keys {
        if let Some(parent_id) = fk.parent_uuid
            && !relevant_ids.contains(&parent_id)
        {
            relevant_ids.push(parent_id);
        }
    }
    for (&other_id, other_def) in &defs {
        if other_def
            .constraints
            .foreign_keys
            .iter()
            .any(|fk| fk.parent_uuid == Some(table_id))
            && !relevant_ids.contains(&other_id)
        {
            relevant_ids.push(other_id);
        }
    }

    let store = files.caches().get::<MemoryStoreRegistry>();
    let mut relevant_defs = BTreeMap::new();
    let mut indexes = BTreeMap::new();
    for id in relevant_ids {
        let Some(def) = defs.get(&id).cloned() else {
            continue;
        };
        let index = if id == table_id {
            Arc::clone(&candidate_index)
        } else if let Some(cached) = manager.cached_index(id) {
            cached
        } else {
            let ver = store
                .existing(id)
                .map(|t| t.current())
                .unwrap_or_else(|| Arc::new(Version::default()));
            TableIndex::build(&def, &ver)?
        };
        relevant_defs.insert(id, def);
        indexes.insert(id, index);
    }

    // Only validate foreign keys declared by the restored table itself or targeting it.
    // Unrelated foreign keys on neighboring parents/children (e.g. `parent -> grandparent`
    // or `child -> other_parent`) are unaffected by restoring `table_id`, and their remote
    // parent tables are intentionally absent from `relevant_defs`.
    validate_table_foreign_keys(table_id, &relevant_defs, &indexes)
}

/**
 * Validate every foreign-key edge touching `table_id` (outgoing FKs declared on `table_id`
 * and incoming FKs from children referencing `table_id`) against `defs` and `indexes`.
 *
 * # Errors
 *
 * * `FORMAT_ERROR` - an FK has no bound parent UUID or the parent lacks a matching `UNIQUE` key.
 * * `UNKNOWN_TABLE` - a referenced parent table is missing from `defs`.
 * * `FOREIGN_KEY_VIOLATION` - a child row references a key absent from its parent's `UNIQUE` index.
 */
fn validate_table_foreign_keys(
    table_id: u128,
    defs: &BTreeMap<u128, TableDef>,
    indexes: &BTreeMap<u128, Arc<TableIndex>>,
) -> Result<()> {
    for (&uuid, child) in defs {
        for (foreign_position, foreign) in child.constraints.foreign_keys.iter().enumerate() {
            if uuid != table_id && foreign.parent_uuid != Some(table_id) {
                continue;
            }
            let Some(parent_uuid) = foreign.parent_uuid else {
                return Err(Error::format("FOREIGN KEY has no bound parent"));
            };
            let parent = defs.get(&parent_uuid).ok_or_else(|| {
                Error::new(ErrorCode::UnknownTable, "parent table is unavailable")
            })?;
            let unique_position = parent
                .constraints
                .uniques
                .iter()
                .position(|unique| {
                    unique.columns.len() == foreign.parent_columns.len()
                        && unique.columns.iter().zip(&foreign.parent_columns).all(
                            |(&position, name)| {
                                parent.columns[position].name.eq_ignore_ascii_case(name)
                            },
                        )
                })
                .ok_or_else(|| Error::format("parent UNIQUE constraint is unavailable"))?;
            for key in indexes[&uuid].foreign[foreign_position].keys() {
                if !indexes[&parent_uuid].unique[unique_position].contains_key(key) {
                    return Err(Error::new(
                        ErrorCode::ForeignKeyViolation,
                        format!("FOREIGN KEY constraint on table {} is violated", child.name),
                    ));
                }
            }
        }
    }
    Ok(())
}

/**
 * Rewrite the staged snapshot's 64-byte header with `(table_id, target_commit)`, sync, and
 * atomically rename it onto `memory.bin`, returning a live [`Persistence`] handle.
 */
fn install_durable_base(
    files: &dyn FileStore,
    table_id: u128,
    stage_path: Option<&str>,
    target_commit: u64,
    sync: bool,
) -> Result<Persistence> {
    let dir = table_data_path(table_id);
    files.create_dir(&dir)?;
    let live_path = format!("{dir}/{FILE_NAME}");

    let (work_path, base_journal) = if let Some(stage) = stage_path {
        let file = files.open(stage)?;
        let mut header = vec![0u8; BASE_SIZE];
        file.read_exact_at(&mut header, 0)?;
        let (embedded_id, base) = format::read_base_any_uuid(&header).map_err(map_corrupt)?;
        if embedded_id != table_id || base.commit != target_commit {
            let rewritten = format::base_header(
                table_id,
                base.journal,
                target_commit,
                base.next_block,
                base.blocks,
            );
            file.write_all_at(&rewritten, 0)?;
        }
        if sync {
            file.sync()?;
        }
        (stage.to_owned(), base.journal)
    } else {
        let serial = NEXT_BACKUP_TMP.fetch_add(1, Ordering::Relaxed);
        let tmp = format!("{dir}/memory.bin.backup_empty_{serial}");
        let header = format::base_header(table_id, BASE_SIZE as u64, target_commit, 1, 0);
        let file = files.create(&tmp)?;
        file.write_all_at(&header, 0)?;
        if sync {
            file.sync()?;
        }
        (tmp, BASE_SIZE as u64)
    };

    files.rename(&work_path, &live_path)?;
    if sync {
        files.sync_dir(&dir)?;
    }

    let file: Box<dyn StoreFile> = files.open(&live_path)?;
    Ok(Persistence::recovered(
        file,
        live_path,
        base_journal,
        base_journal,
        target_commit,
        files.caches().get::<GroupCommit>(),
    ))
}

fn remove_stale_search_index_files(files: &dyn FileStore, table_id: u128) {
    let dir = table_data_path(table_id);
    let Ok(entries) = files.list(&dir) else {
        return;
    };
    for name in entries {
        if (name.starts_with("mem-vec-") && name.ends_with(".cvi"))
            || (name.starts_with("mem-txt-") && name.ends_with(".cti"))
        {
            let _ = files.remove_file(&format!("{dir}/{name}"));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use coordinator_catalog::{ForeignKeyDef, TableDef, UniqueDef};
    use coordinator_files::{DiskFiles, FileStore, MemFiles, TxCommitLog};
    use coordinator_sql::{QualifiedName, ReferentialAction};
    use coordinator_storage::{
        BackupPayloadKind, EngineState, ReadCtx, RestoreTableMode, ScanRequest, StorageEngine,
        TextScan, VectorScan, WriteCtx,
    };
    use coordinator_types::{DataType, ErrorCode, Row, Value};

    use crate::MemoryStoreEngine;

    struct TestInference;
    impl coordinator_catalog::ColumnTypeInference for TestInference {
        fn expression_type(
            &self,
            table: &TableDef,
            _untyped: &[usize],
            expr: coordinator_catalog::ColumnExpression<'_>,
        ) -> coordinator_types::Result<Option<DataType>> {
            let inner = match expr {
                coordinator_catalog::ColumnExpression::Default(e)
                | coordinator_catalog::ColumnExpression::Generated(e)
                | coordinator_catalog::ColumnExpression::IndexKey(e) => e,
            };
            if let coordinator_sql::Expr::Column { name, .. } = inner {
                Ok(table
                    .columns
                    .iter()
                    .find(|c| c.name == *name)
                    .map(|c| c.data_type.clone()))
            } else {
                Ok(None)
            }
        }
        fn default_value(
            &self,
            _table: &TableDef,
            _expr: &coordinator_sql::Expr,
            _ty: &DataType,
        ) -> coordinator_types::Result<Option<Value>> {
            Ok(None)
        }
        fn check_aggregate_states(&self, _ty: &DataType) -> coordinator_types::Result<()> {
            Ok(())
        }
    }

    fn parse_table_def(table_id: u128, sql: &str) -> TableDef {
        let coordinator_sql::Statement::CreateTable(stmt) =
            &coordinator_sql::parse(sql).unwrap().statements[0]
        else {
            unreachable!()
        };
        let mut def = coordinator_catalog::table_def_from_ast(stmt, Some(&TestInference)).unwrap();
        def.storage.table_id = table_id;
        def.storage.own_files = true;
        def
    }

    fn make_table_def(table_id: u128, name: &str) -> TableDef {
        parse_table_def(
            table_id,
            &format!("CREATE TABLE {name} (id Int64, label String) ENGINE = MemoryStore"),
        )
    }

    fn insert_rows(
        engine: &MemoryStoreEngine,
        files: &Arc<dyn FileStore>,
        def: &TableDef,
        rows: Vec<Row>,
    ) {
        let state = EngineState::new(Arc::clone(files));
        let table = engine.open_table(&state, def, &[]).unwrap();
        let read_ctx = ReadCtx::new(files);
        for row in rows {
            table.append(read_ctx, row).unwrap();
        }
        let mut write_ctx = WriteCtx::new(files);
        table.prepare_statement(&mut write_ctx).unwrap();
        table.finish_statement(&mut write_ctx).unwrap();
    }

    fn scan_all(
        engine: &MemoryStoreEngine,
        files: &Arc<dyn FileStore>,
        def: &TableDef,
    ) -> Vec<Row> {
        let state = EngineState::new(Arc::clone(files));
        let table = engine.open_table(&state, def, &[]).unwrap();
        let cols: Vec<usize> = (0..def.columns.len()).collect();
        let mut cursor = table
            .scan(
                ReadCtx::new(files),
                &ScanRequest {
                    columns: Some(&cols),
                    ..ScanRequest::default()
                },
            )
            .unwrap();
        let mut out = Vec::new();
        while let Some(row) = cursor.next_row().unwrap() {
            out.push(row);
        }
        out.sort_by_key(|r| match &r[0] {
            Value::Int64(id) => *id,
            _ => 0,
        });
        out
    }

    #[test]
    fn backup_stream_and_restore_across_uuids_and_concurrent_writes() {
        let dir = std::env::temp_dir().join(format!(
            "cdb_mem_backup_test_{}_{}",
            std::process::id(),
            super::NEXT_BACKUP_TMP.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let files: Arc<dyn FileStore> = Arc::new(DiskFiles::new(&dir));
        let engine = MemoryStoreEngine::new();
        let src_def = make_table_def(11, "mem_src");
        let dst_def = make_table_def(22, "mem_dst");

        files
            .create_dir(&coordinator_types::table_data_path(
                src_def.storage.table_id,
            ))
            .unwrap();
        files
            .create_dir(&coordinator_types::table_data_path(
                dst_def.storage.table_id,
            ))
            .unwrap();
        engine
            .create_table(&mut WriteCtx::new(&files), &src_def)
            .unwrap();
        engine
            .create_table(&mut WriteCtx::new(&files), &dst_def)
            .unwrap();

        assert!(engine.supports_online_backup());
        assert!(!engine.backup_supports_partitions());
        assert!(
            !engine
                .backup_table_has_data(files.as_ref(), &src_def)
                .unwrap()
        );

        insert_rows(
            &engine,
            &files,
            &src_def,
            vec![
                vec![Value::Int64(1), Value::string("one")],
                vec![Value::Int64(2), Value::string("two")],
            ],
        );
        assert!(
            engine
                .backup_table_has_data(files.as_ref(), &src_def)
                .unwrap()
        );

        // Pin LSN before a concurrent write arrives.
        let lsn_guard = TxCommitLog::of(files.as_ref()).pin_snapshot();
        let snapshot_lsn = lsn_guard.lsn();

        // Concurrent write occurs AFTER snapshot_lsn was taken.
        insert_rows(
            &engine,
            &files,
            &src_def,
            vec![vec![Value::Int64(3), Value::string("three_after_pin")]],
        );

        let handle = engine
            .pin_table_backup(&files, &src_def, snapshot_lsn, None)
            .unwrap();
        drop(lsn_guard);

        assert_eq!(handle.payload_kind(), BackupPayloadKind::SnapshotStream);
        assert!(handle.pinned_bytes() > 0);
        assert!(handle.snapshot_sequence().is_some());

        // Concurrent write while streaming the snapshot MUST NOT block or leak into the image.
        insert_rows(
            &engine,
            &files,
            &src_def,
            vec![vec![Value::Int64(4), Value::string("four_during_stream")]],
        );

        let mut bytes = Vec::new();
        let written = handle.write_snapshot_stream(&mut bytes).unwrap();
        assert_eq!(written as usize, bytes.len());
        drop(handle);

        // Restore into a DIFFERENT UUID table (cross-UUID restore).
        let mut session = engine
            .restore_table_begin(&files, &dst_def, RestoreTableMode::Create, None)
            .unwrap();
        let stage = session.snapshot_stage_path().unwrap();
        files
            .create(&stage)
            .unwrap()
            .write_all_at(&bytes, 0)
            .unwrap();
        session.commit(true).unwrap();

        let restored = scan_all(&engine, &files, &dst_def);
        assert_eq!(restored.len(), 2);
        assert_eq!(restored[0], vec![Value::Int64(1), Value::string("one")]);
        assert_eq!(restored[1], vec![Value::Int64(2), Value::string("two")]);

        // Verify durable recovery on a fresh DiskFiles instance reloads the restored table cleanly!
        let files2: Arc<dyn FileStore> = Arc::new(DiskFiles::new(&dir));
        engine
            .recover(ReadCtx::new(&files2), &[&src_def, &dst_def])
            .unwrap();
        let recovered = scan_all(&engine, &files2, &dst_def);
        assert_eq!(recovered, restored);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn restore_enforces_unique_and_foreign_key_constraints() {
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = MemoryStoreEngine::new();

        let mut parent_def = make_table_def(100, "parents");
        parent_def.constraints.uniques.push(UniqueDef {
            name: Some("pk_parents".to_owned()),
            columns: vec![0],
        });

        let mut child_def = parse_table_def(
            101,
            "CREATE TABLE children (id Int64, parent_id Int64) ENGINE = MemoryStore",
        );
        child_def.constraints.uniques.push(UniqueDef {
            name: Some("pk_children".to_owned()),
            columns: vec![0],
        });
        child_def.constraints.foreign_keys.push(ForeignKeyDef {
            name: Some("fk_parent".to_owned()),
            columns: vec![1],
            parent: QualifiedName {
                schema: None,
                name: "parents".to_owned(),
            },
            parent_uuid: Some(100),
            parent_columns: vec!["id".to_owned()],
            on_delete: ReferentialAction::Restrict,
            on_update: ReferentialAction::Restrict,
        });

        engine
            .create_table(&mut WriteCtx::new(&files), &parent_def)
            .unwrap();
        engine
            .create_table(&mut WriteCtx::new(&files), &child_def)
            .unwrap();

        insert_rows(
            &engine,
            &files,
            &parent_def,
            vec![vec![Value::Int64(10), Value::string("p10")]],
        );
        insert_rows(
            &engine,
            &files,
            &child_def,
            vec![vec![Value::Int64(1), Value::Int64(10)]],
        );

        let child_handle = engine
            .pin_table_backup(&files, &child_def, u64::MAX, None)
            .unwrap();
        let mut child_snap = Vec::new();
        child_handle.write_snapshot_stream(&mut child_snap).unwrap();

        // Appending the same child snapshot violates UNIQUE on `children.id`!
        let mut dup_session = engine
            .restore_table_begin(&files, &child_def, RestoreTableMode::Append, None)
            .unwrap();
        let stage = dup_session.snapshot_stage_path().unwrap();
        files
            .create(&stage)
            .unwrap()
            .write_all_at(&child_snap, 0)
            .unwrap();
        let err = dup_session.commit(false).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::UniqueViolation);

        // Replacing parent with an empty snapshot violates FK referenced by `children`!
        let empty_parent_session = engine
            .restore_table_begin(&files, &parent_def, RestoreTableMode::Replace, None)
            .unwrap();
        let fk_err = empty_parent_session.commit(false).unwrap_err();
        assert_eq!(fk_err.error_code(), ErrorCode::ForeignKeyViolation);

        // Live tables remain untouched after rejected restores.
        assert_eq!(scan_all(&engine, &files, &parent_def).len(), 1);
        assert_eq!(scan_all(&engine, &files, &child_def).len(), 1);
    }

    #[test]
    fn restore_succeeds_across_fk_chain_and_multi_parent_child() {
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = MemoryStoreEngine::new();

        // Schema combines both patterns:
        //   grandparent(id) <- parent(id, gp_id) <- child(id, parent_id, other_id) -> other_parent(id)
        let mut gp_def = make_table_def(300, "grandparent");
        gp_def.constraints.uniques.push(UniqueDef {
            name: Some("pk_gp".to_owned()),
            columns: vec![0],
        });

        let mut other_parent_def = make_table_def(301, "other_parent");
        other_parent_def.constraints.uniques.push(UniqueDef {
            name: Some("pk_other".to_owned()),
            columns: vec![0],
        });

        let mut parent_def = parse_table_def(
            302,
            "CREATE TABLE parent (id Int64, gp_id Int64) ENGINE = MemoryStore",
        );
        parent_def.constraints.uniques.push(UniqueDef {
            name: Some("pk_parent".to_owned()),
            columns: vec![0],
        });
        parent_def.constraints.foreign_keys.push(ForeignKeyDef {
            name: Some("fk_gp".to_owned()),
            columns: vec![1],
            parent: QualifiedName {
                schema: None,
                name: "grandparent".to_owned(),
            },
            parent_uuid: Some(300),
            parent_columns: vec!["id".to_owned()],
            on_delete: ReferentialAction::Restrict,
            on_update: ReferentialAction::Restrict,
        });

        let mut child_def = parse_table_def(
            303,
            "CREATE TABLE child (id Int64, parent_id Int64, other_id Int64) ENGINE = MemoryStore",
        );
        child_def.constraints.uniques.push(UniqueDef {
            name: Some("pk_child".to_owned()),
            columns: vec![0],
        });
        child_def.constraints.foreign_keys.push(ForeignKeyDef {
            name: Some("fk_parent".to_owned()),
            columns: vec![1],
            parent: QualifiedName {
                schema: None,
                name: "parent".to_owned(),
            },
            parent_uuid: Some(302),
            parent_columns: vec!["id".to_owned()],
            on_delete: ReferentialAction::Restrict,
            on_update: ReferentialAction::Restrict,
        });
        child_def.constraints.foreign_keys.push(ForeignKeyDef {
            name: Some("fk_other".to_owned()),
            columns: vec![2],
            parent: QualifiedName {
                schema: None,
                name: "other_parent".to_owned(),
            },
            parent_uuid: Some(301),
            parent_columns: vec!["id".to_owned()],
            on_delete: ReferentialAction::Restrict,
            on_update: ReferentialAction::Restrict,
        });

        for def in [&gp_def, &other_parent_def, &parent_def, &child_def] {
            engine
                .create_table(&mut WriteCtx::new(&files), def)
                .unwrap();
        }
        insert_rows(
            &engine,
            &files,
            &gp_def,
            vec![vec![Value::Int64(1), Value::string("gp1")]],
        );
        insert_rows(
            &engine,
            &files,
            &other_parent_def,
            vec![vec![Value::Int64(100), Value::string("op100")]],
        );
        insert_rows(
            &engine,
            &files,
            &parent_def,
            vec![vec![Value::Int64(10), Value::Int64(1)]],
        );
        insert_rows(
            &engine,
            &files,
            &child_def,
            vec![vec![
                Value::Int64(1000),
                Value::Int64(10),
                Value::Int64(100),
            ]],
        );

        let snap_of = |def: &TableDef| {
            let handle = engine
                .pin_table_backup(&files, def, u64::MAX, None)
                .unwrap();
            let mut bytes = Vec::new();
            handle.write_snapshot_stream(&mut bytes).unwrap();
            bytes
        };

        // 1. Restoring `child` in a 3-table FK chain must succeed without requiring `grandparent`.
        let child_snap = snap_of(&child_def);
        let mut child_session = engine
            .restore_table_begin(&files, &child_def, RestoreTableMode::Replace, None)
            .unwrap();
        let stage = child_session.snapshot_stage_path().unwrap();
        files
            .create(&stage)
            .unwrap()
            .write_all_at(&child_snap, 0)
            .unwrap();
        child_session.commit(false).unwrap();
        assert_eq!(scan_all(&engine, &files, &child_def).len(), 1);

        // 2. Restoring `parent` when `child` also references `other_parent` must succeed.
        let parent_snap = snap_of(&parent_def);
        let mut parent_session = engine
            .restore_table_begin(&files, &parent_def, RestoreTableMode::Replace, None)
            .unwrap();
        let stage = parent_session.snapshot_stage_path().unwrap();
        files
            .create(&stage)
            .unwrap()
            .write_all_at(&parent_snap, 0)
            .unwrap();
        parent_session.commit(false).unwrap();
        assert_eq!(scan_all(&engine, &files, &parent_def).len(), 1);

        // 3. Replacing `parent` with an empty snapshot must still reject with ForeignKeyViolation.
        let empty_parent_session = engine
            .restore_table_begin(&files, &parent_def, RestoreTableMode::Replace, None)
            .unwrap();
        let err = empty_parent_session.commit(false).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ForeignKeyViolation);
    }

    #[test]
    fn restore_rebuilds_ram_vector_and_bm25_indexes() {
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = MemoryStoreEngine::new();

        let make_search_def = |id: u128, name: &str| {
            let mut def = parse_table_def(
                id,
                &format!(
                    "CREATE TABLE {name} (\
                        id Int64, \
                        body String, \
                        vec Array(Float32), \
                        INDEX idx_vec vec TYPE vector_similarity('hnsw', 'cosine_distance', 2), \
                        INDEX idx_txt body TYPE full_text('simple')\
                    ) ENGINE = MemoryStore"
                ),
            );
            // Give each table distinct skipping index IDs to verify cross-table restore.
            def.storage.skipping_indexes[0].id = id * 10 + 1;
            def.storage.skipping_indexes[1].id = id * 10 + 2;
            def
        };

        let src_def = make_search_def(200, "search_src");
        let dst_def = make_search_def(201, "search_dst");
        files
            .create_dir(&coordinator_types::table_data_path(
                src_def.storage.table_id,
            ))
            .unwrap();
        files
            .create_dir(&coordinator_types::table_data_path(
                dst_def.storage.table_id,
            ))
            .unwrap();
        engine
            .create_table(&mut WriteCtx::new(&files), &src_def)
            .unwrap();
        engine
            .create_table(&mut WriteCtx::new(&files), &dst_def)
            .unwrap();

        insert_rows(
            &engine,
            &files,
            &src_def,
            vec![
                vec![
                    Value::Int64(1),
                    Value::string("rust database engine"),
                    Value::Array(vec![Value::Float64(1.0), Value::Float64(0.0)].into()),
                ],
                vec![
                    Value::Int64(2),
                    Value::string("banana smoothie recipe"),
                    Value::Array(vec![Value::Float64(0.0), Value::Float64(1.0)].into()),
                ],
            ],
        );

        let handle = engine
            .pin_table_backup(&files, &src_def, u64::MAX, None)
            .unwrap();
        let mut snap = Vec::new();
        handle.write_snapshot_stream(&mut snap).unwrap();

        let mut session = engine
            .restore_table_begin(&files, &dst_def, RestoreTableMode::Create, None)
            .unwrap();
        let stage = session.snapshot_stage_path().unwrap();
        files
            .create(&stage)
            .unwrap()
            .write_all_at(&snap, 0)
            .unwrap();
        session.commit(false).unwrap();

        // Run BOTH vector HNSW and BM25 full-text scans on the restored table!
        let state = EngineState::new(Arc::clone(&files));
        let table = engine.open_table(&state, &dst_def, &[]).unwrap();
        let query_vec = Value::Array(vec![Value::Float64(1.0), Value::Float64(0.0)].into());
        let query_ty = DataType::Array(Arc::new(DataType::Float32));
        let cols = [0usize];

        let vec_morsels = table
            .parallel_vector_scan(
                ReadCtx::new(&files),
                &ScanRequest {
                    columns: Some(&cols),
                    vector: Some(VectorScan {
                        index: dst_def.skipping_indexes()[0].id,
                        reference: &query_vec,
                        reference_type: &query_ty,
                        candidates: 1,
                        expansion_search: 32,
                        exact: false,
                    }),
                    ..ScanRequest::default()
                },
                1024,
            )
            .unwrap()
            .expect("vector search must be supported on restored MemoryStore table");
        assert!(vec_morsels.len() >= 1);

        let txt_morsels = table
            .parallel_vector_scan(
                ReadCtx::new(&files),
                &ScanRequest {
                    columns: Some(&cols),
                    text: Some(TextScan {
                        index: dst_def.skipping_indexes()[1].id,
                        query: "database",
                        candidates: 5,
                        global_stats: None,
                    }),
                    ..ScanRequest::default()
                },
                1024,
            )
            .unwrap()
            .expect("BM25 search must be supported on restored MemoryStore table");
        assert!(txt_morsels.len() >= 1);

        // Partition filtering must be rejected cleanly with UNSUPPORTED_FEATURE.
        let part_err = engine
            .pin_table_backup(&files, &src_def, u64::MAX, Some(&["all".to_owned()]))
            .err()
            .unwrap();
        assert_eq!(part_err.error_code(), ErrorCode::UnsupportedFeature);
    }
}
