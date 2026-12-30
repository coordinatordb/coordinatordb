/*!
 * Online SQL backup and restore implementation for `ColumnStore`.
 *
 * - Backup pins a table's [`PartVersion`] at `snapshot_lsn` together with a [`SnapshotPin`]
 *   and per-part [`PartLease`]s, enumerating raw immutable part files (column streams, marks,
 *   metadata, skipping/vector/text indexes, projections, delete masks, patches) with zero
 *   decompression plus optional [`RemoteBlobRef`](coordinator_files::RemoteBlobRef) pointers
 *   for same-bucket server-side copies. Dropping [`ColumnStoreBackupHandle`] immediately
 *   releases that table's pins.
 * - Restore stages incoming part files into isolated `tmp_insert_*` directories under the
 *   table's UUID directory, validates every part's metadata and file lengths, adapts disk names
 *   and skipping/projection index UUIDs when restoring into renamed tables, and publishes all
 *   parts atomically via [`PartSet::publish_backup_restore`].
 */

use std::collections::HashMap;
use std::io::Write;
use std::sync::Arc;

use coordinator_blocks::{Method, read_block, write_block};
use coordinator_catalog::TableDef;
use coordinator_files::FileStore;
use coordinator_snapshot::SnapshotPin;
use coordinator_storage::{
    BackupFileItem, BackupInlineFile, BackupPayloadKind, BackupUnit, RestoreTableMode,
    TableBackupHandle, TableRestoreSession,
};
use coordinator_types::{Error, ErrorCode, Result};

use crate::part::meta::{IndexMeta, PartMeta};
use crate::part::{META_FILE, PartName, part_dir, table_dir};
use crate::parts::{PartEntry, PartLease, PartSets, PartVersion, next_tmp, validate_part_dir};
use crate::replication;

/** Explicit lifecycle state of [`ColumnStoreRestoreSession`]. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RestoreSessionState {
    Staging,
    Committed,
    Aborted,
}

/**
 * RAII handle holding a `ColumnStore` table's pinned snapshot for online backup.
 *
 * Dropping this handle immediately releases the table's [`SnapshotPin`], [`PartVersion`],
 * and [`PartLease`]s so background merges and outdated-part cleanup can reclaim space while
 * other tables finish copying.
 */
pub(crate) struct ColumnStoreBackupHandle {
    _snapshot_pin: SnapshotPin,
    _version: Arc<PartVersion>,
    _leases: Vec<PartLease>,
    units: Vec<BackupUnit>,
    pinned_bytes: u64,
}

impl TableBackupHandle for ColumnStoreBackupHandle {
    fn payload_kind(&self) -> BackupPayloadKind {
        BackupPayloadKind::Units
    }

    fn pinned_bytes(&self) -> u64 {
        self.pinned_bytes
    }

    fn units(&self) -> &[BackupUnit] {
        &self.units
    }

    fn inline_files(&self) -> &[BackupInlineFile] {
        &[]
    }

    fn write_snapshot_stream(&self, _writer: &mut dyn Write) -> Result<u64> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "unit-based table engine does not export a snapshot stream",
        ))
    }
}

/**
 * Check whether `table` currently holds any live committed rows without scanning payloads.
 *
 * # Errors
 *
 * Returns `IO_ERROR` or `FORMAT_ERROR` if part directory metadata cannot be loaded.
 */
pub(crate) fn table_has_data(files: &dyn FileStore, table: &TableDef) -> Result<bool> {
    let table_id = table.storage.table_id;
    let set = files.caches().get::<PartSets>().get(table_id);
    if set.is_gone() || !files.exists(&table_dir(table_id))? {
        return Ok(false);
    }
    let active = set.active(files)?;
    Ok(active.iter().any(|part| !part.is_empty()))
}

/**
 * Pin a consistent point-in-time snapshot of `table` at `snapshot_lsn` for online backup.
 *
 * When `partition_ids` is `Some`, only active parts whose canonical partition ID or formatted
 * partition value matches one of the requested entries are included.
 *
 * # Errors
 *
 * - `UNKNOWN_TABLE` if the table has been dropped.
 * - `IO_ERROR` / `FORMAT_ERROR` if part metadata or file listings cannot be inspected.
 */
pub(crate) fn pin_table_backup(
    files: &Arc<dyn FileStore>,
    table: &TableDef,
    snapshot_lsn: u64,
    partition_ids: Option<&[String]>,
) -> Result<Box<dyn TableBackupHandle>> {
    let table_id = table.storage.table_id;
    let snapshot_pin = files.snapshots().pin();
    let set = files.caches().get::<PartSets>().get(table_id);
    let (version, leases) = set.active_at_lsn(files.as_ref(), &table.name, snapshot_lsn)?;

    let mut units = Vec::new();
    let mut pinned_bytes = 0u64;

    for part in version.iter() {
        if let Some(filter) = partition_ids {
            let matched = filter.iter().any(|wanted| {
                wanted == part.name.partition.as_str()
                    || wanted == part.partition.partition_value.as_ref()
            });
            if !matched {
                continue;
            }
        }

        let unit_name = part.name.to_string();
        let listed = replication::list_part_files(files.as_ref(), table_id, &unit_name)?;
        let mut items = Vec::with_capacity(listed.len());
        for (rel_path, size) in listed {
            let virtual_path = replication::part_file_path(table_id, &unit_name, &rel_path);
            let remote_blob = files.remote_blob_ref(&virtual_path)?;
            pinned_bytes = pinned_bytes.saturating_add(size);
            items.push(BackupFileItem {
                rel_path,
                virtual_path,
                size,
                remote_blob,
            });
        }

        units.push(BackupUnit {
            name: unit_name,
            partition_id: Some(part.name.partition.as_str().to_owned()),
            files: items,
            metadata_json: None,
        });
    }

    Ok(Box::new(ColumnStoreBackupHandle {
        _snapshot_pin: snapshot_pin,
        _version: version,
        _leases: leases,
        units,
        pinned_bytes,
    }))
}

struct StagedUnit {
    tmp_dir: String,
    part_name: PartName,
    validated: Option<PartEntry>,
}

/**
 * Transactional staging session for restoring `ColumnStore` parts into a table.
 *
 * Every incoming part is staged inside a `tmp_insert_<partition>_<serial>_<serial>_0`
 * directory so both [`PartSet`](crate::parts::PartSet) startup recovery and
 * [`PendingInsert`](crate::insert_intent::PendingInsert) intent recovery handle crashes cleanly.
 */
pub(crate) struct ColumnStoreRestoreSession {
    files: Arc<dyn FileStore>,
    table: TableDef,
    mode: RestoreTableMode,
    partition_ids: Option<Vec<String>>,
    state: RestoreSessionState,
    staged: HashMap<String, StagedUnit>,
    unit_order: Vec<String>,
}

/**
 * Open a transactional restore session for `table`.
 *
 * # Errors
 *
 * Returns `IO_ERROR` or `FORMAT_ERROR` if the table's [`PartSet`](crate::parts::PartSet)
 * cannot be initialized or its UUID directory cannot be created.
 */
pub(crate) fn restore_table_begin(
    files: &Arc<dyn FileStore>,
    table: &TableDef,
    mode: RestoreTableMode,
    partition_ids: Option<&[String]>,
) -> Result<Box<dyn TableRestoreSession>> {
    let table_id = table.storage.table_id;
    // Load the PartSet before creating any `tmp_insert_*` directories so initial recovery
    // does not sweep our freshly staged restore directories.
    files
        .caches()
        .get::<PartSets>()
        .get(table_id)
        .ensure_loaded_for_replication(files.as_ref())?;
    files.create_dir(&table_dir(table_id))?;

    Ok(Box::new(ColumnStoreRestoreSession {
        files: Arc::clone(files),
        table: table.clone(),
        mode,
        partition_ids: partition_ids.map(|ids| ids.to_vec()),
        state: RestoreSessionState::Staging,
        staged: HashMap::new(),
        unit_order: Vec::new(),
    }))
}

impl ColumnStoreRestoreSession {
    fn ensure_staging(&self) -> Result<()> {
        if self.state != RestoreSessionState::Staging {
            return Err(Error::internal(
                "restore session is no longer in staging state",
            ));
        }
        Ok(())
    }

    fn cleanup_staged(&mut self) {
        let table_id = self.table.storage.table_id;
        for unit in self.staged.values() {
            let _ = self.files.remove_dir(&part_dir(table_id, &unit.tmp_dir));
        }
        self.staged.clear();
        self.unit_order.clear();
    }

    fn ensure_unit_dir(&mut self, unit_name: &str) -> Result<String> {
        if let Some(existing) = self.staged.get(unit_name) {
            return Ok(part_dir(self.table.storage.table_id, &existing.tmp_dir));
        }
        let part_name = PartName::from_dir(unit_name).ok_or_else(|| {
            Error::new(
                ErrorCode::BackupCorrupted,
                format!("invalid part unit name '{unit_name}' in backup"),
            )
        })?;
        let tmp_dir = PartName::tmp_insert_partition(&part_name.partition, next_tmp());
        let full = part_dir(self.table.storage.table_id, &tmp_dir);
        let settings = crate::settings::Settings::of(&self.table)?;
        let disk = self.files.disk_for_policy(&settings.storage_policy)?;
        if disk != "default" {
            self.files.place_on_disk(&disk, &full)?;
        }
        self.files.create_dir(&full)?;
        self.staged.insert(
            unit_name.to_owned(),
            StagedUnit {
                tmp_dir,
                part_name,
                validated: None,
            },
        );
        Ok(full)
    }

    fn ensure_parent_dirs(&self, base_dir: &str, rel_path: &str) -> Result<()> {
        let mut current = base_dir.to_owned();
        let mut parts = rel_path.split('/').peekable();
        while let Some(seg) = parts.next() {
            if parts.peek().is_some() {
                current.push('/');
                current.push_str(seg);
                self.files.create_dir(&current)?;
            }
        }
        Ok(())
    }
}

impl Drop for ColumnStoreRestoreSession {
    fn drop(&mut self) {
        if self.state == RestoreSessionState::Staging {
            self.cleanup_staged();
            self.state = RestoreSessionState::Aborted;
        }
    }
}

impl TableRestoreSession for ColumnStoreRestoreSession {
    fn stage_file_path(&mut self, unit_name: &str, rel_path: &str) -> Result<String> {
        self.ensure_staging()?;
        validate_rel_path(rel_path)?;
        let base_dir = self.ensure_unit_dir(unit_name)?;
        self.ensure_parent_dirs(&base_dir, rel_path)?;
        Ok(format!("{base_dir}/{rel_path}"))
    }

    fn try_copy_remote_blob(
        &mut self,
        unit_name: &str,
        rel_path: &str,
        src_bucket_root: &str,
        src_key: &str,
        expected_size: u64,
        crc32c: u32,
    ) -> Result<bool> {
        let path = self.stage_file_path(unit_name, rel_path)?;
        self.files
            .copy_remote_blob(&path, src_bucket_root, src_key, expected_size, crc32c)
    }

    fn finish_unit(&mut self, unit_name: &str, _metadata_json: Option<&str>) -> Result<()> {
        self.ensure_staging()?;
        let (tmp_dir, part_name) = {
            let unit = self.staged.get(unit_name).ok_or_else(|| {
                Error::new(
                    ErrorCode::BackupCorrupted,
                    format!("unit '{unit_name}' has no staged files"),
                )
            })?;
            (unit.tmp_dir.clone(), unit.part_name)
        };
        let tmp_full = part_dir(self.table.storage.table_id, &tmp_dir);

        adapt_staged_part_meta(self.files.as_ref(), &tmp_full, &self.table, part_name)?;

        let entry = validate_part_dir(self.files.as_ref(), &tmp_full, part_name).map_err(
            |err| match err.error_code() {
                ErrorCode::FormatError
                | ErrorCode::ChecksumDoesntMatch
                | ErrorCode::CannotDecompress => Error::new(
                    ErrorCode::BackupCorrupted,
                    format!("corrupt part '{unit_name}' in backup: {}", err.message()),
                ),
                _ => err,
            },
        )?;

        if entry.partition.partition_id != part_name.partition {
            return Err(Error::new(
                ErrorCode::BackupCorrupted,
                format!(
                    "part '{unit_name}' metadata partition '{}' does not match unit partition '{}'",
                    entry.partition.partition_id, part_name.partition
                ),
            ));
        }

        if let Some(unit) = self.staged.get_mut(unit_name) {
            if unit.validated.is_none() {
                self.unit_order.push(unit_name.to_owned());
            }
            unit.validated = Some(entry);
        }
        Ok(())
    }

    fn stage_inline_file(&mut self, rel_path: &str, _bytes: &[u8]) -> Result<()> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!("unit-based columnar table does not accept inline file '{rel_path}'"),
        ))
    }

    fn snapshot_stage_path(&mut self) -> Result<String> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "unit-based columnar table does not restore from a snapshot stream",
        ))
    }

    fn commit(mut self: Box<Self>, sync: bool) -> Result<()> {
        self.ensure_staging()?;
        if self.unit_order.len() != self.staged.len() {
            self.cleanup_staged();
            self.state = RestoreSessionState::Aborted;
            return Err(Error::new(
                ErrorCode::BackupCorrupted,
                "restore commit attempted with unfinished staged units",
            ));
        }

        let mut parts_to_publish = Vec::with_capacity(self.unit_order.len());
        let order = std::mem::take(&mut self.unit_order);
        for name in order {
            let Some(unit) = self.staged.remove(&name) else {
                continue;
            };
            let Some(entry) = unit.validated else {
                self.cleanup_staged();
                self.state = RestoreSessionState::Aborted;
                return Err(Error::new(
                    ErrorCode::BackupCorrupted,
                    format!("staged unit '{name}' was not validated"),
                ));
            };
            parts_to_publish.push((unit.tmp_dir, entry));
        }

        let set = self
            .files
            .caches()
            .get::<PartSets>()
            .get(self.table.storage.table_id);
        let result = set.publish_backup_restore(
            self.files.as_ref(),
            &self.table,
            self.mode,
            self.partition_ids.as_deref(),
            parts_to_publish,
            sync,
        );
        match result {
            Ok(()) => {
                self.state = RestoreSessionState::Committed;
                Ok(())
            }
            Err(err) => {
                self.state = RestoreSessionState::Aborted;
                Err(err)
            }
        }
    }

    fn abort(mut self: Box<Self>) {
        if self.state == RestoreSessionState::Staging {
            self.cleanup_staged();
            self.state = RestoreSessionState::Aborted;
        }
    }
}

fn validate_rel_path(rel_path: &str) -> Result<()> {
    if rel_path.is_empty()
        || rel_path.starts_with('/')
        || rel_path.contains('\\')
        || rel_path.contains('\0')
        || rel_path
            .split('/')
            .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            format!("invalid relative path '{rel_path}' in backup unit"),
        ));
    }
    Ok(())
}

/**
 * Whether `idx_meta` represents a projection rather than a skipping/vector/text index.
 *
 * Non-empty projections always record `projection_rows > 0`, `projection_input_rows > 0`,
 * or `projection_version > 0`. For zero-row parts, fall back to checking whether the
 * `.marks` file is a valid compressed block starting with `idx_meta.id.to_le_bytes()`,
 * which uniquely identifies a projection directory.
 */
fn is_projection_index_meta(
    files: &dyn FileStore,
    tmp_full: &str,
    idx_meta: &IndexMeta,
) -> Result<bool> {
    if idx_meta.projection_rows > 0
        || idx_meta.projection_input_rows > 0
        || idx_meta.projection_version > 0
    {
        return Ok(true);
    }
    let (_, marks_name) = crate::part::skipping::file_names(idx_meta.id);
    let marks_path = format!("{tmp_full}/{marks_name}");
    if idx_meta.marks_bytes == 0 || !files.exists(&marks_path)? {
        return Ok(false);
    }
    let file = files.open_read(&marks_path)?;
    let len = usize::try_from(file.len()?).unwrap_or(0);
    if len == 0 {
        return Ok(false);
    }
    let mut raw = vec![0u8; len];
    file.read_exact_at(&mut raw, 0)?;
    let mut decoded = Vec::new();
    Ok(read_block(&raw, &mut decoded).ok() == Some(raw.len())
        && decoded.starts_with(&idx_meta.id.to_le_bytes()))
}

/**
 * Rewrite the 16-byte projection generation prefix inside a projection `.marks` directory
 * block from `old_id` to `new_id` so `part::projection::Pages::read_directory` accepts the
 * remapped projection. Returns the new compressed `.marks` file byte length.
 */
fn rewrite_projection_marks_id(
    files: &dyn FileStore,
    marks_path: &str,
    old_id: u128,
    new_id: u128,
) -> Result<u64> {
    let raw = {
        let file = files.open_read(marks_path)?;
        let len = usize::try_from(file.len()?).map_err(|_| {
            Error::new(
                ErrorCode::BackupCorrupted,
                "projection directory marks file exceeds addressable memory",
            )
        })?;
        let mut buf = vec![0u8; len];
        file.read_exact_at(&mut buf, 0)?;
        buf
    };
    let mut decoded = Vec::new();
    let used = read_block(&raw, &mut decoded).map_err(|err| {
        Error::new(
            ErrorCode::BackupCorrupted,
            format!("corrupt projection directory in backup: {}", err.message()),
        )
    })?;
    if used != raw.len() || !decoded.starts_with(&old_id.to_le_bytes()) {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "projection directory header does not match its part metadata ID",
        ));
    }
    decoded[..16].copy_from_slice(&new_id.to_le_bytes());
    let mut encoded = Vec::new();
    write_block(Method::Lz4, &decoded, &mut encoded)?;
    let out = files.create(marks_path)?;
    out.write_all_at(&encoded, 0)?;
    Ok(encoded.len() as u64)
}

/**
 * Adapt `meta.ttl.disk` (when the source disk name does not exist locally) and remap skipping
 * index and projection IDs independently when restoring into a table with freshly generated
 * catalog IDs.
 *
 * Skipping indexes and projections are classified and remapped separately so out-of-order
 * materialization (for example, `ADD PROJECTION` realized before `ADD INDEX`) never swaps
 * their IDs, and remapped projections have their embedded 16-byte directory ID rewritten to
 * match the target catalog ID.
 */
fn adapt_staged_part_meta(
    files: &dyn FileStore,
    tmp_full: &str,
    table: &TableDef,
    _part_name: PartName,
) -> Result<()> {
    let (mut meta, _) = match PartMeta::read_sized(files, tmp_full) {
        Ok(parsed) => parsed,
        Err(err) => {
            return Err(match err.error_code() {
                ErrorCode::FormatError
                | ErrorCode::ChecksumDoesntMatch
                | ErrorCode::CannotDecompress => Error::new(
                    ErrorCode::BackupCorrupted,
                    format!("corrupt part metadata in backup: {}", err.message()),
                ),
                _ => err,
            });
        }
    };

    let mut dirty = false;

    let disk_names = files.disk_names();
    if !meta.ttl.disk.is_empty() && !disk_names.iter().any(|d| d == &meta.ttl.disk) {
        meta.ttl.disk = "default".to_owned();
        dirty = true;
    }

    // Classify skipping/vector/text indexes separately from projections so out-of-order
    // `meta.indexes` entries can never cross-map skipping indexes onto projections or vice versa.
    let target_skip_ids: Vec<u128> = table.skipping_indexes().iter().map(|i| i.id).collect();
    let target_proj_ids: Vec<u128> = table.projections().iter().map(|p| p.id).collect();
    let mut skip_positions = Vec::new();
    let mut proj_positions = Vec::new();
    for (pos, idx_meta) in meta.indexes.iter().enumerate() {
        if is_projection_index_meta(files, tmp_full, idx_meta)? {
            proj_positions.push(pos);
        } else {
            skip_positions.push(pos);
        }
    }

    let mut remaps: Vec<(usize, u128, bool)> = Vec::new();
    if !skip_positions.is_empty()
        && skip_positions.len() == target_skip_ids.len()
        && skip_positions
            .iter()
            .any(|&pos| !target_skip_ids.contains(&meta.indexes[pos].id))
    {
        for (pos, &new_id) in skip_positions.into_iter().zip(&target_skip_ids) {
            if meta.indexes[pos].id != new_id {
                remaps.push((pos, new_id, false));
            }
        }
    }
    if !proj_positions.is_empty()
        && proj_positions.len() == target_proj_ids.len()
        && proj_positions
            .iter()
            .any(|&pos| !target_proj_ids.contains(&meta.indexes[pos].id))
    {
        for (pos, &new_id) in proj_positions.into_iter().zip(&target_proj_ids) {
            if meta.indexes[pos].id != new_id {
                remaps.push((pos, new_id, true));
            }
        }
    }

    if !remaps.is_empty() {
        // Rename via temporary names first to avoid cycles if old and new ID sets overlap.
        let mut pending_renames = Vec::with_capacity(remaps.len());
        for (pos, new_id, is_projection) in remaps {
            let old_id = meta.indexes[pos].id;
            let (old_data, old_marks) = crate::part::skipping::file_names(old_id);
            let tmp_tag = next_tmp();
            let tmp_data = format!("tmp_idx_remap_{tmp_tag}.idx");
            let tmp_marks = format!("tmp_idx_remap_{tmp_tag}.marks");
            if files.exists(&format!("{tmp_full}/{old_data}"))? {
                files.rename(
                    &format!("{tmp_full}/{old_data}"),
                    &format!("{tmp_full}/{tmp_data}"),
                )?;
            }
            if files.exists(&format!("{tmp_full}/{old_marks}"))? {
                files.rename(
                    &format!("{tmp_full}/{old_marks}"),
                    &format!("{tmp_full}/{tmp_marks}"),
                )?;
            }
            pending_renames.push((pos, old_id, new_id, is_projection, tmp_data, tmp_marks));
            dirty = true;
        }
        for (pos, old_id, new_id, is_projection, tmp_data, tmp_marks) in pending_renames {
            let (new_data, new_marks) = crate::part::skipping::file_names(new_id);
            if files.exists(&format!("{tmp_full}/{tmp_data}"))? {
                files.rename(
                    &format!("{tmp_full}/{tmp_data}"),
                    &format!("{tmp_full}/{new_data}"),
                )?;
            }
            let new_marks_path = format!("{tmp_full}/{new_marks}");
            if files.exists(&format!("{tmp_full}/{tmp_marks}"))? {
                files.rename(&format!("{tmp_full}/{tmp_marks}"), &new_marks_path)?;
                if is_projection {
                    let old_marks_bytes = meta.indexes[pos].marks_bytes;
                    let new_marks_bytes =
                        rewrite_projection_marks_id(files, &new_marks_path, old_id, new_id)?;
                    meta.bytes = meta
                        .bytes
                        .saturating_sub(old_marks_bytes)
                        .saturating_add(new_marks_bytes);
                    meta.indexes[pos].marks_bytes = new_marks_bytes;
                }
            }
            meta.indexes[pos].id = new_id;
        }
    }

    if dirty {
        let tmp_meta = format!("{tmp_full}/tmp_backup_meta_{}", next_tmp());
        files.create_dir(&tmp_meta)?;
        let res: Result<()> = (|| {
            meta.write(files, &tmp_meta, false)?;
            files.rename(
                &format!("{tmp_meta}/{META_FILE}"),
                &format!("{tmp_full}/{META_FILE}"),
            )?;
            Ok(())
        })();
        let _ = files.remove_dir(&tmp_meta);
        res?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use coordinator_catalog::{PartitionKey, SortingKey, TableDef};
    use coordinator_files::{FileStore, MemFiles, TxCommitLog};
    use coordinator_storage::{
        BackupPayloadKind, EngineState, PartitionCompiler, PartitionCompilerSlot, PartitionProgram,
        ReadCtx, RestoreTableMode, RowExpr, ScanRequest, StorageEngine, WriteCtx,
    };
    use coordinator_types::{DataType, ErrorCode, Result as CResult, Row, Value};

    use crate::ColumnStoreEngine;
    use crate::parts::{PartSets, PublishTo};

    struct Col0Expr;
    impl RowExpr for Col0Expr {
        fn is_deterministic(&self) -> bool {
            true
        }
        fn eval(&self, row: &[Value]) -> CResult<Value> {
            Ok(row[0].clone())
        }
        fn holds(&self, _row: &[Value]) -> CResult<bool> {
            Ok(true)
        }
        fn reads(&self) -> &[usize] {
            &[0]
        }
    }

    struct TestPartitionCompiler;
    impl PartitionCompiler for TestPartitionCompiler {
        fn compile_partition(&self, def: &TableDef) -> CResult<Option<Arc<PartitionProgram>>> {
            let Some(pk) = &def.storage.partition_key else {
                return Ok(None);
            };
            Ok(Some(Arc::new(PartitionProgram {
                exprs: vec![Arc::new(Col0Expr)],
                data_types: pk.data_types.clone(),
                columns: pk.columns.clone(),
            })))
        }
        fn eval_partition_target(
            &self,
            _def: &TableDef,
            _expr: &coordinator_sql::Expr,
        ) -> CResult<Vec<Value>> {
            Ok(Vec::new())
        }
    }

    fn make_table_def(table_id: u128, name: &str, partitioned: bool) -> TableDef {
        let sql = format!(
            "CREATE TABLE {name} (p Int64, id Int64, val String) ENGINE = ColumnStore ORDER BY id"
        );
        let coordinator_sql::Statement::CreateTable(stmt) =
            &coordinator_sql::parse(&sql).unwrap().statements[0]
        else {
            unreachable!()
        };
        let mut def = coordinator_catalog::table_def_from_ast(stmt, None).unwrap();
        def.storage.table_id = table_id;
        def.storage.own_files = true;
        def.storage.sorting_key = Some(SortingKey {
            columns: vec![1],
            primary_len: 1,
        });
        if partitioned {
            def.storage.partition_key = Some(PartitionKey {
                exprs: vec![coordinator_sql::Expr::Column {
                    schema: None,
                    table: None,
                    name: "p".to_owned(),
                }],
                data_types: vec![DataType::Int64],
                columns: vec![0],
            });
        }
        def
    }

    fn insert_rows(
        engine: &ColumnStoreEngine,
        files: &Arc<dyn FileStore>,
        def: &TableDef,
        rows: Vec<Row>,
    ) {
        files
            .caches()
            .get::<PartitionCompilerSlot>()
            .set(Arc::new(TestPartitionCompiler));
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
        engine: &ColumnStoreEngine,
        files: &Arc<dyn FileStore>,
        def: &TableDef,
    ) -> Vec<Row> {
        let state = EngineState::new(Arc::clone(files));
        let table = engine.open_table(&state, def, &[]).unwrap();
        let cols = [0usize, 1, 2];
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
        out.sort_by_key(|r| match (&r[0], &r[1]) {
            (Value::Int64(p), Value::Int64(id)) => (*p, *id),
            _ => (0, 0),
        });
        out
    }

    fn copy_backup_to_restore(
        src_files: &Arc<dyn FileStore>,
        dst_files: &Arc<dyn FileStore>,
        handle: &dyn coordinator_storage::TableBackupHandle,
        session: &mut dyn coordinator_storage::TableRestoreSession,
    ) {
        for unit in handle.units() {
            for item in &unit.files {
                let reader = src_files.open_read(&item.virtual_path).unwrap();
                let mut buf = vec![0u8; item.size as usize];
                reader.read_exact_at(&mut buf, 0).unwrap();
                let dst_path = session.stage_file_path(&unit.name, &item.rel_path).unwrap();
                let writer = dst_files.create(&dst_path).unwrap();
                writer.write_all_at(&buf, 0).unwrap();
            }
            session
                .finish_unit(&unit.name, unit.metadata_json.as_deref())
                .unwrap();
        }
    }

    #[test]
    fn backup_and_restore_round_trip_and_append() {
        let src_files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let dst_files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = ColumnStoreEngine::new();
        let src_def = make_table_def(101, "events", false);
        let dst_def = make_table_def(202, "events_restored", false);

        assert!(engine.supports_online_backup());
        assert!(engine.backup_supports_partitions());
        assert!(!engine.backup_table_has_data(&*src_files, &src_def).unwrap());

        insert_rows(
            &engine,
            &src_files,
            &src_def,
            vec![
                vec![Value::Int64(1), Value::Int64(10), Value::string("alpha")],
                vec![Value::Int64(1), Value::Int64(20), Value::string("beta")],
            ],
        );
        insert_rows(
            &engine,
            &src_files,
            &src_def,
            vec![vec![
                Value::Int64(1),
                Value::Int64(30),
                Value::string("gamma"),
            ]],
        );
        assert!(engine.backup_table_has_data(&*src_files, &src_def).unwrap());

        let handle = engine
            .pin_table_backup(&src_files, &src_def, u64::MAX, None)
            .unwrap();
        assert_eq!(handle.payload_kind(), BackupPayloadKind::Units);
        assert_eq!(handle.units().len(), 2);
        assert!(handle.pinned_bytes() > 0);
        assert!(handle.inline_files().is_empty());

        // Restore into empty target table (different UUID).
        let mut session = engine
            .restore_table_begin(&dst_files, &dst_def, RestoreTableMode::Create, None)
            .unwrap();
        copy_backup_to_restore(&src_files, &dst_files, handle.as_ref(), session.as_mut());
        session.commit(false).unwrap();

        let restored = scan_all(&engine, &dst_files, &dst_def);
        assert_eq!(restored.len(), 3);
        assert_eq!(restored[0][1], Value::Int64(10));
        assert_eq!(restored[2][2], Value::string("gamma"));

        // Append the same backup again into the non-empty target table (must allocate non-colliding block numbers).
        let mut append_session = engine
            .restore_table_begin(&dst_files, &dst_def, RestoreTableMode::Append, None)
            .unwrap();
        copy_backup_to_restore(
            &src_files,
            &dst_files,
            handle.as_ref(),
            append_session.as_mut(),
        );
        append_session.commit(false).unwrap();

        let appended = scan_all(&engine, &dst_files, &dst_def);
        assert_eq!(appended.len(), 6);
    }

    #[test]
    fn concurrent_writes_and_cleanup_respect_snapshot_lsn_and_pin() {
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = ColumnStoreEngine::new();
        let def = make_table_def(303, "live_events", false);

        insert_rows(
            &engine,
            &files,
            &def,
            vec![vec![
                Value::Int64(1),
                Value::Int64(1),
                Value::string("before"),
            ]],
        );

        // Pin global MVCC snapshot LSN before a concurrent write arrives.
        let lsn_guard = TxCommitLog::of(&*files).pin_snapshot();
        let snapshot_lsn = lsn_guard.lsn();

        // Concurrent insert happens AFTER snapshot_lsn was captured, BEFORE pin_table_backup!
        insert_rows(
            &engine,
            &files,
            &def,
            vec![vec![
                Value::Int64(1),
                Value::Int64(2),
                Value::string("after_lsn"),
            ]],
        );

        let handle = engine
            .pin_table_backup(&files, &def, snapshot_lsn, None)
            .unwrap();
        // Release global LSN guard right away, keeping only the per-table handle.
        drop(lsn_guard);

        assert_eq!(
            handle.units().len(),
            1,
            "backup must capture only the pre-snapshot part"
        );
        let pinned_unit_name = handle.units()[0].name.clone();

        let publish_to = PublishTo {
            table: &def.name,
            observer: None,
            sync_dir: false,
            sync_file: false,
            metadata_revision: 0,
        };
        // Drop all parts concurrently and run cleanup while handle is still alive:
        // the pinned part directory MUST stay readable on disk!
        let set = files.caches().get::<PartSets>().get(def.storage.table_id);
        set.drop_all_parts(&*files, false).unwrap();
        set.cleanup(&*files, 0, publish_to).unwrap();
        for item in &handle.units()[0].files {
            assert!(
                files.exists(&item.virtual_path).unwrap(),
                "pinned part file '{}' must remain readable until handle drops",
                item.virtual_path
            );
        }

        // Drop the per-table backup handle -> cleanup can now remove the outdated part immediately.
        drop(handle);
        set.cleanup(&*files, 0, publish_to).unwrap();
        assert!(
            !files
                .exists(&crate::part::part_dir(
                    def.storage.table_id,
                    &pinned_unit_name
                ))
                .unwrap(),
            "dropping backup handle must immediately unblock part cleanup"
        );
    }

    #[test]
    fn partition_filtering_backup_and_replace_restore() {
        let src_files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let dst_files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = ColumnStoreEngine::new();
        let src_def = make_table_def(401, "part_src", true);
        let dst_def = make_table_def(402, "part_dst", true);

        insert_rows(
            &engine,
            &src_files,
            &src_def,
            vec![
                vec![Value::Int64(2025), Value::Int64(1), Value::string("old_25")],
                vec![Value::Int64(2026), Value::Int64(2), Value::string("new_26")],
            ],
        );

        // Backup ONLY partition '2026'.
        let only_2026 = vec!["2026".to_owned()];
        let handle = engine
            .pin_table_backup(&src_files, &src_def, u64::MAX, Some(&only_2026))
            .unwrap();
        assert_eq!(handle.units().len(), 1);
        assert_eq!(handle.units()[0].partition_id.as_deref(), Some("2026"));

        // Seed destination with both partitions 2025 and 2026 (different row in 2026).
        insert_rows(
            &engine,
            &dst_files,
            &dst_def,
            vec![
                vec![
                    Value::Int64(2025),
                    Value::Int64(99),
                    Value::string("keep_25"),
                ],
                vec![
                    Value::Int64(2026),
                    Value::Int64(88),
                    Value::string("replace_me"),
                ],
            ],
        );

        // Replace ONLY partition 2026 from backup.
        let mut session = engine
            .restore_table_begin(
                &dst_files,
                &dst_def,
                RestoreTableMode::Replace,
                Some(&only_2026),
            )
            .unwrap();
        copy_backup_to_restore(&src_files, &dst_files, handle.as_ref(), session.as_mut());
        session.commit(false).unwrap();

        let rows = scan_all(&engine, &dst_files, &dst_def);
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows[0],
            vec![
                Value::Int64(2025),
                Value::Int64(99),
                Value::string("keep_25")
            ]
        );
        assert_eq!(
            rows[1],
            vec![Value::Int64(2026), Value::Int64(2), Value::string("new_26")]
        );
    }

    #[test]
    fn corrupt_unit_fails_and_abort_cleans_staging() {
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = ColumnStoreEngine::new();
        let def = make_table_def(501, "corrupt_target", false);

        insert_rows(
            &engine,
            &files,
            &def,
            vec![vec![Value::Int64(1), Value::Int64(7), Value::string("ok")]],
        );

        let mut session = engine
            .restore_table_begin(&files, &def, RestoreTableMode::Replace, None)
            .unwrap();
        let meta_path = session.stage_file_path("all_1_1_0", "meta").unwrap();
        files
            .create(&meta_path)
            .unwrap()
            .write_all_at(b"garbage", 0)
            .unwrap();
        let err = session.finish_unit("all_1_1_0", None).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::BackupCorrupted);

        session.abort();

        // Live table must remain completely untouched and no tmp_insert_* dirs remain.
        let rows = scan_all(&engine, &files, &def);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][1], Value::Int64(7));
        let entries = files
            .list(&crate::part::table_dir(def.storage.table_id))
            .unwrap();
        assert!(entries.iter().all(|e| !e.starts_with("tmp_")));
    }

    #[test]
    fn adapt_staged_part_meta_separates_out_of_order_projection_and_rewrites_marks_id() {
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = ColumnStoreEngine::new();
        let src_def = make_table_def(701, "src_idx_proj", false);
        insert_rows(
            &engine,
            &files,
            &src_def,
            vec![vec![Value::Int64(1), Value::Int64(10), Value::string("a")]],
        );

        let part_path = format!("{}/all_1_1_0", crate::part::table_dir(701));
        let (mut meta, _) =
            crate::part::meta::PartMeta::read_sized(files.as_ref(), &part_path).unwrap();

        // Simulate a part where a projection (old_proj_id) was realized BEFORE a skipping
        // index (old_skip_id), so `meta.indexes` holds `[proj, skip]` (reverse of catalog order).
        let old_proj_id: u128 = 0xAA01;
        let old_skip_id: u128 = 0xBB02;
        let new_skip_id: u128 = 0x1111;
        let new_proj_id: u128 = 0x2222;

        let (proj_data_name, proj_marks_name) = crate::part::skipping::file_names(old_proj_id);
        let proj_data = b"proj-data-payload";
        files
            .create(&format!("{part_path}/{proj_data_name}"))
            .unwrap()
            .write_all_at(proj_data, 0)
            .unwrap();
        let mut proj_dir_payload = old_proj_id.to_le_bytes().to_vec();
        proj_dir_payload.extend_from_slice(&[1, 2, 3, 4]);
        let mut proj_marks_encoded = Vec::new();
        coordinator_blocks::write_block(
            coordinator_blocks::Method::Lz4,
            &proj_dir_payload,
            &mut proj_marks_encoded,
        )
        .unwrap();
        files
            .create(&format!("{part_path}/{proj_marks_name}"))
            .unwrap()
            .write_all_at(&proj_marks_encoded, 0)
            .unwrap();

        let (skip_data_name, skip_marks_name) = crate::part::skipping::file_names(old_skip_id);
        let skip_data = b"skip-data-payload";
        let skip_marks = [0u8; 16];
        files
            .create(&format!("{part_path}/{skip_data_name}"))
            .unwrap()
            .write_all_at(skip_data, 0)
            .unwrap();
        files
            .create(&format!("{part_path}/{skip_marks_name}"))
            .unwrap()
            .write_all_at(&skip_marks, 0)
            .unwrap();

        meta.indexes = vec![
            crate::part::meta::IndexMeta {
                id: old_proj_id,
                bytes: proj_data.len() as u64,
                raw_bytes: proj_data.len() as u64,
                marks_bytes: proj_marks_encoded.len() as u64,
                invalid: Vec::new(),
                projection_rows: 1,
                projection_input_rows: 1,
                separated_granules: 0,
                projection_version: 0,
                default_revision: None,
            },
            crate::part::meta::IndexMeta {
                id: old_skip_id,
                bytes: skip_data.len() as u64,
                raw_bytes: skip_data.len() as u64,
                marks_bytes: skip_marks.len() as u64,
                invalid: Vec::new(),
                projection_rows: 0,
                projection_input_rows: 0,
                separated_granules: 0,
                projection_version: 0,
                default_revision: None,
            },
        ];
        meta.bytes += proj_data.len() as u64
            + proj_marks_encoded.len() as u64
            + skip_data.len() as u64
            + skip_marks.len() as u64;
        meta.write(files.as_ref(), &part_path, false).unwrap();

        // Build target table definition with fresh skipping index and projection IDs.
        let sql = "CREATE TABLE dst_idx_proj (
            p Int64,
            id Int64,
            val String,
            INDEX idx_p p TYPE minmax GRANULARITY 1,
            PROJECTION proj_val (SELECT * ORDER BY val)
        ) ENGINE = ColumnStore ORDER BY id";
        let coordinator_sql::Statement::CreateTable(stmt) =
            &coordinator_sql::parse(sql).unwrap().statements[0]
        else {
            unreachable!()
        };
        struct Int64IndexInference;
        impl coordinator_catalog::ColumnTypeInference for Int64IndexInference {
            fn expression_type(
                &self,
                _table: &TableDef,
                _untyped: &[usize],
                _expr: coordinator_catalog::ColumnExpression<'_>,
            ) -> coordinator_types::Result<Option<DataType>> {
                Ok(Some(DataType::Int64))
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
        let mut dst_def =
            coordinator_catalog::table_def_from_ast(stmt, Some(&Int64IndexInference)).unwrap();
        dst_def.storage.table_id = 702;
        dst_def.storage.own_files = true;
        dst_def.storage.sorting_key = Some(SortingKey {
            columns: vec![1],
            primary_len: 1,
        });
        dst_def.storage.skipping_indexes[0].id = new_skip_id;
        Arc::make_mut(dst_def.storage.projections.as_mut().unwrap())[0].id = new_proj_id;

        let part_name = crate::part::PartName::from_dir("all_1_1_0").unwrap();
        super::adapt_staged_part_meta(files.as_ref(), &part_path, &dst_def, part_name).unwrap();

        // `validate_part_dir` verifies exact file sizes and `meta.bytes` accounting.
        let validated =
            crate::parts::validate_part_dir(files.as_ref(), &part_path, part_name).unwrap();
        assert_eq!(validated.rows, 1);

        let (adapted_meta, _) =
            crate::part::meta::PartMeta::read_sized(files.as_ref(), &part_path).unwrap();
        // Projection stayed mapped to `new_proj_id` and skipping index to `new_skip_id`.
        assert_eq!(adapted_meta.indexes[0].id, new_proj_id);
        assert_eq!(adapted_meta.indexes[0].projection_rows, 1);
        assert_eq!(adapted_meta.indexes[1].id, new_skip_id);
        assert_eq!(adapted_meta.indexes[1].projection_rows, 0);

        // Verify the projection `.marks` compressed block header was rewritten to `new_proj_id`.
        let (new_proj_data, new_proj_marks) = crate::part::skipping::file_names(new_proj_id);
        let mut got_proj_data = vec![0u8; proj_data.len()];
        files
            .open_read(&format!("{part_path}/{new_proj_data}"))
            .unwrap()
            .read_exact_at(&mut got_proj_data, 0)
            .unwrap();
        assert_eq!(&got_proj_data, proj_data);

        let marks_file = files
            .open_read(&format!("{part_path}/{new_proj_marks}"))
            .unwrap();
        let mut marks_raw = vec![0u8; marks_file.len().unwrap() as usize];
        marks_file.read_exact_at(&mut marks_raw, 0).unwrap();
        let mut marks_decoded = Vec::new();
        assert_eq!(
            coordinator_blocks::read_block(&marks_raw, &mut marks_decoded).unwrap(),
            marks_raw.len()
        );
        assert_eq!(&marks_decoded[..16], &new_proj_id.to_le_bytes());
        assert_eq!(&marks_decoded[16..], &[1, 2, 3, 4]);
    }

    #[test]
    fn restore_remaps_projection_marks_generation_header() {
        let src_files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let dst_files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = ColumnStoreEngine::new();
        let mut src_def = make_table_def(601, "proj_src", false);
        let mut dst_def = make_table_def(602, "proj_dst", false);

        let mk_proj = |id: u128| coordinator_catalog::ProjectionDef {
            id,
            name: "by_p".to_owned(),
            keys: vec![0],
            aggregates: vec![coordinator_catalog::ProjectionAggregate {
                kind: coordinator_catalog::ProjectionAggregateKind::Count,
                column: None,
                result_type: DataType::UInt64,
            }],
        };
        let src_proj_id = 0x1111_2222_3333_4444_5555_6666_7777_8888_u128;
        let dst_proj_id = 0x9999_aaaa_bbbb_cccc_dddd_eeee_ffff_0001_u128;
        src_def.storage.projections = Some(Arc::new(vec![mk_proj(src_proj_id)]));
        dst_def.storage.projections = Some(Arc::new(vec![mk_proj(dst_proj_id)]));

        let rows: Vec<Vec<Value>> = (0..500i64)
            .map(|i| {
                vec![
                    Value::Int64((i * 7) % 3),
                    Value::Int64(i * 10),
                    Value::string(format!("projection_test_payload_value_{i:04}")),
                ]
            })
            .collect();
        insert_rows(&engine, &src_files, &src_def, rows);

        let handle = engine
            .pin_table_backup(&src_files, &src_def, u64::MAX, None)
            .unwrap();
        let mut session = engine
            .restore_table_begin(&dst_files, &dst_def, RestoreTableMode::Create, None)
            .unwrap();
        copy_backup_to_restore(&src_files, &dst_files, handle.as_ref(), session.as_mut());
        session.commit(false).unwrap();

        let set = dst_files
            .caches()
            .get::<PartSets>()
            .get(dst_def.storage.table_id);
        let active = set.active(&*dst_files).unwrap();
        assert_eq!(active.len(), 1);
        let part_path =
            crate::part::part_dir(dst_def.storage.table_id, &active[0].name.to_string());
        let key = crate::key::Key::of(&dst_def).unwrap();
        let reader =
            crate::part::reader::PartReader::open(&*dst_files, &part_path, &dst_def, &key).unwrap();
        assert_eq!(reader.meta().indexes.len(), 1);
        assert_eq!(reader.meta().indexes[0].id, dst_proj_id);

        let pages = crate::part::projection::groups(
            &reader,
            &dst_def,
            &[dst_proj_id],
            &[0],
            reader.meta().granules,
        );
        assert!(
            pages.is_some(),
            "restored projection directory must open under the remapped projection ID"
        );
    }
}
