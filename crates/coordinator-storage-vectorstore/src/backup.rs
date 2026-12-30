/*!
 * Online SQL backup and restore implementation for `VectorStore`.
 *
 * `VectorStore` commits every write as immutable segment directories (`seg_<id:012>`) plus
 * immutable Roaring tombstone files (`tomb_<rev:08>.roar`) referenced by `manifest.bin`.
 *
 * - Backup pins a [`SnapshotPin`] and the table's [`Version`] at `snapshot_lsn`, emits a
 *   synthetic CRC32C-checked `manifest.bin` matching the exact pinned segments and tombstone
 *   revisions (unaffected by concurrent writes or compactions), and enumerates every immutable
 *   file inside each pinned segment (columns, payload indexes, quantized vectors, CSR HNSW
 *   graphs, Tantivy BM25 index directories, and the exact `tomb_<rev:08>.roar`).
 * - Restore stages incoming segments into `tmp_restore_*` directories, validates `manifest.bin`,
 *   `meta.bin`, and tombstone files, allocates fresh non-colliding segment IDs, remaps skipping
 *   index UUIDs for cross-table restores (`RESTORE TABLE src AS dst`), atomically publishes the
 *   new [`Version`] via [`SharedTable::publish`], and prewarms metadata/indexes.
 */

use std::collections::HashMap;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use coordinator_catalog::{SkippingIndexKind, TableDef};
use coordinator_files::FileStore;
use coordinator_snapshot::SnapshotPin;
use coordinator_storage::{
    BackupFileItem, BackupInlineFile, BackupPayloadKind, BackupUnit, RestoreTableMode,
    TableBackupHandle, TableRestoreSession,
};
use coordinator_types::{Error, ErrorCode, Result, table_data_path};
use roaring::RoaringBitmap;

use crate::codec::{SegmentMeta, read_all_file, write_all_file};
use crate::segment::Segment;
use crate::store::{Manifest, SharedTable, VectorStoreRegistry, Version, VersionLease};

static NEXT_RESTORE_TMP: AtomicU64 = AtomicU64::new(1);

/** Explicit lifecycle state of [`VectorStoreRestoreSession`]. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RestoreSessionState {
    Staging,
    Committed,
    Aborted,
}

/**
 * RAII handle holding a `VectorStore` table's pinned snapshot for online backup.
 *
 * Dropping this handle immediately releases the table's [`VersionLease`], [`Version`], and
 * [`SnapshotPin`], unblocking deferred cleanup for superseded segments and tombstones.
 */
pub(crate) struct VectorStoreBackupHandle {
    files: Arc<dyn FileStore>,
    shared: Arc<SharedTable>,
    _snapshot_pin: SnapshotPin,
    _version: Arc<Version>,
    lease: Option<VersionLease>,
    units: Vec<BackupUnit>,
    inline_files: Vec<BackupInlineFile>,
    pinned_bytes: u64,
}

impl Drop for VectorStoreBackupHandle {
    fn drop(&mut self) {
        drop(self.lease.take());
        self.shared.prune_lsn_history(self.files.as_ref());
    }
}

impl TableBackupHandle for VectorStoreBackupHandle {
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
        &self.inline_files
    }

    fn write_snapshot_stream(&self, _writer: &mut dyn Write) -> Result<u64> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "VectorStore table backs up as immutable segment units, not a snapshot stream",
        ))
    }
}

/** Return whether `table` currently holds any live committed rows. */
pub(crate) fn table_has_data(files: &dyn FileStore, table: &TableDef) -> Result<bool> {
    let reg = files.caches().get::<VectorStoreRegistry>();
    if let Some(shared) = reg.existing(table.storage.table_id) {
        return Ok(shared.current().total_rows() > 0);
    }
    let root = table_data_path(table.storage.table_id);
    let manifest_path = format!("{root}/manifest.bin");
    if !files.exists(&manifest_path)? {
        return Ok(false);
    }
    let bytes = read_all_file(files, &manifest_path)?;
    let manifest = Manifest::decode(&bytes)?;
    for entry in &manifest.entries {
        let seg_dir = format!("{root}/seg_{:012}", entry.seg_id);
        let meta_bytes = read_all_file(files, &format!("{seg_dir}/meta.bin"))?;
        let meta = SegmentMeta::decode(&meta_bytes)?;
        let deleted = if entry.tomb_rev > 0 {
            let tomb_bytes =
                read_all_file(files, &format!("{seg_dir}/tomb_{:08}.roar", entry.tomb_rev))?;
            let bm = RoaringBitmap::deserialize_from(tomb_bytes.as_slice())
                .map_err(|e| Error::format(format!("corrupt VectorStore tombstones: {e}")))?;
            bm.len()
        } else {
            0
        };
        if u64::from(meta.row_count) > deleted {
            return Ok(true);
        }
    }
    Ok(false)
}

/**
 * Pin a consistent point-in-time snapshot of `table` at `snapshot_lsn` for online backup.
 *
 * # Errors
 *
 * - `UNSUPPORTED_FEATURE` if `partition_ids` is `Some`.
 * - `UNKNOWN_TABLE` if the table has already been dropped.
 * - `IO_ERROR` if pinned segment files cannot be listed.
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

    let snapshot_pin = files.snapshots().pin();
    let reg = files.caches().get::<VectorStoreRegistry>();
    let shared = reg.open_or_recover(files, table)?;
    if shared.is_gone() {
        return Err(Error::new(
            ErrorCode::UnknownTable,
            format!("table {} was dropped before backup snapshot", table.name),
        ));
    }

    let (version, lease) = shared.version_at_lsn_leased(files, snapshot_lsn);
    let manifest_bytes = Manifest::from_version(&version).encode();
    let mut pinned_bytes = manifest_bytes.len() as u64;
    let inline_files = vec![BackupInlineFile {
        rel_path: "manifest.bin".to_owned(),
        bytes: manifest_bytes,
    }];

    let mut units = Vec::with_capacity(version.segments.len());
    for seg in &version.segments {
        let unit_name = format!("seg_{:012}", seg.meta.id);
        let wanted_tomb = (seg.tomb_rev > 0).then(|| format!("tomb_{:08}.roar", seg.tomb_rev));
        let mut raw_files = Vec::new();
        collect_segment_files(
            files.as_ref(),
            &seg.dir,
            "",
            wanted_tomb.as_deref(),
            &mut raw_files,
        )?;
        raw_files.sort_by(|a, b| a.0.cmp(&b.0));

        let mut items = Vec::with_capacity(raw_files.len());
        for (rel_path, size) in raw_files {
            let virtual_path = format!("{}/{rel_path}", seg.dir);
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
            partition_id: None,
            files: items,
            metadata_json: None,
        });
    }

    Ok(Box::new(VectorStoreBackupHandle {
        files: Arc::clone(files),
        shared,
        _snapshot_pin: snapshot_pin,
        _version: version,
        lease: Some(lease),
        units,
        inline_files,
        pinned_bytes,
    }))
}

fn collect_segment_files(
    files: &dyn FileStore,
    dir: &str,
    prefix: &str,
    wanted_tomb: Option<&str>,
    out: &mut Vec<(String, u64)>,
) -> Result<()> {
    let mut names = files.list(dir)?;
    names.sort();
    for entry in names {
        if entry.starts_with("tmp_") {
            continue;
        }
        // Only include the exact pinned tombstone revision at the segment root.
        if prefix.is_empty()
            && entry.starts_with("tomb_")
            && entry.ends_with(".roar")
            && wanted_tomb != Some(entry.as_str())
        {
            continue;
        }
        let full = format!("{dir}/{entry}");
        let rel = if prefix.is_empty() {
            entry
        } else {
            format!("{prefix}/{entry}")
        };
        if files.is_dir(&full)? {
            collect_segment_files(files, &full, &rel, None, out)?;
        } else {
            let len = files.open_read(&full)?.len()?;
            out.push((rel, len));
        }
    }
    Ok(())
}

struct StagedSegment {
    tmp_dir: String,
    source_seg_id: u64,
    meta: Option<SegmentMeta>,
}

/** Transactional staging session for restoring `VectorStore` segments. */
pub(crate) struct VectorStoreRestoreSession {
    files: Arc<dyn FileStore>,
    table: TableDef,
    mode: RestoreTableMode,
    state: RestoreSessionState,
    staged: HashMap<String, StagedSegment>,
    unit_order: Vec<String>,
    manifest: Option<Manifest>,
}

/**
 * Open a transactional restore session for a `VectorStore` table.
 *
 * # Errors
 *
 * Returns `UNSUPPORTED_FEATURE` if `partition_ids` is `Some`, or `IO_ERROR` if the table's
 * UUID directory cannot be created.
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
    let root = table_data_path(table.storage.table_id);
    files.create_dir(&root)?;
    // Recover any existing persisted manifest BEFORE staging `tmp_restore_*` directories so
    // cold tables do not wipe/collide with existing segments on APPEND/REPLACE and startup
    // orphan cleanup does not sweep our freshly staged restore directories.
    let reg = files.caches().get::<VectorStoreRegistry>();
    let _ = reg.open_or_recover(files, table)?;
    Ok(Box::new(VectorStoreRestoreSession {
        files: Arc::clone(files),
        table: table.clone(),
        mode,
        state: RestoreSessionState::Staging,
        staged: HashMap::new(),
        unit_order: Vec::new(),
        manifest: None,
    }))
}

impl VectorStoreRestoreSession {
    fn ensure_staging(&self) -> Result<()> {
        if self.state != RestoreSessionState::Staging {
            return Err(Error::internal(
                "VectorStore restore session is no longer in staging state",
            ));
        }
        Ok(())
    }

    fn cleanup_staged(&mut self) {
        for seg in self.staged.values() {
            let _ = self.files.remove_dir(&seg.tmp_dir);
        }
        self.staged.clear();
        self.unit_order.clear();
    }

    fn ensure_unit_dir(&mut self, unit_name: &str) -> Result<String> {
        if let Some(existing) = self.staged.get(unit_name) {
            return Ok(existing.tmp_dir.clone());
        }
        let source_seg_id = parse_seg_unit_name(unit_name)?;
        let root = table_data_path(self.table.storage.table_id);
        let serial = NEXT_RESTORE_TMP.fetch_add(1, Ordering::Relaxed);
        let tmp_dir = format!("{root}/tmp_restore_{unit_name}_{serial}");
        self.files.create_dir(&tmp_dir)?;
        self.staged.insert(
            unit_name.to_owned(),
            StagedSegment {
                tmp_dir: tmp_dir.clone(),
                source_seg_id,
                meta: None,
            },
        );
        Ok(tmp_dir)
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

impl Drop for VectorStoreRestoreSession {
    fn drop(&mut self) {
        if self.state == RestoreSessionState::Staging {
            self.cleanup_staged();
            self.state = RestoreSessionState::Aborted;
        }
    }
}

impl TableRestoreSession for VectorStoreRestoreSession {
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
        let (tmp_dir, expected_id) = {
            let seg = self.staged.get(unit_name).ok_or_else(|| {
                Error::new(
                    ErrorCode::BackupCorrupted,
                    format!("VectorStore unit '{unit_name}' has no staged files"),
                )
            })?;
            (seg.tmp_dir.clone(), seg.source_seg_id)
        };

        let meta_path = format!("{tmp_dir}/meta.bin");
        if !self.files.exists(&meta_path)? {
            return Err(Error::new(
                ErrorCode::BackupCorrupted,
                format!("VectorStore unit '{unit_name}' is missing meta.bin"),
            ));
        }
        let meta_bytes = read_all_file(self.files.as_ref(), &meta_path)?;
        let meta = SegmentMeta::decode(&meta_bytes).map_err(map_corrupt)?;
        if meta.id != expected_id {
            return Err(Error::new(
                ErrorCode::BackupCorrupted,
                format!(
                    "VectorStore unit '{unit_name}' meta.bin id {} does not match unit id {expected_id}",
                    meta.id
                ),
            ));
        }

        if let Some(seg) = self.staged.get_mut(unit_name) {
            if seg.meta.is_none() {
                self.unit_order.push(unit_name.to_owned());
            }
            seg.meta = Some(meta);
        }
        Ok(())
    }

    fn stage_inline_file(&mut self, rel_path: &str, bytes: &[u8]) -> Result<()> {
        self.ensure_staging()?;
        if rel_path != "manifest.bin" {
            return Err(Error::new(
                ErrorCode::BackupCorrupted,
                format!("unexpected inline file '{rel_path}' for VectorStore restore"),
            ));
        }
        let parsed = Manifest::decode(bytes).map_err(map_corrupt)?;
        self.manifest = Some(parsed);
        Ok(())
    }

    fn snapshot_stage_path(&mut self) -> Result<String> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "VectorStore table restores from segment units, not a snapshot stream",
        ))
    }

    fn commit(mut self: Box<Self>, sync: bool) -> Result<()> {
        self.ensure_staging()?;
        if self.unit_order.len() != self.staged.len() {
            self.cleanup_staged();
            self.state = RestoreSessionState::Aborted;
            return Err(Error::new(
                ErrorCode::BackupCorrupted,
                "VectorStore restore commit attempted with unfinished staged units",
            ));
        }

        // Resolve the ordered list of `(unit_name, tomb_rev)` from the staged manifest (or unit order).
        let plan: Vec<(String, u64)> = if let Some(ref manifest) = self.manifest {
            let mut list = Vec::with_capacity(manifest.entries.len());
            for entry in &manifest.entries {
                let unit_name = format!("seg_{:012}", entry.seg_id);
                if !self.staged.contains_key(&unit_name) {
                    self.cleanup_staged();
                    self.state = RestoreSessionState::Aborted;
                    return Err(Error::new(
                        ErrorCode::BackupCorrupted,
                        format!(
                            "VectorStore manifest references missing segment unit '{unit_name}'"
                        ),
                    ));
                }
                list.push((unit_name, entry.tomb_rev));
            }
            list
        } else {
            self.unit_order
                .iter()
                .map(|name| (name.clone(), 0u64))
                .collect()
        };

        // Pre-validate every referenced tombstone bitmap before acquiring the live write lock.
        let mut decoded_tombstones: Vec<Arc<RoaringBitmap>> = Vec::with_capacity(plan.len());
        for (unit_name, tomb_rev) in &plan {
            let seg = &self.staged[unit_name];
            if *tomb_rev == 0 {
                decoded_tombstones.push(Arc::new(RoaringBitmap::new()));
            } else {
                let tpath = format!("{}/tomb_{:08}.roar", seg.tmp_dir, tomb_rev);
                if !self.files.exists(&tpath)? {
                    self.cleanup_staged();
                    self.state = RestoreSessionState::Aborted;
                    return Err(Error::new(
                        ErrorCode::BackupCorrupted,
                        format!(
                            "VectorStore unit '{unit_name}' is missing tomb_{tomb_rev:08}.roar"
                        ),
                    ));
                }
                let bytes = read_all_file(self.files.as_ref(), &tpath)?;
                let bm = RoaringBitmap::deserialize_from(bytes.as_slice()).map_err(|e| {
                    Error::new(
                        ErrorCode::BackupCorrupted,
                        format!("corrupt VectorStore tombstones in '{unit_name}': {e}"),
                    )
                })?;
                decoded_tombstones.push(Arc::new(bm));
            }
        }

        let reg = self.files.caches().get::<VectorStoreRegistry>();
        let shared = reg.table(self.table.storage.table_id);
        let _guard = shared
            .write_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if shared.is_gone() {
            self.cleanup_staged();
            self.state = RestoreSessionState::Aborted;
            return Err(Error::new(
                ErrorCode::UnknownTable,
                format!(
                    "table {} was dropped before restore commit",
                    self.table.name
                ),
            ));
        }

        let mut published_dirs: Vec<String> = Vec::with_capacity(plan.len());
        let mut new_segments: Vec<Arc<Segment>> = Vec::with_capacity(plan.len());

        let stage_res: Result<()> = (|| {
            for ((unit_name, tomb_rev), tombstones) in plan.iter().zip(decoded_tombstones) {
                let staged = self.staged.remove(unit_name).ok_or_else(|| {
                    Error::new(
                        ErrorCode::BackupCorrupted,
                        format!("duplicate manifest entry for '{unit_name}'"),
                    )
                })?;
                let mut meta = staged.meta.ok_or_else(|| {
                    Error::new(
                        ErrorCode::BackupCorrupted,
                        format!("staged unit '{unit_name}' was not validated"),
                    )
                })?;

                let new_seg_id = shared.alloc_seg_id();
                let mut meta_dirty = false;
                if meta.id != new_seg_id {
                    meta.id = new_seg_id;
                    meta_dirty = true;
                }
                if remap_segment_index_ids(
                    self.files.as_ref(),
                    &staged.tmp_dir,
                    &mut meta,
                    &self.table,
                )? {
                    meta_dirty = true;
                }
                if meta_dirty {
                    let encoded = meta.encode()?;
                    write_all_file(
                        self.files.as_ref(),
                        &format!("{}/meta.bin", staged.tmp_dir),
                        &encoded,
                        sync,
                    )?;
                }

                let final_dir = shared.seg_dir(new_seg_id);
                self.files.rename_dir(&staged.tmp_dir, &final_dir)?;
                published_dirs.push(final_dir.clone());

                let opened = Segment::open(
                    Arc::clone(&self.files),
                    final_dir,
                    &self.table,
                    *tomb_rev,
                    tombstones,
                )
                .map_err(map_corrupt)?;
                new_segments.push(Arc::new(opened));
            }
            Ok(())
        })();

        if let Err(err) = stage_res {
            for dir in &published_dirs {
                let _ = self.files.remove_dir(dir);
            }
            self.cleanup_staged();
            self.state = RestoreSessionState::Aborted;
            return Err(err);
        }

        let cur = shared.current();
        let (next_segments, obsolete_dirs) = match self.mode {
            RestoreTableMode::Create | RestoreTableMode::Replace => {
                let obsolete: Vec<String> = cur.segments.iter().map(|s| s.dir.clone()).collect();
                (new_segments.clone(), obsolete)
            }
            RestoreTableMode::Append => {
                let mut merged = cur.segments.clone();
                merged.extend(new_segments.iter().cloned());
                (merged, Vec::new())
            }
        };

        let next_version = Version {
            segments: next_segments,
            next_seg_id: shared.high_water_seg_id().max(cur.next_seg_id),
            generation: cur.generation.saturating_add(1),
        };
        if let Err(err) = shared.publish(&self.files, next_version, obsolete_dirs, sync) {
            for dir in &published_dirs {
                let _ = self.files.remove_dir(dir);
            }
            self.cleanup_staged();
            self.state = RestoreSessionState::Aborted;
            return Err(err);
        }

        // Remove any leftover unreferenced staged dirs (none expected after validation).
        self.cleanup_staged();
        drop(_guard);

        // Prewarm restored segments within the standard 76 MiB RAM budget.
        let budget = AtomicU64::new(76 << 20);
        let mut total_vquant = 0u64;
        for seg in &new_segments {
            total_vquant = total_vquant.saturating_add(seg.prewarm_meta(&budget));
        }
        let rem = budget.load(Ordering::Relaxed);
        let per_seg_cap = if total_vquant <= rem {
            18 << 20
        } else {
            8 << 20
        };
        for seg in &new_segments {
            seg.prewarm_vectors(&budget, per_seg_cap);
        }
        for seg in &new_segments {
            seg.prewarm_graph_l0(&budget);
        }

        self.state = RestoreSessionState::Committed;
        Ok(())
    }

    fn abort(mut self: Box<Self>) {
        if self.state == RestoreSessionState::Staging {
            self.cleanup_staged();
            self.state = RestoreSessionState::Aborted;
        }
    }
}

fn parse_seg_unit_name(unit_name: &str) -> Result<u64> {
    let rest = unit_name.strip_prefix("seg_").ok_or_else(|| {
        Error::new(
            ErrorCode::BackupCorrupted,
            format!("invalid VectorStore segment unit name '{unit_name}'"),
        )
    })?;
    if rest.is_empty() || !rest.bytes().all(|b| b.is_ascii_digit()) {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            format!("invalid VectorStore segment unit name '{unit_name}'"),
        ));
    }
    rest.parse::<u64>().map_err(|_| {
        Error::new(
            ErrorCode::BackupCorrupted,
            format!("invalid VectorStore segment ID in '{unit_name}'"),
        )
    })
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
            format!("invalid relative path '{rel_path}' in VectorStore backup unit"),
        ));
    }
    Ok(())
}

fn map_corrupt(err: Error) -> Error {
    match err.error_code() {
        ErrorCode::FormatError | ErrorCode::ChecksumDoesntMatch | ErrorCode::CannotDecompress => {
            Error::new(
                ErrorCode::BackupCorrupted,
                format!("corrupt VectorStore backup data: {}", err.message()),
            )
        }
        _ => err,
    }
}

/**
 * Remap vector and full-text skipping index IDs (and rename `vquant_*`, `vgraph_*`, `tidx_*`
 * files/directories inside `seg_dir`) when restoring into a table whose catalog index UUIDs
 * differ from the backed-up source table (e.g., `RESTORE TABLE src AS dst`).
 */
fn remap_segment_index_ids(
    files: &dyn FileStore,
    seg_dir: &str,
    meta: &mut SegmentMeta,
    table: &TableDef,
) -> Result<bool> {
    let mut changed = false;

    let target_vec_ids: Vec<u128> = table
        .skipping_indexes()
        .iter()
        .filter(|i| matches!(i.kind, SkippingIndexKind::VectorSimilarity(_)))
        .map(|i| i.id)
        .collect();
    if !meta.vector_index_ids.is_empty()
        && meta.vector_index_ids.len() == target_vec_ids.len()
        && meta
            .vector_index_ids
            .iter()
            .any(|id| !target_vec_ids.contains(id))
    {
        let mut pending = Vec::with_capacity(meta.vector_index_ids.len());
        for (slot, &new_id) in meta.vector_index_ids.iter_mut().zip(&target_vec_ids) {
            let old_id = *slot;
            if old_id == new_id {
                continue;
            }
            let tag = NEXT_RESTORE_TMP.fetch_add(1, Ordering::Relaxed);
            let old_q = format!("{seg_dir}/vquant_{old_id:032x}.bin");
            let tmp_q = format!("{seg_dir}/tmp_vquant_{tag}.bin");
            if files.exists(&old_q)? {
                files.rename(&old_q, &tmp_q)?;
            }
            let old_g = format!("{seg_dir}/vgraph_{old_id:032x}.bin");
            let tmp_g = format!("{seg_dir}/tmp_vgraph_{tag}.bin");
            if files.exists(&old_g)? {
                files.rename(&old_g, &tmp_g)?;
            }
            pending.push((tmp_q, tmp_g, new_id));
            *slot = new_id;
            changed = true;
        }
        for (tmp_q, tmp_g, new_id) in pending {
            if files.exists(&tmp_q)? {
                files.rename(&tmp_q, &format!("{seg_dir}/vquant_{new_id:032x}.bin"))?;
            }
            if files.exists(&tmp_g)? {
                files.rename(&tmp_g, &format!("{seg_dir}/vgraph_{new_id:032x}.bin"))?;
            }
        }
    }

    let target_txt_ids: Vec<u128> = table
        .skipping_indexes()
        .iter()
        .filter(|i| matches!(i.kind, SkippingIndexKind::FullText(_)))
        .map(|i| i.id)
        .collect();
    if !meta.text_index_ids.is_empty()
        && meta.text_index_ids.len() == target_txt_ids.len()
        && meta
            .text_index_ids
            .iter()
            .any(|id| !target_txt_ids.contains(id))
    {
        let mut pending = Vec::with_capacity(meta.text_index_ids.len());
        for (slot, &new_id) in meta.text_index_ids.iter_mut().zip(&target_txt_ids) {
            let old_id = *slot;
            if old_id == new_id {
                continue;
            }
            let tag = NEXT_RESTORE_TMP.fetch_add(1, Ordering::Relaxed);
            let old_dir = format!("{seg_dir}/tidx_{old_id:032x}");
            let tmp_dir = format!("{seg_dir}/tmp_tidx_{tag}");
            if files.exists(&old_dir)? {
                files.rename_dir(&old_dir, &tmp_dir)?;
            }
            pending.push((tmp_dir, new_id));
            *slot = new_id;
            changed = true;
        }
        for (tmp_dir, new_id) in pending {
            if files.exists(&tmp_dir)? {
                files.rename_dir(&tmp_dir, &format!("{seg_dir}/tidx_{new_id:032x}"))?;
            }
        }
    }

    Ok(changed)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use coordinator_catalog::TableDef;
    use coordinator_files::{FileStore, MemFiles, TxCommitLog};
    use coordinator_memory::MemoryTracker;
    use coordinator_storage::{
        BackupPayloadKind, EngineState, ReadCtx, RestoreTableMode, RowLocator, ScanRequest,
        StorageEngine, TextScan, VectorScan, WriteCtx,
    };
    use coordinator_types::{DataType, ErrorCode, Row, Value};

    use crate::VectorStoreEngine;
    use crate::compaction::compact_all;
    use crate::settings::Settings;
    use crate::store::VectorStoreRegistry;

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

    fn make_search_table(table_id: u128, name: &str) -> TableDef {
        let sql = format!(
            "CREATE TABLE {name} (\
                id Int64, \
                body String, \
                emb Array(Float32), \
                INDEX idx_vec emb TYPE vector_similarity('hnsw', 'cosine_distance', 4), \
                INDEX idx_txt body TYPE full_text('simple')\
            ) ENGINE = VectorStore"
        );
        let coordinator_sql::Statement::CreateTable(stmt) =
            &coordinator_sql::parse(&sql).unwrap().statements[0]
        else {
            unreachable!()
        };
        let mut def = coordinator_catalog::table_def_from_ast(stmt, Some(&TestInference)).unwrap();
        def.storage.table_id = table_id;
        def.storage.own_files = true;
        // Distinct catalog index UUIDs per table verify cross-table restore remapping!
        def.storage.skipping_indexes[0].id = table_id * 100 + 1;
        def.storage.skipping_indexes[1].id = table_id * 100 + 2;
        def
    }

    fn insert_rows(
        engine: &VectorStoreEngine,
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

    fn delete_by_id(
        engine: &VectorStoreEngine,
        files: &Arc<dyn FileStore>,
        def: &TableDef,
        target_id: i64,
    ) {
        let state = EngineState::new(Arc::clone(files));
        let table = engine.open_table(&state, def, &[]).unwrap();
        let cols = [0usize];
        let mut cursor = table
            .scan(
                ReadCtx::new(files),
                &ScanRequest {
                    columns: Some(&cols),
                    include_row_locator: true,
                    ..ScanRequest::default()
                },
            )
            .unwrap();
        let mut to_delete = Vec::new();
        while let Some(row) = cursor.next_row().unwrap() {
            if row[0] == Value::Int64(target_id)
                && let Some(raw) = row.last().and_then(Value::as_u128)
            {
                to_delete.push(RowLocator::from_u128(raw));
            }
        }
        assert!(
            !to_delete.is_empty(),
            "expected to find row {target_id} to delete"
        );
        drop(cursor);
        table
            .stage_row_deletes(ReadCtx::new(files), &to_delete)
            .unwrap();
        let mut write_ctx = WriteCtx::new(files);
        table.prepare_statement(&mut write_ctx).unwrap();
        table.finish_statement(&mut write_ctx).unwrap();
    }

    fn scan_ids(
        engine: &VectorStoreEngine,
        files: &Arc<dyn FileStore>,
        def: &TableDef,
    ) -> Vec<i64> {
        let state = EngineState::new(Arc::clone(files));
        let table = engine.open_table(&state, def, &[]).unwrap();
        let cols = [0usize];
        let mut cursor = table
            .scan(
                ReadCtx::new(files),
                &ScanRequest {
                    columns: Some(&cols),
                    ..ScanRequest::default()
                },
            )
            .unwrap();
        let mut ids = Vec::new();
        while let Some(row) = cursor.next_row().unwrap() {
            if let Value::Int64(id) = row[0] {
                ids.push(id);
            }
        }
        ids.sort_unstable();
        ids
    }

    fn copy_backup_to_restore(
        src_files: &Arc<dyn FileStore>,
        dst_files: &Arc<dyn FileStore>,
        handle: &dyn coordinator_storage::TableBackupHandle,
        session: &mut dyn coordinator_storage::TableRestoreSession,
    ) {
        for inline in handle.inline_files() {
            session
                .stage_inline_file(&inline.rel_path, &inline.bytes)
                .unwrap();
        }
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

    fn collect_vector_morsel_ids(morsels: &dyn coordinator_storage::VectorScanMorsels) -> Vec<i64> {
        let memory = MemoryTracker::unlimited();
        let mut candidates = Vec::new();
        for m in 0..morsels.len() {
            let mut cur = morsels.open_candidates(m, &[], &memory).unwrap();
            while let Some(cand) = cur.next_candidate().unwrap() {
                candidates.push(cand);
            }
        }
        candidates.sort_by(|a, b| a.distance.total_cmp(&b.distance));
        let addrs: Vec<_> = candidates.into_iter().map(|c| c.address).collect();
        let mut mat = morsels.materialize(&addrs, &[0], &memory).unwrap();
        let mut ids = Vec::new();
        while let Some((_, row)) = mat.next_addressed_row().unwrap() {
            if let Value::Int64(id) = row[0] {
                ids.push(id);
            }
        }
        ids
    }

    #[test]
    fn backup_and_restore_preserves_tombstones_vector_hnsw_and_bm25_search() {
        let src_files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let dst_files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = VectorStoreEngine::new();
        let src_def = make_search_table(10, "docs_src");
        let dst_def = make_search_table(20, "docs_dst");

        engine
            .create_table(&mut WriteCtx::new(&src_files), &src_def)
            .unwrap();
        engine
            .create_table(&mut WriteCtx::new(&dst_files), &dst_def)
            .unwrap();

        assert!(engine.supports_online_backup());
        assert!(!engine.backup_supports_partitions());
        assert!(
            !engine
                .backup_table_has_data(src_files.as_ref(), &src_def)
                .unwrap()
        );

        insert_rows(
            &engine,
            &src_files,
            &src_def,
            vec![
                vec![
                    Value::Int64(1),
                    Value::string("distributed rust columnar database"),
                    Value::Array(
                        vec![
                            Value::Float64(1.0),
                            Value::Float64(0.0),
                            Value::Float64(0.0),
                            Value::Float64(0.0),
                        ]
                        .into(),
                    ),
                ],
                vec![
                    Value::Int64(2),
                    Value::string("deleted stale article"),
                    Value::Array(
                        vec![
                            Value::Float64(0.99),
                            Value::Float64(0.01),
                            Value::Float64(0.0),
                            Value::Float64(0.0),
                        ]
                        .into(),
                    ),
                ],
                vec![
                    Value::Int64(3),
                    Value::string("tropical mango smoothie"),
                    Value::Array(
                        vec![
                            Value::Float64(0.0),
                            Value::Float64(1.0),
                            Value::Float64(0.0),
                            Value::Float64(0.0),
                        ]
                        .into(),
                    ),
                ],
            ],
        );
        // Delete row 2 (creates a tombstone revision `tomb_00000001.roar`).
        delete_by_id(&engine, &src_files, &src_def, 2);
        assert!(
            engine
                .backup_table_has_data(src_files.as_ref(), &src_def)
                .unwrap()
        );

        let handle = engine
            .pin_table_backup(&src_files, &src_def, u64::MAX, None)
            .unwrap();
        assert_eq!(handle.payload_kind(), BackupPayloadKind::Units);
        assert_eq!(handle.units().len(), 1);
        assert_eq!(handle.inline_files().len(), 1);
        assert_eq!(handle.inline_files()[0].rel_path, "manifest.bin");
        assert!(handle.pinned_bytes() > 0);

        // Restore into a table with DIFFERENT table UUID and DIFFERENT index UUIDs!
        let mut session = engine
            .restore_table_begin(&dst_files, &dst_def, RestoreTableMode::Create, None)
            .unwrap();
        copy_backup_to_restore(&src_files, &dst_files, handle.as_ref(), session.as_mut());
        session.commit(false).unwrap();

        // Deleted row 2 must remain deleted.
        assert_eq!(scan_ids(&engine, &dst_files, &dst_def), vec![1, 3]);

        // Vector HNSW top-1 search near [1, 0, 0, 0] must return id=1 (skipping deleted id=2).
        let state = EngineState::new(Arc::clone(&dst_files));
        let table = engine.open_table(&state, &dst_def, &[]).unwrap();
        let query_vec = Value::Array(
            vec![
                Value::Float64(1.0),
                Value::Float64(0.0),
                Value::Float64(0.0),
                Value::Float64(0.0),
            ]
            .into(),
        );
        let query_ty = DataType::Array(Arc::new(DataType::Float32));
        let cols = [0usize];

        let vec_morsels = table
            .parallel_vector_scan(
                ReadCtx::new(&dst_files),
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
            .expect("vector search must be supported on restored VectorStore table");
        assert_eq!(collect_vector_morsel_ids(vec_morsels.as_ref()), vec![1]);

        // BM25 full-text search for "columnar" must return id=1.
        let txt_morsels = table
            .parallel_vector_scan(
                ReadCtx::new(&dst_files),
                &ScanRequest {
                    columns: Some(&cols),
                    text: Some(TextScan {
                        index: dst_def.skipping_indexes()[1].id,
                        query: "columnar",
                        candidates: 5,
                        global_stats: None,
                    }),
                    ..ScanRequest::default()
                },
                1024,
            )
            .unwrap()
            .expect("BM25 search must be supported on restored VectorStore table");
        assert_eq!(collect_vector_morsel_ids(txt_morsels.as_ref()), vec![1]);

        // Append mode into non-empty table allocates non-colliding segment IDs.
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
        assert_eq!(scan_ids(&engine, &dst_files, &dst_def), vec![1, 1, 3, 3]);
    }

    #[test]
    fn concurrent_writes_and_compaction_respect_snapshot_lsn_and_pin() {
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = VectorStoreEngine::new();
        let def = make_search_table(30, "live_vs");
        engine
            .create_table(&mut WriteCtx::new(&files), &def)
            .unwrap();

        insert_rows(
            &engine,
            &files,
            &def,
            vec![vec![
                Value::Int64(1),
                Value::string("v1 doc"),
                Value::Array(
                    vec![
                        Value::Float64(1.0),
                        Value::Float64(0.0),
                        Value::Float64(0.0),
                        Value::Float64(0.0),
                    ]
                    .into(),
                ),
            ]],
        );

        let lsn_guard = TxCommitLog::of(files.as_ref()).pin_snapshot();
        let snapshot_lsn = lsn_guard.lsn();

        // Concurrent insert arrives AFTER snapshot_lsn.
        insert_rows(
            &engine,
            &files,
            &def,
            vec![vec![
                Value::Int64(2),
                Value::string("v2 doc after lsn"),
                Value::Array(
                    vec![
                        Value::Float64(0.0),
                        Value::Float64(1.0),
                        Value::Float64(0.0),
                        Value::Float64(0.0),
                    ]
                    .into(),
                ),
            ]],
        );

        let handle = engine
            .pin_table_backup(&files, &def, snapshot_lsn, None)
            .unwrap();
        drop(lsn_guard);

        assert_eq!(handle.units().len(), 1);
        let pinned_seg_dir = format!(
            "{}/{}",
            coordinator_types::table_data_path(def.storage.table_id),
            handle.units()[0].name
        );

        // Run compaction while backup handle is pinned: old segment must stay on disk!
        let shared = files
            .caches()
            .get::<VectorStoreRegistry>()
            .table(def.storage.table_id);
        let compacted = compact_all(&files, &shared, &def, Settings::default(), None).unwrap();
        assert!(compacted);
        assert!(
            files.exists(&pinned_seg_dir).unwrap(),
            "pinned segment must not be deleted by compaction while backup handle is alive"
        );

        // Dropping backup handle releases the SnapshotPin and retires the obsolete segment.
        drop(handle);
        assert!(
            !files.exists(&pinned_seg_dir).unwrap(),
            "dropping backup handle must immediately retire obsolete compacted segment"
        );
    }

    #[test]
    fn corrupt_manifest_and_partition_filter_and_abort_cleanup() {
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = VectorStoreEngine::new();
        let def = make_search_table(40, "err_vs");
        engine
            .create_table(&mut WriteCtx::new(&files), &def)
            .unwrap();

        let part_err = engine
            .pin_table_backup(&files, &def, u64::MAX, Some(&["2026".to_owned()]))
            .err()
            .unwrap();
        assert_eq!(part_err.error_code(), ErrorCode::UnsupportedFeature);

        let mut session = engine
            .restore_table_begin(&files, &def, RestoreTableMode::Create, None)
            .unwrap();
        let err = session
            .stage_inline_file("manifest.bin", b"not-a-manifest")
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::BackupCorrupted);

        let staged_meta = session
            .stage_file_path("seg_000000000001", "meta.bin")
            .unwrap();
        files
            .create(&staged_meta)
            .unwrap()
            .write_all_at(b"bad", 0)
            .unwrap();
        let unit_err = session.finish_unit("seg_000000000001", None).unwrap_err();
        assert_eq!(unit_err.error_code(), ErrorCode::BackupCorrupted);

        session.abort();
        let entries = files
            .list(&coordinator_types::table_data_path(def.storage.table_id))
            .unwrap();
        assert!(entries.iter().all(|e| !e.starts_with("tmp_restore_")));
    }

    #[test]
    fn compaction_and_delete_between_lsn_pin_and_pin_table_backup_keep_files_alive_after_phase2_drop()
     {
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let dst_files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = VectorStoreEngine::new();
        let def = make_search_table(50, "race_vs");
        let dst_def = make_search_table(51, "race_vs_dst");
        engine
            .create_table(&mut WriteCtx::new(&files), &def)
            .unwrap();
        engine
            .create_table(&mut WriteCtx::new(&dst_files), &dst_def)
            .unwrap();

        insert_rows(
            &engine,
            &files,
            &def,
            vec![
                vec![
                    Value::Int64(1),
                    Value::string("row one"),
                    Value::Array(
                        vec![
                            Value::Float64(1.0),
                            Value::Float64(0.0),
                            Value::Float64(0.0),
                            Value::Float64(0.0),
                        ]
                        .into(),
                    ),
                ],
                vec![
                    Value::Int64(2),
                    Value::string("row two"),
                    Value::Array(
                        vec![
                            Value::Float64(0.0),
                            Value::Float64(1.0),
                            Value::Float64(0.0),
                            Value::Float64(0.0),
                        ]
                        .into(),
                    ),
                ],
                vec![
                    Value::Int64(3),
                    Value::string("row three"),
                    Value::Array(
                        vec![
                            Value::Float64(0.0),
                            Value::Float64(0.0),
                            Value::Float64(1.0),
                            Value::Float64(0.0),
                        ]
                        .into(),
                    ),
                ],
            ],
        );
        // Delete row 3 BEFORE the backup snapshot so seg_1 has `tomb_00000001.roar`.
        delete_by_id(&engine, &files, &def, 3);

        // Phase 2 begins (mirrors `backup/runner.rs`): pin both `phase2_pin` and `lsn_guard`.
        let phase2_pin = files.snapshots().pin();
        let lsn_guard = TxCommitLog::of(files.as_ref()).pin_snapshot();
        let snapshot_lsn = lsn_guard.lsn();

        // Concurrent DELETE (bumps tomb_rev 1 -> 2, retiring `tomb_00000001.roar`) AND
        // concurrent INSERT + compaction (retiring `seg_000000000001`) arrive AFTER
        // `snapshot_lsn` was captured and BEFORE `pin_table_backup` runs!
        delete_by_id(&engine, &files, &def, 2);
        insert_rows(
            &engine,
            &files,
            &def,
            vec![vec![
                Value::Int64(4),
                Value::string("row four after snapshot"),
                Value::Array(
                    vec![
                        Value::Float64(0.0),
                        Value::Float64(0.0),
                        Value::Float64(0.0),
                        Value::Float64(1.0),
                    ]
                    .into(),
                ),
            ]],
        );
        let shared = files
            .caches()
            .get::<VectorStoreRegistry>()
            .table(def.storage.table_id);
        assert!(compact_all(&files, &shared, &def, Settings::default(), None).unwrap());

        // Now Phase 2 calls `pin_table_backup` and immediately drops `lsn_guard` + `phase2_pin`.
        let handle = engine
            .pin_table_backup(&files, &def, snapshot_lsn, None)
            .unwrap();
        drop(lsn_guard);
        drop(phase2_pin);

        assert_eq!(handle.units().len(), 1);
        let pinned_seg_dir = format!(
            "{}/{}",
            coordinator_types::table_data_path(def.storage.table_id),
            handle.units()[0].name
        );
        assert!(
            files.exists(&pinned_seg_dir).unwrap(),
            "leased segment directory must remain intact after phase2_pin drops"
        );
        assert!(
            files
                .exists(&format!("{pinned_seg_dir}/tomb_00000001.roar"))
                .unwrap(),
            "leased tombstone revision must remain intact after phase2_pin drops"
        );

        // Phase 4 copies the pinned unit and restores exact pre-delete/pre-compaction rows [1, 2].
        let mut session = engine
            .restore_table_begin(&dst_files, &dst_def, RestoreTableMode::Create, None)
            .unwrap();
        copy_backup_to_restore(&files, &dst_files, handle.as_ref(), session.as_mut());
        session.commit(false).unwrap();
        assert_eq!(scan_ids(&engine, &dst_files, &dst_def), vec![1, 2]);

        // Dropping the backup handle releases the VersionLease and immediately reclaims the segment.
        drop(handle);
        assert!(
            !files.exists(&pinned_seg_dir).unwrap(),
            "dropping backup handle must immediately reclaim deferred segment directory"
        );
    }

    #[test]
    fn cold_table_backup_append_restore_and_all_tombstoned_has_data() {
        let dir =
            std::env::temp_dir().join(format!("coordinator_vs_backup_cold_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let src_def = make_search_table(60, "cold_src");
        let engine = VectorStoreEngine::new();

        // Populate `src_def` on disk, then drop the FileStore (clearing `VectorStoreRegistry`).
        {
            let files: Arc<dyn FileStore> = Arc::new(coordinator_files::DiskFiles::new(&dir));
            engine
                .create_table(&mut WriteCtx::new(&files), &src_def)
                .unwrap();
            insert_rows(
                &engine,
                &files,
                &src_def,
                vec![vec![
                    Value::Int64(10),
                    Value::string("persisted cold row"),
                    Value::Array(
                        vec![
                            Value::Float64(1.0),
                            Value::Float64(0.0),
                            Value::Float64(0.0),
                            Value::Float64(0.0),
                        ]
                        .into(),
                    ),
                ]],
            );
        }

        // Open a brand-new `DiskFiles` handle with an empty cache (no prior `recover` / `open_table`).
        let cold_files: Arc<dyn FileStore> = Arc::new(coordinator_files::DiskFiles::new(&dir));
        assert!(
            engine
                .backup_table_has_data(cold_files.as_ref(), &src_def)
                .unwrap()
        );
        let handle = engine
            .pin_table_backup(&cold_files, &src_def, u64::MAX, None)
            .unwrap();
        assert_eq!(
            handle.units().len(),
            1,
            "cold backup must recover manifest.bin instead of emitting 0 segments"
        );

        // Append-restore onto the same cold table via a fresh handle (empty cache) must preserve
        // existing row 10 and allocate a non-colliding segment ID.
        let cold_files2: Arc<dyn FileStore> = Arc::new(coordinator_files::DiskFiles::new(&dir));
        let mut append_session = engine
            .restore_table_begin(&cold_files2, &src_def, RestoreTableMode::Append, None)
            .unwrap();
        copy_backup_to_restore(
            &cold_files,
            &cold_files2,
            handle.as_ref(),
            append_session.as_mut(),
        );
        append_session.commit(false).unwrap();
        assert_eq!(scan_ids(&engine, &cold_files2, &src_def), vec![10, 10]);

        // Deleting all rows and reopening cold must report `backup_table_has_data == false`.
        delete_by_id(&engine, &cold_files2, &src_def, 10);
        drop(handle);
        drop(cold_files);
        drop(cold_files2);

        let cold_files3: Arc<dyn FileStore> = Arc::new(coordinator_files::DiskFiles::new(&dir));
        assert!(
            !engine
                .backup_table_has_data(cold_files3.as_ref(), &src_def)
                .unwrap(),
            "cold table with all rows tombstoned must report no live data"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
