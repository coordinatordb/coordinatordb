/*!
 * Engine-neutral online backup and restore contracts implemented by storage engines.
 *
 * Concrete engines (columnar part stores, RAM-resident stores, disk-backed search stores)
 * implement [`StorageEngine::pin_table_backup`](crate::StorageEngine::pin_table_backup) and
 * [`StorageEngine::restore_table_begin`](crate::StorageEngine::restore_table_begin) using
 * these neutral types so upper layers never import concrete engine crates or object-store
 * crates.
 */

use std::io::Write;

use coordinator_files::RemoteBlobRef;
use coordinator_types::Result;

/** Logical storage layout kind of a backed-up table payload (engine-agnostic). */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackupPayloadKind {
    /** Directory-based immutable units (e.g. columnar parts or search segments). */
    Units,
    /** Single consistent binary snapshot stream (e.g. RAM-resident table image). */
    SnapshotStream,
}

/** One physical file inside a backed-up unit on [`coordinator_files::FileStore`]. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupFileItem {
    /** Relative path within the unit (POSIX `/`, never starts with `/` or `..`). */
    pub rel_path: String,
    /** Full virtual path in `FileStore` passed to `FileStore::open_read`. */
    pub virtual_path: String,
    /** Exact file size in bytes captured at snapshot time. */
    pub size: u64,
    /** Optional remote object pointer enabling zero-copy same-bucket `CopyObject`. */
    pub remote_blob: Option<RemoteBlobRef>,
}

/** One synthetic in-memory file generated from a pinned version (e.g. `manifest.bin`). */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupInlineFile {
    /** Relative path within the table's backup directory (POSIX `/`). */
    pub rel_path: String,
    /** Exact file bytes serialized from the pinned snapshot. */
    pub bytes: Vec<u8>,
}

/** One immutable unit (part directory or segment directory) inside a table backup. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupUnit {
    /** Stable unit directory name (e.g. `202601_1_4_1` or `seg_000000000001`). */
    pub name: String,
    /** Optional partition identifier (`Some("202601")` for partitioned units, `None` otherwise). */
    pub partition_id: Option<String>,
    /** Deterministically ordered list of physical files belonging to this unit. */
    pub files: Vec<BackupFileItem>,
    /** Optional opaque engine-specific metadata JSON persisted verbatim in `backup.json`. */
    pub metadata_json: Option<String>,
}

/**
 * RAII handle pinning one table's point-in-time snapshot (`SnapshotPin` and immutable
 * version handle) for the duration of that table's backup transfer.
 *
 * Dropping this handle immediately releases the table's snapshot pin and unblocks
 * background cleanup/GC for that table while remaining tables continue copying.
 */
pub trait TableBackupHandle: Send {
    /** Whether this table backs up as discrete immutable [`BackupUnit`]s or a single binary stream. */
    fn payload_kind(&self) -> BackupPayloadKind;

    /** Exact bytes pinned by this handle, reported live in `system.backups.pinned_bytes`. */
    fn pinned_bytes(&self) -> u64;

    /** Immutable file units to copy (non-empty for [`BackupPayloadKind::Units`] engines). */
    fn units(&self) -> &[BackupUnit];

    /** Synthetic files emitted directly from the pinned snapshot (e.g. `manifest.bin`). */
    fn inline_files(&self) -> &[BackupInlineFile];

    /**
     * Monotonic snapshot sequence number for [`BackupPayloadKind::SnapshotStream`] engines,
     * enabling incremental reuse when unchanged since `base_backup`.
     */
    fn snapshot_sequence(&self) -> Option<u64> {
        None
    }

    /**
     * Stream a self-contained binary snapshot directly to `writer` in bounded chunks.
     *
     * # Returns
     *
     * Total uncompressed bytes written to `writer`.
     *
     * # Errors
     *
     * - `UNSUPPORTED_FEATURE` for [`BackupPayloadKind::Units`] engines.
     * - `IO_ERROR` if writing to `writer` fails.
     */
    fn write_snapshot_stream(&self, writer: &mut dyn Write) -> Result<u64>;
}

/** Conflict and write policy passed to [`crate::StorageEngine::restore_table_begin`]. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoreTableMode {
    /** Table is freshly created or verified empty before loading data. */
    Create,
    /** Existing data (or only matching partitions when filtered) is replaced atomically on commit. */
    Replace,
    /** Restored units or rows are appended with freshly allocated block/segment IDs. */
    Append,
}

/**
 * Transactional staging session for restoring one table's data.
 *
 * All files are written into isolated temporary staging paths until [`Self::commit`]
 * publishes them atomically. Calling [`Self::abort`] or dropping an uncommitted session
 * cleans up all staged files and leaves the live table untouched.
 */
pub trait TableRestoreSession: Send {
    /**
     * Allocate a staging virtual path on `FileStore` for `(unit_name, rel_path)`.
     *
     * # Errors
     *
     * Returns `IO_ERROR` if staging directories cannot be created, or `UNSUPPORTED_FEATURE`
     * for stream-only engines.
     */
    fn stage_file_path(&mut self, unit_name: &str, rel_path: &str) -> Result<String>;

    /**
     * Attempt a server-side `CopyObject` from an existing same-bucket remote backup object
     * into a fresh live-disk-owned blob inside the staged unit.
     *
     * # Returns
     *
     * `Ok(true)` if copied server-side with zero host data transfer, or `Ok(false)` to fall
     * back to streaming bytes into [`Self::stage_file_path`].
     *
     * # Errors
     *
     * Returns `BACKUP_CORRUPTED`, `IO_ERROR`, or `OBJECT_STORAGE_ERROR` on failure.
     */
    fn try_copy_remote_blob(
        &mut self,
        unit_name: &str,
        rel_path: &str,
        src_bucket_root: &str,
        src_key: &str,
        expected_size: u64,
        crc32c: u32,
    ) -> Result<bool>;

    /**
     * Validate and finalize one staged unit (part or segment) after all its files are written.
     *
     * # Errors
     *
     * Returns `BACKUP_CORRUPTED`, `FORMAT_ERROR`, or `IO_ERROR` if the staged unit is invalid.
     */
    fn finish_unit(&mut self, unit_name: &str, metadata_json: Option<&str>) -> Result<()>;

    /**
     * Write one synthetic/inline file (such as `manifest.bin`) into the staging area.
     *
     * # Errors
     *
     * Returns `IO_ERROR` or `FORMAT_ERROR` if the inline file cannot be staged.
     */
    fn stage_inline_file(&mut self, rel_path: &str, bytes: &[u8]) -> Result<()>;

    /**
     * Return a staging virtual path for a [`BackupPayloadKind::SnapshotStream`] image.
     *
     * # Errors
     *
     * Returns `UNSUPPORTED_FEATURE` for unit-based engines or `IO_ERROR` on staging errors.
     */
    fn snapshot_stage_path(&mut self) -> Result<String>;

    /**
     * Atomically publish all staged data into the live table and rebuild any auxiliary
     * indexes or caches.
     *
     * # Errors
     *
     * Returns `BACKUP_CORRUPTED`, `FORMAT_ERROR`, `IO_ERROR`, or constraint violation errors
     * (in [`RestoreTableMode::Append`]) if publication fails; failed commits leave the live
     * table unchanged.
     */
    fn commit(self: Box<Self>, sync: bool) -> Result<()>;

    /** Discard all staged files and leave the live table untouched. */
    fn abort(self: Box<Self>);
}
