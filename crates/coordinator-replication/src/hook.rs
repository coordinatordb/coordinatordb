/*!
 * Process-local replication hook installed inside `FileStore::caches()`.
 *
 * Storage engines (`ColumnStore`, `MemoryStore`) and `SqlEngine` DDL emit committed changes
 * into this hook without creating circular dependencies on networking or CLI crates.
 */

use crate::cursor::{PartRef, ReplicationEntry};
use coordinator_files::{FileStore, QueryIo};
use coordinator_types::Result;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError, RwLock};

/**
 * Callback implemented by the server's primary replication service and registered in
 * [`ReplicationHookSlot`].
 */
pub trait ReplicationSink: Send + Sync {
    /** Record one committed entry into the shard's replication log, returning `(epoch, lsn)`. */
    fn append_entry(&self, entry: ReplicationEntry) -> Result<(u64, u64)>;

    /** Current `(epoch, head_lsn)` of the shard log (used for `semi_sync` after background mutations). */
    fn head_lsn(&self) -> (u64, u64);

    /**
     * Resolve `(db_name, is_system_or_temp)` for `table_id` if needed.
     * Returning `None` skips replication (e.g. `system.*` or temporary table).
     */
    fn resolve_table_database(&self, table_id: u128) -> Option<String>;
}

/**
 * Shared slot stored in [`FileStore::caches()`] for every opened server database.
 *
 * Also carries the live `replica_readonly` flag so `ColumnStore` background merges/TTL
 * and SQL write guards dynamically adapt when `SYSTEM PROMOTE REPLICA` runs.
 */
#[derive(Default)]
pub struct ReplicationHookSlot {
    sink: RwLock<Option<Arc<dyn ReplicationSink>>>,
    replica_readonly: AtomicBool,
    fenced_readonly: AtomicBool,
}

impl ReplicationHookSlot {
    /** Fetch (or lazily initialize) the shared slot for `files`. */
    pub fn of(files: &dyn FileStore) -> Arc<Self> {
        files.caches().get::<Self>()
    }

    /** Install or clear the active [`ReplicationSink`]. */
    pub fn set_sink(&self, sink: Option<Arc<dyn ReplicationSink>>) {
        *self.sink.write().unwrap_or_else(PoisonError::into_inner) = sink;
    }

    /** Clone the currently installed [`ReplicationSink`], if any. */
    pub fn sink(&self) -> Option<Arc<dyn ReplicationSink>> {
        self.sink
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /** Mark whether this server is currently operating as a read-only replica. */
    pub fn set_replica_readonly(&self, readonly: bool) {
        self.replica_readonly.store(readonly, Ordering::Release);
    }

    /** Whether this server is currently operating as a read-only replica. */
    pub fn is_replica_readonly(&self) -> bool {
        self.replica_readonly.load(Ordering::Acquire)
    }

    /** Mark whether this primary has been fenced by a higher peer epoch. */
    pub fn set_fenced_readonly(&self, fenced: bool) {
        self.fenced_readonly.store(fenced, Ordering::Release);
    }

    /** Whether this primary has been fenced and must reject user writes. */
    pub fn is_fenced_readonly(&self) -> bool {
        self.fenced_readonly.load(Ordering::Acquire)
    }

    /** Whether background merges/TTL on `ColumnStore` should be paused (true on replicas). */
    pub fn pause_background_maintenance(&self) -> bool {
        self.is_replica_readonly() || self.is_fenced_readonly()
    }

    /** Whether user SQL writes should be rejected right now (outside `suppress_replication` scopes). */
    pub fn reject_user_writes(&self) -> bool {
        if QueryIo::current().is_some_and(|io| io.suppress_replication()) {
            return false;
        }
        self.is_replica_readonly() || self.is_fenced_readonly()
    }

    /** Emit a canonical user DDL statement if replication is active and not suppressed. */
    pub fn emit_ddl(&self, db: &str, sql: &str) -> Result<()> {
        if QueryIo::current().is_some_and(|io| io.suppress_replication()) {
            return Ok(());
        }
        if db.eq_ignore_ascii_case("system")
            || db.eq_ignore_ascii_case("_temporary_and_external_tables")
        {
            return Ok(());
        }
        let Some(sink) = self.sink() else {
            return Ok(());
        };
        let (_epoch, lsn) = sink.append_entry(ReplicationEntry::Ddl {
            db: db.to_owned(),
            sql: sql.to_owned(),
        })?;
        if let Some(io) = QueryIo::current() {
            io.note_replicated_lsn(lsn);
        }
        Ok(())
    }

    /** Emit newly published `ColumnStore` parts (from insert, mutation, or merge). */
    pub fn emit_columnstore_parts(
        &self,
        table_id: u128,
        parts: Vec<PartRef>,
        replace_range: Option<(u64, u64)>,
    ) -> Result<()> {
        if parts.is_empty() || QueryIo::current().is_some_and(|io| io.suppress_replication()) {
            return Ok(());
        }
        let Some(sink) = self.sink() else {
            return Ok(());
        };
        let Some(db) = sink.resolve_table_database(table_id) else {
            return Ok(());
        };
        let (_epoch, lsn) = sink.append_entry(ReplicationEntry::ColumnStoreParts {
            db,
            table_id,
            parts,
            replace_range,
        })?;
        if let Some(io) = QueryIo::current() {
            io.note_replicated_lsn(lsn);
        }
        Ok(())
    }

    /** Emit a `ColumnStore` table truncation. */
    pub fn emit_columnstore_truncate(&self, table_id: u128) -> Result<()> {
        if QueryIo::current().is_some_and(|io| io.suppress_replication()) {
            return Ok(());
        }
        let Some(sink) = self.sink() else {
            return Ok(());
        };
        let Some(db) = sink.resolve_table_database(table_id) else {
            return Ok(());
        };
        let (_epoch, lsn) =
            sink.append_entry(ReplicationEntry::ColumnStoreTruncate { db, table_id })?;
        if let Some(io) = QueryIo::current() {
            io.note_replicated_lsn(lsn);
        }
        Ok(())
    }

    /** Emit a `ColumnStore` partition drop or detach. */
    pub fn emit_columnstore_drop_partition(
        &self,
        table_id: u128,
        partition_id: &str,
    ) -> Result<()> {
        if QueryIo::current().is_some_and(|io| io.suppress_replication()) {
            return Ok(());
        }
        let Some(sink) = self.sink() else {
            return Ok(());
        };
        let Some(db) = sink.resolve_table_database(table_id) else {
            return Ok(());
        };
        let (_epoch, lsn) = sink.append_entry(ReplicationEntry::ColumnStoreDropPartition {
            db,
            table_id,
            partition_id: partition_id.to_owned(),
        })?;
        if let Some(io) = QueryIo::current() {
            io.note_replicated_lsn(lsn);
        }
        Ok(())
    }

    /** Emit one committed `MemoryStore` table delta frame. */
    pub fn emit_memorystore_frame(
        &self,
        table_id: u128,
        sequence: u64,
        frame_bytes: Vec<u8>,
    ) -> Result<()> {
        if QueryIo::current().is_some_and(|io| io.suppress_replication()) {
            return Ok(());
        }
        let Some(sink) = self.sink() else {
            return Ok(());
        };
        let Some(db) = sink.resolve_table_database(table_id) else {
            return Ok(());
        };
        let (_epoch, lsn) = sink.append_entry(ReplicationEntry::MemoryStoreFrame {
            db,
            table_id,
            sequence,
            frame_bytes,
        })?;
        if let Some(io) = QueryIo::current() {
            io.note_replicated_lsn(lsn);
        }
        Ok(())
    }

    /** Emit one atomic multi-table `MemoryStore` constraint-group commit. */
    pub fn emit_memorystore_group(&self, frames: Vec<(u128, u64, Vec<u8>)>) -> Result<()> {
        if frames.is_empty() || QueryIo::current().is_some_and(|io| io.suppress_replication()) {
            return Ok(());
        }
        let Some(sink) = self.sink() else {
            return Ok(());
        };
        let mut group_db: Option<String> = None;
        let mut replicated_frames = Vec::with_capacity(frames.len());
        for frame in frames {
            if let Some(db) = sink.resolve_table_database(frame.0) {
                if group_db.is_none() {
                    group_db = Some(db);
                }
                replicated_frames.push(frame);
            }
        }
        let Some(db) = group_db else {
            return Ok(());
        };
        let (_epoch, lsn) = sink.append_entry(ReplicationEntry::MemoryStoreGroup {
            db,
            frames: replicated_frames,
        })?;
        if let Some(io) = QueryIo::current() {
            io.note_replicated_lsn(lsn);
        }
        Ok(())
    }

    /** Emit a durable sequence state advance (`nextval` cache chunk, `setval`, or `RESTART`). */
    pub fn emit_sequence_advance(
        &self,
        db: &str,
        sequence_id: u128,
        last_value: i128,
        is_called: bool,
    ) -> Result<()> {
        if QueryIo::current().is_some_and(|io| io.suppress_replication()) {
            return Ok(());
        }
        if db.eq_ignore_ascii_case("system")
            || db.eq_ignore_ascii_case("_temporary_and_external_tables")
        {
            return Ok(());
        }
        let Some(sink) = self.sink() else {
            return Ok(());
        };
        let (_epoch, lsn) = sink.append_entry(ReplicationEntry::SequenceAdvance {
            db: db.to_owned(),
            sequence_id,
            last_value,
            is_called,
        })?;
        if let Some(io) = QueryIo::current() {
            io.note_replicated_lsn(lsn);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct RecordingSink {
        persistent_table: u128,
        entries: Mutex<Vec<ReplicationEntry>>,
    }

    impl ReplicationSink for RecordingSink {
        fn append_entry(&self, entry: ReplicationEntry) -> Result<(u64, u64)> {
            let mut entries = self.entries.lock().unwrap();
            entries.push(entry);
            Ok((1, entries.len() as u64))
        }

        fn head_lsn(&self) -> (u64, u64) {
            (1, self.entries.lock().unwrap().len() as u64)
        }

        fn resolve_table_database(&self, table_id: u128) -> Option<String> {
            (table_id == self.persistent_table).then(|| "default".to_owned())
        }
    }

    #[test]
    fn emit_memorystore_group_filters_non_replicated_tables_in_any_order() {
        let persistent_id = 200u128;
        let temp_id = 100u128;
        let sink = Arc::new(RecordingSink {
            persistent_table: persistent_id,
            entries: Mutex::new(Vec::new()),
        });
        let slot = ReplicationHookSlot::default();
        slot.set_sink(Some(sink.clone()));

        // Temporary table sorted before persistent table must not drop the persistent frame.
        slot.emit_memorystore_group(vec![(temp_id, 1, vec![1]), (persistent_id, 2, vec![2, 3])])
            .unwrap();

        // Persistent table sorted before temporary table must strip the temporary frame.
        slot.emit_memorystore_group(vec![(persistent_id, 3, vec![4]), (temp_id, 2, vec![5])])
            .unwrap();

        // Group containing only temporary tables emits nothing.
        slot.emit_memorystore_group(vec![(temp_id, 3, vec![6])])
            .unwrap();

        let recorded = sink.entries.lock().unwrap();
        assert_eq!(
            *recorded,
            vec![
                ReplicationEntry::MemoryStoreGroup {
                    db: "default".to_owned(),
                    frames: vec![(persistent_id, 2, vec![2, 3])],
                },
                ReplicationEntry::MemoryStoreGroup {
                    db: "default".to_owned(),
                    frames: vec![(persistent_id, 3, vec![4])],
                },
            ]
        );
    }
}
