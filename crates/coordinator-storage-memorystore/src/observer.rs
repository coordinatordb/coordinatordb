/*! Test observation points for MemoryStore publication and recovery. */

/** A durable write or recovery boundary. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Point {
    BeforeAppend,
    Appended,
    Synced,
    BeforePublish,
    Published,
    RecoveryStarted,
    RecoveryFinished,
    SnapshotBlockWritten,
    SnapshotTailCopied,
    SnapshotSynced,
    SnapshotRenamed,
    SnapshotDirectorySynced,
    SnapshotCancelled,
}

/** A recovered block's physical identity and cumulative deletion mask. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveredBlock {
    pub id: u64,
    pub rows: u64,
    pub removed: Vec<u64>,
}

/**
 * Watches the engine. Every method has a default that does nothing. The boundary hooks let
 * integration tests hold concurrent writers or abort a child without changing production flow.
 */
pub trait Observer: Send + Sync {
    /** A statement published a new version with these logical rows and physical bytes. */
    fn published(&self, table: &str, rows: u64, bytes: u64) {
        let _ = (table, rows, bytes);
    }

    /** Compaction rewrote `blocks` blocks of `table`. */
    fn rewritten(&self, table: &str, blocks: u64) {
        let _ = (table, blocks);
    }

    /** A group-commit leader synchronized `batch` files including `table`'s. */
    fn group_sync(&self, table: &str, batch: usize) {
        let _ = (table, batch);
    }

    /** A write or recovery reached `point`. */
    fn reached(&self, table: &str, point: Point) {
        let _ = (table, point);
    }

    /** Recovery restored this sequence and physical state. */
    fn recovered(&self, table: &str, commit: u64, next_block: u64, blocks: &[RecoveredBlock]) {
        let _ = (table, commit, next_block, blocks);
    }
}
