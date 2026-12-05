/*!
 * [`Observer`]: what a test can watch of the engine at work. The engine built by the
 * registry has none; a test builds one with
 * [`MergeColumnsEngine::with_observer`](crate::MergeColumnsEngine::with_observer) to count
 * the granules a scan selects, to see the columns it reads and the threads that read the
 * morsels of a split scan, to hold a background merge at a step while other connections
 * work, or to stop the process at a step of writing and check what a reopened database
 * loads.
 */

/** What made a part. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Work {
    /** An `INSERT`. */
    Insert,
    /** A merge (`OPTIMIZE TABLE`, or a background merge). */
    Merge,
    /** A mutation: a new version of a part. */
    Mutation,
}

/**
 * A step of writing a table, in the order they come. A merge reaches
 * [`MergeStarted`](Point::MergeStarted) and its
 * [`MergeGranuleWritten`](Point::MergeGranuleWritten)s while it writes, and then the others.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Point {
    /** The proposed column definition is validated; the catalog writer lock is not held. */
    ColumnDefinitionPrepared,
    /** A column mutation and its durable intent exist; its catalog is not committed yet. */
    ColumnMutationPrepared,
    /** A column mutation's catalog committed; its durable intent still needs finalization. */
    ColumnMutationCatalogCommitted,
    /** A merge starts reading its inputs; nothing of its part is written yet. */
    MergeStarted,
    /**
     * A merge wrote one granule of its part under the part's temporary name. An observer
     * that waits here holds the merge in the middle; a merge checks its cancel right
     * after.
     */
    MergeGranuleWritten,
    /** A part is written under its temporary name; nothing of it is synced yet. */
    PartWritten(Work),
    /**
     * A statement's part is where `sync_on_insert` wants it: durable when the setting is
     * on, and only then. A merge's part never is, and does not reach this.
     */
    PartSynced(Work),
    /**
     * The mask of a mutation's new version of a part is written under the version's temporary
     * name; its `meta` is not, and the versions of the other parts may not be.
     */
    MaskWritten,
    /** A part has its name; the table does not list it yet. */
    PartRenamed(Work),
    /**
     * The directory is where `sync_on_rename` wants it: the renames durable when the
     * setting is on, and only then.
     */
    Synced,
    /** The table lists the part: the next statement reads it. */
    PartsPublished,
    /**
     * A cleanup took a replaced part's name away (`tmp_delete_<name>`), and its files are still
     * there. It comes apart from the steps above, long after them.
     */
    PartRemoving,
}

/**
 * Watches the engine. Every method has a default that does nothing.
 *
 * # Examples
 *
 * ```
 * use std::sync::Arc;
 * use std::sync::atomic::{AtomicU64, Ordering};
 * use coordinator_storage_mergecolumns::{MergeColumnsEngine, Observer};
 *
 * #[derive(Default)]
 * struct Granules(AtomicU64);
 *
 * impl Observer for Granules {
 *     fn granules_selected(&self, _table: &str, granules: u64) {
 *         self.0.fetch_add(granules, Ordering::Relaxed);
 *     }
 * }
 *
 * let granules = Arc::new(Granules::default());
 * let engine = MergeColumnsEngine::with_observer(granules.clone());
 * # let _ = engine;
 * ```
 */
pub trait Observer: Send + Sync {
    /** A parallel reader decoded this compressed file block after a cache miss. */
    fn block_decoded(&self, _path: &str, _offset: u64) {}

    /** A write of `table` reached `point`. */
    fn reached(&self, table: &str, point: Point) {
        let _ = (table, point);
    }

    /**
     * A scan of `table` selected `granules` granules of one part after skipping those
     * outside its key ranges and those whose every row is removed: it reads them, or
     * counts their rows. A split scan tells the granules of each morsel as a thread
     * opens it (one call a part of the morsel), so every granule read is told once.
     */
    fn granules_selected(&self, table: &str, granules: u64) {
        let _ = (table, granules);
    }

    /**
     * A mutation loaded granule `granule` to evaluate its rows or rewrite changed columns.
     * A preliminary search for a matching row can load a granule again when it rewrites.
     */
    fn mutation_granule_read(&self, table: &str, granule: u64) {
        let _ = (table, granule);
    }

    /**
     * A scan of `table` starts, reading the stored columns at `positions` (ascending,
     * positions in the table's columns): empty when the statement reads none, such as
     * `count()`.
     */
    fn columns_read(&self, table: &str, positions: &[usize]) {
        let _ = (table, positions);
    }

    /** A granule was filtered by PREWHERE before remaining columns were read. */
    fn prewhere_granule(&self, table: &str, survivors: usize) {
        let _ = (table, survivors);
    }

    /** Stored columns actually decoded for the current granule. */
    fn granule_columns_read(&self, table: &str, positions: &[usize]) {
        let _ = (table, positions);
    }

    /**
     * A thread starts reading morsel `morsel` of a split scan of `table` (see
     * `StorageTable::parallel_scan`), on the thread that reads it.
     */
    fn morsel_opened(&self, table: &str, morsel: usize) {
        let _ = (table, morsel);
    }

    /** A worker opened one HNSW (`ann`) or exact-fallback vector task. */
    fn ann_task(&self, table: &str, ann: bool) {
        let _ = (table, ann);
    }

    /** HNSW returned this many approximate candidates before exact rescoring. */
    fn ann_candidates(&self, table: &str, candidates: u64) {
        let _ = (table, candidates);
    }

    /** Approximate HNSW distance retained for diagnostics, never used as the final key. */
    fn ann_approximate_distance(&self, table: &str, distance: f64) {
        let _ = (table, distance);
    }

    /** Exact distances were computed for this many ANN or fallback candidates. */
    fn ann_rescored(&self, table: &str, rows: u64) {
        let _ = (table, rows);
    }

    /** This many exact-scored candidates passed every residual filter. */
    fn ann_rows_after_filter(&self, table: &str, rows: u64) {
        let _ = (table, rows);
    }

    /** Final materialization selected this many granules after the global top-k. */
    fn ann_materialization_granules(&self, table: &str, granules: u64) {
        let _ = (table, granules);
    }
}
