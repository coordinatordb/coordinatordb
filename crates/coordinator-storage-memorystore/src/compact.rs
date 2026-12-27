/*!
 * Compaction of `MemoryStore` tables (see [`coordinator_storage::maintenance`]): a statement that
 * leaves sparse blocks (half of whose rows or more are removed) has them rewritten without
 * their removed rows on the maintenance pool.
 *
 * The plan takes the sparse blocks of the current version, which are immutable and shared
 * (`Arc`), so the rewrite reads them with no lock. The table is claimed in the database's
 * [`Compacting`] meanwhile, so one compaction of it runs at a time. It publishes under the
 * table's DML lock, which a mutation holds, and puts each rewritten block in the place of its
 * original only when the table still holds that block with the same removed rows: a block a
 * later mutation changed, or the caps dropped, keeps what that left.
 */

use std::collections::HashSet;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use coordinator_files::FileStore;
use coordinator_storage::{Cancel, MaintenanceBudget, MaintenanceTask, Ran};
use coordinator_types::{Error, Result};

use crate::block::{Block, BlockRef};
use crate::observer::Observer;
use crate::store::{MemTable, Prepared};
use crate::version::VersionChange;

/**
 * The `MemoryStore` tables of a database a compaction has claimed, by id: one set per
 * database in the process (`files.caches().get::<Compacting>()`).
 */
#[derive(Default)]
pub struct Compacting {
    tables: Mutex<HashSet<u128>>,
}

impl Compacting {
    /**
     * The claims, locked. Each change is one step, so a panic elsewhere cannot leave them
     * half-done and a poisoned lock is taken over.
     */
    fn tables(&self) -> MutexGuard<'_, HashSet<u128>> {
        self.tables.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /** Claim table `table_id`, unless a compaction holds it already. */
    pub fn claim(self: &Arc<Self>, table_id: u128) -> Option<CompactClaim> {
        self.tables().insert(table_id).then(|| CompactClaim {
            compacting: Arc::clone(self),
            table_id,
        })
    }
}

/** A compaction's claim on its table; released when dropped. */
pub struct CompactClaim {
    compacting: Arc<Compacting>,
    table_id: u128,
}

impl Drop for CompactClaim {
    fn drop(&mut self) {
        self.compacting.tables().remove(&self.table_id);
    }
}

/**
 * Each of `blocks` without its removed rows, in order; `None` when `cancelled` said to stop
 * between two of them.
 *
 * # Errors
 *
 * Those of [`Block::without`], which a block made by an `INSERT` never meets.
 */
pub fn rewrite(blocks: &[BlockRef], cancelled: impl Fn() -> bool) -> Result<Option<Vec<Block>>> {
    let mut rewritten = Vec::with_capacity(blocks.len());
    for old in blocks {
        if cancelled() {
            return Ok(None);
        }
        let mask = old
            .removed
            .as_deref()
            .ok_or_else(|| Error::internal("a block to rewrite without removed rows"))?;
        rewritten.push(old.block.without(mask)?);
    }
    Ok(Some(rewritten))
}

/**
 * Put each of `rewritten` in the current version of `table` in the place of its original in
 * `blocks`, where the version still holds that with the same removed rows. The caller holds
 * the table's DML lock.
 *
 * # Returns
 *
 * How many blocks were put in place.
 *
 * # Errors
 *
 * `UNKNOWN_TABLE` when the table is gone.
 */
pub fn publish(
    table: &MemTable,
    name: &str,
    blocks: &[BlockRef],
    rewritten: Vec<Block>,
    observer: &Option<Arc<dyn Observer>>,
) -> Result<u64> {
    let (applied, _) = table.commit_physical(name, observer, |base| {
        let mut version = base.clone();
        let mut change = VersionChange::new(base);
        let mut applied = 0;
        for (old, block) in blocks.iter().zip(rewritten) {
            if version.holds(old) {
                version.replace_rewritten(old, block);
                change.replacements.push(
                    version
                        .blocks
                        .get(old.id())
                        .expect("the rewritten block remains present")
                        .clone(),
                );
                applied += 1;
            }
        }
        Ok(Prepared {
            version,
            change,
            value: applied,
        })
    })?;
    Ok(applied)
}

/**
 * One background compaction of a `MemoryStore` table: the sparse blocks of the version it was
 * planned on.
 */
pub struct CompactTask {
    files: Arc<dyn FileStore>,
    table: Arc<MemTable>,
    name: String,
    table_id: u128,
    /** The sparse blocks, as the planned version holds them. */
    blocks: Vec<BlockRef>,
    claim: CompactClaim,
    observer: Option<Arc<dyn Observer>>,
}

impl CompactTask {
    /**
     * The compaction of `table`, named `name`, claimed by `claim`; `None` when its current
     * version has no sparse block.
     */
    pub fn plan(
        files: Arc<dyn FileStore>,
        table: Arc<MemTable>,
        name: String,
        table_id: u128,
        claim: CompactClaim,
        observer: Option<Arc<dyn Observer>>,
    ) -> Option<CompactTask> {
        if table.has_locator_scans() {
            return None;
        }
        let version = table.current();
        if version.sparse == 0 {
            return None;
        }
        let blocks: Vec<BlockRef> = version
            .blocks
            .iter()
            .filter(|b| b.sparse())
            .cloned()
            .collect();
        Some(CompactTask {
            files,
            table,
            name,
            table_id,
            blocks,
            claim,
            observer,
        })
    }
}

impl MaintenanceTask for CompactTask {
    /**
     * Rewrite each sparse block without its removed rows, checking `cancel` between blocks,
     * and publish them. Blocks a statement changed meanwhile stay as it left them.
     *
     * # Errors
     *
     * Those of [`rewrite`] and of [`publish`].
     */
    fn run(&mut self, cancel: &Cancel) -> Result<Ran> {
        let Some(rewritten) = rewrite(&self.blocks, || cancel.is_cancelled())? else {
            return Ok(Ran::Cancelled);
        };
        let Some(_dml) = self.table.lock_dml_unless(|| cancel.is_cancelled()) else {
            return Ok(Ran::Cancelled);
        };
        let _compact_guard = self.table.lock_compact_publish();
        if self.table.has_locator_scans() {
            return Ok(Ran::Done);
        }
        let applied = publish(
            &self.table,
            &self.name,
            &self.blocks,
            rewritten,
            &self.observer,
        )?;
        if applied > 0
            && let Some(observer) = &self.observer
        {
            observer.rewritten(&self.name, applied);
        }
        Ok(Ran::Done)
    }

    /** Nothing to remove: the rewritten blocks are in memory, freed with the task. */
    fn discard(self: Box<Self>) {}

    /** Continue sparse work, then compact an over-threshold journal without another statement. */
    fn next(self: Box<Self>, _budget: MaintenanceBudget) -> Vec<Box<dyn MaintenanceTask>> {
        let CompactTask {
            files,
            table,
            name,
            table_id,
            claim,
            observer,
            ..
        } = *self;
        if let Some(task) = CompactTask::plan(
            Arc::clone(&files),
            Arc::clone(&table),
            name.clone(),
            table_id,
            claim,
            observer.clone(),
        ) {
            return vec![Box::new(task)];
        }
        crate::snapshot::SnapshotTask::plan(files, table, name, table_id, false, observer)
            .into_iter()
            .map(|task| Box::new(task) as Box<dyn MaintenanceTask>)
            .collect()
    }
}
