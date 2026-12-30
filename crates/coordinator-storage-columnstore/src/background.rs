/*!
 * Background work on `ColumnStore` tables (see [`coordinator_storage::maintenance`]): the
 * mutations each part has yet to reach, the merges that combine parts, and the cleanup that
 * removes the parts they replaced.
 *
 * A merge takes the engine's background selection ([`Selector::background`]) over the parts
 * no other merge of the process has taken, bounded by how busy the pool is
 * ([`Settings::max_merge_size`]). The parts it takes are claimed in the database's
 * [`MergesInProgress`] until it ends. It writes the part under `tmp_merge_<name>_<n>` from
 * the immutable files of its inputs, whose entries it holds, so they outlive it however the
 * table changes meanwhile. It then publishes, when every input is still active: a mutation or
 * an `OPTIMIZE TABLE` that replaced an input meanwhile makes it stale, and its part is removed.
 * Each merge plans the table's next step as it ends, so merges chain on without a statement.
 * Only parts at the same mutation merge. A mutation of a part ([`MutateTask`]) is claimed like a
 * merge, comes before any merge, and waits for a merge that has taken its part.
 *
 * A table with parts and no merge to do looks again after a while ([`SelectionTask`]):
 * a part's age lowers the balance a range needs, so
 * parts that no merge could take at first merge on an idle table too.
 *
 * A cleanup is one task per table with outdated parts, delayed until the first of them may be
 * removable, not stopped by `SYSTEM STOP MERGES`, chaining on while parts wait.
 */

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use coordinator_files::FileStore;
use coordinator_storage::{
    Cancel, MaintenanceBudget, MaintenanceTask, MutationBody, Ran, TtlActionProgram,
};
use coordinator_types::{Error, ErrorCode, Result};

use crate::cache::PartSource;
use crate::columns::PendingCommand;
use crate::merge::merge_parts;
use crate::mutate::{mutate_part, remove_tmp};
use crate::observer::{Observer, Point, Work};
use crate::part::{PartName, part_dir};
use crate::parts::{
    MergeOutcome, NewPart, PartEntry, PartSet, PublishTo, TableShape, next_tmp, unix_seconds,
};
use crate::selector::{Candidate, Selector};
use crate::write::{TableWriter, notify};

/**
 * The longest a cleanup sleeps before it looks at the table again, so a change of
 * `old_parts_retention` takes hold soon.
 */
const MERGE_CLEANUP_INTERVAL: Duration = Duration::from_secs(1);

/**
 * How long a table with no eligible merge waits before selection runs again.
 */
const MERGE_CHECK_INTERVAL: Duration = Duration::from_secs(5);

/**
 * The parts of a database's tables that a background merge has taken, by table id: one
 * set per database in the process (`files.caches().get::<MergesInProgress>()`), so the
 * merges planned by every connection take disjoint parts.
 */
#[derive(Default)]
pub struct MergesInProgress {
    tables: Mutex<HashMap<u128, HashSet<PartName>>>,
}

impl MergesInProgress {
    /**
     * The claims, locked. Each change is one step, so a panic elsewhere cannot leave them
     * half-done and a poisoned lock is taken over.
     */
    fn tables(&self) -> MutexGuard<'_, HashMap<u128, HashSet<PartName>>> {
        self.tables.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/**
 * The claim of one merge on its parts (its inputs and the part it makes); released when
 * dropped.
 */
pub struct PartsClaim {
    merges: Arc<MergesInProgress>,
    table_id: u128,
    parts: Vec<PartName>,
}

impl Drop for PartsClaim {
    fn drop(&mut self) {
        let mut tables = self.merges.tables();
        if let Some(claimed) = tables.get_mut(&self.table_id) {
            for part in &self.parts {
                claimed.remove(part);
            }
            if claimed.is_empty() {
                tables.remove(&self.table_id);
            }
        }
    }
}

/**
 * The name of the part a merge of `inputs` makes: their blocks, one level above the deepest,
 * the newest version among them.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` for no input, or for one at the deepest level a name can hold.
 */
pub fn merged_name(table: &str, inputs: &[Arc<PartEntry>]) -> Result<PartName> {
    let (Some(first), Some(last)) = (inputs.first(), inputs.last()) else {
        return Err(Error::internal(format!(
            "a merge of table {table} of no part"
        )));
    };
    let partition = first.name.partition;
    if inputs.iter().any(|p| p.name.partition != partition) {
        return Err(Error::internal(format!(
            "cannot merge parts from different partitions of table {table}"
        )));
    }
    let deepest = inputs.iter().map(|p| p.name.level).max().unwrap_or(0);
    let level = deepest
        .checked_add(1)
        .ok_or_else(|| Error::internal(format!("a merge of table {table} past level {deepest}")))?;
    let mutation = inputs.iter().map(|p| p.name.mutation).max().unwrap_or(0);
    Ok(PartName {
        partition,
        min_block: first.name.min_block,
        max_block: last.name.max_block,
        level,
        mutation,
    })
}

/**
 * The table's next steps: the mutations its parts have yet to reach, a merge when the pool has a
 * free entry and a range of parts is balanced enough, another look at the selection later when
 * not, and its cleanup when outdated parts wait and no cleanup is queued. While a mutation waits
 * for the catalog to record what it goes with, no new work starts: that work could see columns the
 * catalog ends up refusing.
 *
 * # Errors
 *
 * The errors of loading the table's parts; `INTERNAL_ERROR` when the deepest input is at the
 * deepest level a name can hold.
 */
pub fn plan(
    files: &Arc<dyn FileStore>,
    set: &Arc<PartSet>,
    observer: Option<&Arc<dyn Observer>>,
    budget: MaintenanceBudget,
) -> Result<Vec<Box<dyn MaintenanceTask>>> {
    let mut tasks: Vec<Box<dyn MaintenanceTask>> = Vec::new();
    if set.shape().is_none() || set.is_gone() {
        return Ok(tasks);
    }
    let replica_paused =
        coordinator_replication::ReplicationHookSlot::of(&**files).pause_background_maintenance();
    let altering = set.is_altering();
    if !replica_paused && budget.free() > 0 && !altering {
        tasks.extend(
            plan_mutations(files, set, observer, budget.free())?
                .into_iter()
                .map(|task| Box::new(task) as Box<dyn MaintenanceTask>),
        );
    }
    let merge = if !replica_paused && budget.free() > tasks.len() && !altering {
        plan_merge(files, set, observer, budget)?
    } else {
        None
    };
    match merge {
        Some(merge) => tasks.push(Box::new(merge)),
        None if !replica_paused && set.claim_selection() => tasks.push(Box::new(SelectionTask {
            files: Arc::clone(files),
            claim: SelectionClaim(Arc::clone(set)),
            observer: observer.cloned(),
        })),
        None => {}
    }
    if set.claim_cleanup() {
        tasks.push(Box::new(CleanupTask {
            files: Arc::clone(files),
            claim: CleanupClaim(Arc::clone(set)),
            observer: observer.cloned(),
            delay: Duration::ZERO,
            again: None,
        }));
    }
    Ok(tasks)
}

/**
 * Plan the mutations of the parts no merge has taken, at most `limit`, and claim those parts.
 *
 * # Errors
 *
 * The errors of loading the table's parts.
 */
fn plan_mutations(
    files: &Arc<dyn FileStore>,
    set: &Arc<PartSet>,
    observer: Option<&Arc<dyn Observer>>,
    limit: usize,
) -> Result<Vec<MutateTask>> {
    let id = set.table_id();
    let merges = files.caches().get::<MergesInProgress>();
    let mut claims = merges.tables();
    let taken = claims.get(&id).cloned().unwrap_or_default();
    let runnable = set.runnable_mutations(&**files, |part| taken.contains(&part), limit)?;
    let mut tasks = Vec::with_capacity(runnable.len());
    for mutation in runnable {
        let name = PartName {
            mutation: mutation.version,
            ..mutation.part.name
        };
        let parts = vec![mutation.part.name, name];
        claims.entry(id).or_default().extend(parts.iter().copied());
        tasks.push(MutateTask {
            files: Arc::clone(files),
            set: Arc::clone(set),
            shape: mutation.shape,
            pending: mutation.pending,
            observer: observer.cloned(),
            part: mutation.part,
            version: mutation.version,
            body: mutation.body,
            tmp_dir: name.tmp_mutate(),
            claim: Some(PartsClaim {
                merges: Arc::clone(&merges),
                table_id: id,
                parts,
            }),
            notify_settled: false,
        });
    }
    Ok(tasks)
}

/** Whether a single part has row-level lifecycle work due now. */
fn ttl_due(files: &dyn FileStore, shape: &TableShape, part: &PartEntry) -> Result<bool> {
    let has_table_ttl = shape
        .def
        .storage
        .clause
        .as_ref()
        .is_some_and(|clause| !clause.ttl.is_empty());
    let has_column_ttl = shape.def.columns.iter().any(|column| column.ttl.is_some());
    if !has_table_ttl && !has_column_ttl {
        return Ok(false);
    }
    let seconds = unix_seconds();
    let rows_due = seconds.saturating_sub(part.modified) >= shape.settings.merge_ttl_delay;
    let recompress_due =
        seconds.saturating_sub(part.modified) >= shape.settings.merge_recompress_delay;
    let program = shape.ttl.get(files, &shape.def)?;
    let now = crate::ttl::unix_nanos();
    for rule in &program.rules {
        match &rule.action {
            TtlActionProgram::Delete { .. } | TtlActionProgram::Rollup(_) if rows_due => {
                let due = crate::ttl::table_range(&part.ttl, &rule.id)
                    .and_then(|range| range.min)
                    .is_some_and(|expiration| expiration <= now);
                if due {
                    return Ok(true);
                }
            }
            TtlActionProgram::Recompress(spec) if recompress_due => {
                let target = crate::ttl::codec(spec)?.name;
                let due = crate::ttl::table_range(&part.ttl, &rule.id)
                    .and_then(|range| range.max)
                    .is_some_and(|expiration| expiration <= now);
                if due && part.ttl.codec != target {
                    return Ok(true);
                }
            }
            _ => {}
        }
    }
    for rule in &program.columns {
        if !rows_due || crate::ttl::column_expired(&part.ttl, &rule.id) {
            continue;
        }
        let due = crate::ttl::column_range(&part.ttl, &rule.id)
            .and_then(|range| range.min)
            .is_some_and(|expiration| expiration <= now);
        if due {
            return Ok(true);
        }
    }
    Ok(false)
}

/** Select a fully expired move rule whose destination differs from the part's disk. */
fn move_destination(
    files: &dyn FileStore,
    shape: &TableShape,
    part: &PartEntry,
) -> Result<Option<String>> {
    let now = unix_seconds();
    if now.saturating_sub(part.modified) < shape.settings.merge_ttl_delay {
        return Ok(None);
    }
    let program = shape.ttl.get(files, &shape.def)?;
    let now = crate::ttl::unix_nanos();
    for rule in &program.rules {
        if !matches!(
            rule.action,
            TtlActionProgram::MoveDisk(_) | TtlActionProgram::MoveVolume(_)
        ) {
            continue;
        }
        let fully_due = crate::ttl::table_range(&part.ttl, &rule.id)
            .and_then(|range| range.max)
            .is_some_and(|expiration| expiration <= now);
        if !fully_due {
            continue;
        }
        let destination = match &rule.action {
            TtlActionProgram::MoveDisk(disk) => disk.clone(),
            TtlActionProgram::MoveVolume(volume) => files.disk_for_volume(volume)?,
            _ => unreachable!(),
        };
        if part.ttl.disk != destination {
            return Ok(Some(destination));
        }
    }
    Ok(None)
}

/**
 * Plan the next merge of the table: the engine's background selection over the runs of parts
 * no other merge has taken, of at most [`Settings::max_merge_size`](crate::Settings::max_merge_size)
 * for `budget`. The parts chosen are claimed before the claims' lock is let go, so two
 * connections planning at once take disjoint parts.
 *
 * # Returns
 *
 * The task, or `None` when no range is balanced enough.
 *
 * # Errors
 *
 * As [`plan`].
 */
fn plan_merge(
    files: &Arc<dyn FileStore>,
    set: &Arc<PartSet>,
    observer: Option<&Arc<dyn Observer>>,
    budget: MaintenanceBudget,
) -> Result<Option<MergeTask>> {
    let view = set.view(&**files)?;
    let Some(shape) = view.shape else {
        return Ok(None);
    };
    let parts = view.parts;
    if parts.is_empty() {
        return Ok(None);
    }
    let id = set.table_id();
    let settings = shape.settings.clone();
    let selector = Selector::background(
        settings.max_merge_parts,
        settings.part_limit,
        settings.max_merge_size(budget),
    );
    let now = unix_seconds();
    let candidates: Vec<Candidate> = parts
        .iter()
        .map(|p| Candidate {
            size: p.bytes,
            age: now.saturating_sub(p.modified),
        })
        .collect();
    let merges = files.caches().get::<MergesInProgress>();
    let mut claims = merges.tables();
    let taken = claims.get(&id);
    // Only parts in the same partition and at the same mutation merge: a run ends where a part
    // is taken, pinned, changes partition, or changes mutation version.
    let versions = set.current_mutations(&parts);
    let mut runs = Vec::new();
    let mut start = 0;
    for (i, part) in parts.iter().enumerate() {
        if taken.is_some_and(|taken| taken.contains(&part.name)) || set.is_merge_pinned(&part.name)
        {
            runs.push(start..i);
            start = i + 1;
        } else if i > start
            && (versions[i] != versions[i - 1]
                || part.name.partition != parts[i - 1].name.partition)
        {
            runs.push(start..i);
            start = i;
        }
    }
    runs.push(start..parts.len());
    let mut lifecycle = None;
    for (index, part) in parts.iter().enumerate() {
        if taken.is_some_and(|taken| taken.contains(&part.name)) || set.is_merge_pinned(&part.name)
        {
            continue;
        }
        let rewrite = ttl_due(&**files, &shape, part)?;
        let move_to = move_destination(&**files, &shape, part)?;
        if rewrite || move_to.is_some() {
            lifecycle = Some((index, rewrite, move_to));
            break;
        }
    }
    // Hot-to-cold automatic spillover: if no TTL lifecycle action matched, check whether any
    // unclaimed part resides on a local volume that exceeded its `max_disk_usage_percent` and
    // move the oldest eligible part to the next (colder) volume in the table's storage policy.
    if lifecycle.is_none() {
        let mut oldest_spillover: Option<(usize, u64, String)> = None;
        for (index, part) in parts.iter().enumerate() {
            if taken.is_some_and(|taken| taken.contains(&part.name))
                || set.is_merge_pinned(&part.name)
            {
                continue;
            }
            if let Some(target_disk) =
                files.spillover_disk_for(&shape.settings.storage_policy, &part.ttl.disk)?
                && oldest_spillover
                    .as_ref()
                    .is_none_or(|(_, best_mod, _)| part.modified < *best_mod)
            {
                oldest_spillover = Some((index, part.modified, target_disk));
            }
        }
        if let Some((index, _, target_disk)) = oldest_spillover {
            lifecycle = Some((index, false, Some(target_disk)));
        }
    }
    let (range, rewrite, move_to) = match lifecycle {
        Some((index, rewrite, move_to)) => (index..index + 1, rewrite, move_to),
        None => {
            let Some(range) = selector.select_runs(&candidates, &runs) else {
                return Ok(None);
            };
            (range, false, None)
        }
    };
    let inputs = parts[range].to_vec();
    let pid = inputs[0].name.partition;
    let total_in_partition = parts.iter().filter(|p| p.name.partition == pid).count();
    let drop_tombstones = inputs.len() == total_in_partition;
    let name = merged_name(&shape.def.name, &inputs)?;
    let claimed: Vec<PartName> = inputs.iter().map(|p| p.name).chain([name]).collect();
    claims
        .entry(id)
        .or_default()
        .extend(claimed.iter().copied());
    drop(claims);
    let claim = PartsClaim {
        merges: Arc::clone(&merges),
        table_id: id,
        parts: claimed,
    };
    Ok(Some(MergeTask {
        files: Arc::clone(files),
        set: Arc::clone(set),
        shape,
        pending: view.pending,
        observer: observer.cloned(),
        inputs,
        name,
        tmp_dir: name.tmp_merge(next_tmp()),
        rewrite,
        move_to,
        drop_tombstones,
        claim,
    }))
}

/** One background merge of a `ColumnStore` table: its inputs and the part it writes. */
pub struct MergeTask {
    files: Arc<dyn FileStore>,
    set: Arc<PartSet>,
    shape: Arc<TableShape>,
    /** The changes of columns the inputs are read through, taken with `shape`. */
    pending: Arc<Vec<PendingCommand>>,
    observer: Option<Arc<dyn Observer>>,
    /** The parts merged, adjacent, oldest first. */
    inputs: Vec<Arc<PartEntry>>,
    /** The name the merged part takes. */
    name: PartName,
    /** The temporary directory the part is written in, until it is published or removed. */
    tmp_dir: String,
    /** Whether row data must be rewritten before any move. */
    rewrite: bool,
    /** The destination of a fully expired move rule. */
    move_to: Option<String>,
    /** Whether this merge covers every active part in the partition and may purge tombstones. */
    drop_tombstones: bool,
    /** The claim on the inputs and the merged part. */
    #[allow(dead_code, reason = "released when the task is dropped")]
    claim: PartsClaim,
}

impl MergeTask {
    /** Remove the part's temporary directory, once. */
    fn remove_tmp(&mut self) {
        let tmp_dir = std::mem::take(&mut self.tmp_dir);
        if !tmp_dir.is_empty() {
            let _ = self
                .files
                .remove_dir(&part_dir(self.set.table_id(), &tmp_dir));
        }
    }
}

impl MaintenanceTask for MergeTask {
    /**
     * Merge the inputs into the part under `tmp_dir` ([`merge_parts`]), then publish it. A stale
     * merge removes its part and is done all the same: the table's next step is planned from what
     * the table is now.
     *
     * # Errors
     *
     * Those of [`merge_parts`] and of the publication.
     */
    fn run(&mut self, cancel: &Cancel) -> Result<Ran> {
        let id = self.set.table_id();
        let files = Arc::clone(&self.files);
        let set = Arc::clone(&self.set);
        if set.shape().is_some_and(|current| {
            current.def.storage.metadata_revision != self.shape.def.storage.metadata_revision
        }) {
            return Ok(Ran::Done);
        }
        if !self.rewrite
            && let Some(disk) = &self.move_to
        {
            set.move_to_disk(&*files, self.inputs[0].name, disk)?;
            return Ok(Ran::Done);
        }
        let shape = Arc::clone(&self.shape);
        let observer = self.observer.clone();
        let writer = TableWriter::of(&shape, observer.as_deref());
        let source = PartSource::new(&*files, id);
        let finished = match merge_parts(
            &writer,
            &source,
            &self.pending,
            &self.inputs,
            &self.tmp_dir,
            Some(cancel),
            self.drop_tombstones,
        ) {
            Ok(Some(finished)) => finished,
            Ok(None) => return Ok(Ran::Cancelled),
            Err(error) if error.error_code() == ErrorCode::ServerMemoryLimitExceeded => {
                // Remove partial output so the rescheduled retry can recreate `tmp_dir` cleanly.
                if !self.tmp_dir.is_empty() {
                    let _ = self.files.remove_dir(&part_dir(id, &self.tmp_dir));
                }
                return Ok(Ran::Retry);
            }
            Err(error) => return Err(error),
        };
        notify(&writer, Point::PartWritten(Work::Merge));
        if cancel.is_cancelled() {
            return Ok(Ran::Cancelled);
        }
        if set.shape().is_some_and(|current| {
            current.def.storage.metadata_revision != shape.def.storage.metadata_revision
        }) {
            self.remove_tmp();
            return Ok(Ran::Done);
        }
        let merged = NewPart {
            tmp_dir: self.tmp_dir.clone(),
            entry: finished.part.entry(self.name),
        };
        match set.publish_merge(&*files, writer.publish_to(), merged, &self.inputs)? {
            MergeOutcome::Published => {
                self.tmp_dir.clear();
                if let Some(disk) = &self.move_to {
                    set.move_to_disk(&*files, self.name, disk)?;
                }
            }
            MergeOutcome::Stale => self.remove_tmp(),
        }
        Ok(Ran::Done)
    }

    /** Remove the part's temporary directory; the claim goes with the task. */
    fn discard(mut self: Box<Self>) {
        self.remove_tmp();
    }

    /** The table's next steps, with this merge's claim let go. */
    fn next(self: Box<Self>, budget: MaintenanceBudget) -> Vec<Box<dyn MaintenanceTask>> {
        let MergeTask {
            files,
            set,
            observer,
            claim,
            ..
        } = *self;
        // The claim names the part it made, which the next merge may take.
        drop(claim);
        plan(&files, &set, observer.as_ref(), budget).unwrap_or_default()
    }
}

/**
 * One part's way to one mutation: it writes the new version under `tmp_mutate_<name>` from the
 * part's immutable files, and publishes it when the part is still active and the mutation is still
 * there. A failure stays with the mutation (`system.table_changes`, and whoever waits), and the part
 * tries again later; the task itself ends well, so the table's other work goes on.
 */
pub struct MutateTask {
    files: Arc<dyn FileStore>,
    set: Arc<PartSet>,
    shape: Arc<TableShape>,
    /** The changes of columns not yet applied to every part, taken with `shape`. */
    pending: Arc<Vec<PendingCommand>>,
    observer: Option<Arc<dyn Observer>>,
    part: Arc<PartEntry>,
    version: u64,
    body: MutationBody,
    /** The temporary directory the version is written in. */
    tmp_dir: String,
    /** The claim on the part and its new version. */
    claim: Option<PartsClaim>,
    /** Whether `publish_mutated_deferred` settled a mutation whose waiters must be notified. */
    notify_settled: bool,
}

impl Drop for MutateTask {
    fn drop(&mut self) {
        self.claim.take();
        if self.notify_settled {
            self.notify_settled = false;
            self.set.notify_mutations_changed();
        }
    }
}

impl MutateTask {
    /** Remove what the task wrote, once. */
    fn remove_tmp(&mut self) {
        let tmp_dir = std::mem::take(&mut self.tmp_dir);
        if !tmp_dir.is_empty() {
            remove_tmp(&*self.files, self.set.table_id(), &tmp_dir);
        }
    }
}

impl MaintenanceTask for MutateTask {
    /**
     * Mutate the part and publish the new version. An error of the mutation is not one of the
     * task: see [`MutateTask`].
     *
     * # Errors
     *
     * None: the outcome stays with the mutation.
     */
    fn run(&mut self, cancel: &Cancel) -> Result<Ran> {
        let name = self.part.name;
        self.set.mutation_started(name, self.version);
        let outcome = run_mutation_inner(
            &self.files,
            &self.set,
            &self.shape,
            &self.pending,
            self.observer.as_deref(),
            &self.part,
            self.version,
            &self.body,
            &self.tmp_dir,
            Some(cancel),
            false,
        );
        self.set.mutation_ended(name);
        match outcome {
            Ok((MutationRun::Published, settled)) => {
                self.tmp_dir.clear();
                self.notify_settled = settled;
            }
            Ok((MutationRun::Stale, _)) => self.remove_tmp(),
            Ok((MutationRun::Cancelled, _)) => return Ok(Ran::Cancelled),
            Err(e) if e.error_code() == ErrorCode::ServerMemoryLimitExceeded => {
                // Remove partial temp/stage directories while keeping `self.tmp_dir` for the retry.
                if !self.tmp_dir.is_empty() {
                    remove_tmp(&*self.files, self.set.table_id(), &self.tmp_dir);
                }
                return Ok(Ran::Retry);
            }
            Err(e) => {
                self.remove_tmp();
                self.set.mutation_failed(name, self.version, &e);
            }
        }
        Ok(Ran::Done)
    }

    /** Remove what it wrote; the claim goes with the task. */
    fn discard(mut self: Box<Self>) {
        self.remove_tmp();
    }

    /** The table's next steps, with this task's claim let go before waking mutation waiters. */
    fn next(mut self: Box<Self>, budget: MaintenanceBudget) -> Vec<Box<dyn MaintenanceTask>> {
        self.claim.take();
        let next = plan(&self.files, &self.set, self.observer.as_ref(), budget).unwrap_or_default();
        if self.notify_settled {
            self.notify_settled = false;
            self.set.notify_mutations_changed();
        }
        next
    }
}

/** How [`run_mutation`] ended. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MutationRun {
    /** The new version took its place. */
    Published,
    /** The part is gone, or the mutation was killed: what was written goes. */
    Stale,
    /** The cancel stopped it. */
    Cancelled,
}

/**
 * Write the new version of `part` for mutation `version` under `tmp_dir`, and publish it.
 *
 * # Errors
 *
 * The errors of [`mutate_part`] and of publishing; what was written stays for the caller to remove.
 */
#[allow(clippy::too_many_arguments)]
pub fn run_mutation(
    files: &Arc<dyn FileStore>,
    set: &Arc<PartSet>,
    shape: &TableShape,
    pending: &[PendingCommand],
    observer: Option<&dyn Observer>,
    part: &Arc<PartEntry>,
    version: u64,
    body: &MutationBody,
    tmp_dir: &str,
    cancel: Option<&Cancel>,
) -> Result<MutationRun> {
    run_mutation_inner(
        files, set, shape, pending, observer, part, version, body, tmp_dir, cancel, true,
    )
    .map(|(outcome, _)| outcome)
}

#[allow(clippy::too_many_arguments)]
fn run_mutation_inner(
    files: &Arc<dyn FileStore>,
    set: &Arc<PartSet>,
    shape: &TableShape,
    pending: &[PendingCommand],
    observer: Option<&dyn Observer>,
    part: &Arc<PartEntry>,
    version: u64,
    body: &MutationBody,
    tmp_dir: &str,
    cancel: Option<&Cancel>,
    notify: bool,
) -> Result<(MutationRun, bool)> {
    let writer = TableWriter::of(shape, observer);
    let source = PartSource::new(&**files, set.table_id());
    let Some(new) = mutate_part(
        &writer, &source, part, version, body, pending, tmp_dir, cancel,
    )?
    else {
        return Ok((MutationRun::Cancelled, false));
    };
    let (outcome, settled) = if notify {
        (
            set.publish_mutated(&**files, writer.publish_to(), new, part, version)?,
            false,
        )
    } else {
        set.publish_mutated_deferred(&**files, writer.publish_to(), new, part, version)?
    };
    Ok((
        match outcome {
            MergeOutcome::Published => MutationRun::Published,
            MergeOutcome::Stale => MutationRun::Stale,
        },
        settled,
    ))
}

/** A table's claim on one [`SelectionTask`], let go when dropped. */
struct SelectionClaim(Arc<PartSet>);

impl Drop for SelectionClaim {
    fn drop(&mut self) {
        self.0.release_selection();
    }
}

/**
 * Another look at a table's merge selection, once [`MERGE_CHECK_INTERVAL`] has passed. It does
 * nothing itself: what it plans follows it ([`MaintenanceTask::next`]), so it is one job of the
 * pool every few seconds per table with parts to look at, and `SYSTEM STOP MERGES` stops it as
 * it stops a merge.
 */
struct SelectionTask {
    files: Arc<dyn FileStore>,
    claim: SelectionClaim,
    observer: Option<Arc<dyn Observer>>,
}

impl MaintenanceTask for SelectionTask {
    /** Nothing to do but wait: the look at the table is [`next`](SelectionTask::next). */
    fn run(&mut self, _cancel: &Cancel) -> Result<Ran> {
        Ok(Ran::Done)
    }

    /** Nothing to undo. */
    fn discard(self: Box<Self>) {}

    /** The table's next steps, this task's claim let go, so another may follow it. */
    fn next(self: Box<Self>, budget: MaintenanceBudget) -> Vec<Box<dyn MaintenanceTask>> {
        let SelectionTask {
            files,
            claim,
            observer,
        } = *self;
        let set = Arc::clone(&claim.0);
        drop(claim);
        plan(&files, &set, observer.as_ref(), budget).unwrap_or_default()
    }

    fn delay(&self) -> Duration {
        MERGE_CHECK_INTERVAL
    }
}

/** A table's claim on being cleaned up by one task, let go when dropped. */
struct CleanupClaim(Arc<PartSet>);

impl Drop for CleanupClaim {
    fn drop(&mut self) {
        self.0.release_cleanup();
    }
}

/** The cleanup of one table's outdated parts ([`PartSet::cleanup`]). */
pub struct CleanupTask {
    files: Arc<dyn FileStore>,
    claim: CleanupClaim,
    observer: Option<Arc<dyn Observer>>,
    /** How long the task waits before it runs. */
    delay: Duration,
    /** How long the next one waits, when parts are still waiting. */
    again: Option<Duration>,
}

impl MaintenanceTask for CleanupTask {
    /**
     * Remove what can be removed now.
     *
     * # Errors
     *
     * `IO_ERROR` when a directory cannot be removed; the table's next statement plans another
     * cleanup.
     */
    fn run(&mut self, _cancel: &Cancel) -> Result<Ran> {
        let set = &self.claim.0;
        let shape = set.shape();
        // The lifetime guards against a crash that loses a part not yet on the disk; a store in
        // memory loses everything then, and a replaced part only takes memory until then.
        let lifetime = match &shape {
            _ if !self.files.durable() => 0,
            Some(shape) => shape.settings.old_parts_retention,
            None => crate::Settings::default().old_parts_retention,
        };
        let table = shape.as_ref().map_or("", |shape| shape.def.name.as_str());
        let to = PublishTo {
            table,
            observer: self.observer.as_deref(),
            sync_dir: false,
            sync_file: false,
            metadata_revision: shape
                .as_ref()
                .map_or(0, |shape| shape.def.storage.metadata_revision),
        };
        self.again = set.cleanup(&*self.files, lifetime, to)?;
        Ok(Ran::Done)
    }

    /** Nothing to undo. */
    fn discard(self: Box<Self>) {}

    /** The same task again while parts wait; its claim goes on with it. */
    fn next(self: Box<Self>, _budget: MaintenanceBudget) -> Vec<Box<dyn MaintenanceTask>> {
        let CleanupTask {
            files,
            claim,
            observer,
            again,
            ..
        } = *self;
        match again {
            Some(wait) => vec![Box::new(CleanupTask {
                files,
                claim,
                observer,
                delay: wait.min(MERGE_CLEANUP_INTERVAL),
                again: None,
            })],
            None => Vec::new(),
        }
    }

    fn delay(&self) -> Duration {
        self.delay
    }

    /** `SYSTEM STOP MERGES` stops merges; replaced parts still go. */
    fn stoppable(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use coordinator_catalog::SortingKey;
    use coordinator_files::MemFiles;
    use coordinator_sql::{Statement, parse};
    use coordinator_types::Value;

    use super::*;
    use crate::parts::PartSets;
    use crate::write::{TableWrite, TableWriter};

    /** `t(k Int64)` sorted by `k`, table id 7. */
    fn table() -> coordinator_catalog::TableDef {
        let sql = "CREATE TABLE t(k Int64)";
        let Statement::CreateTable(stmt) = &parse(sql).unwrap().statements[0] else {
            unreachable!()
        };
        let mut def = coordinator_catalog::table_def_from_ast(stmt, None).unwrap();
        def.storage.table_id = 7;
        def.storage.sorting_key = Some(SortingKey {
            columns: vec![0],
            primary_len: 1,
        });
        def
    }

    /**
     * A merge lets go of the part it made before it plans the next step, so the next merge may
     * take that part at once: the merge of the first two parts is followed by one of the part it
     * made and the five parts of the same size after it, with no look at the selection in
     * between.
     */
    #[test]
    fn a_merge_chains_on_to_the_part_it_made() {
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        files
            .create_dir("store/000/00000000-0000-0000-0000-000000000007")
            .unwrap();
        let def = table();
        let set = files.caches().get::<PartSets>().get(7);
        let shape = Arc::new(TableShape::of(&def).unwrap());
        set.set_shape(Arc::clone(&shape));
        let writer = TableWriter::of(&shape, None);
        for rows in [
            &[0][..],
            &[1],
            &[2, 3],
            &[4, 5],
            &[6, 7],
            &[8, 9],
            &[10, 11],
        ] {
            let mut write = TableWrite::new(&writer);
            for &k in rows {
                write
                    .push(&writer, &*files, &set, vec![Value::Int64(k)])
                    .unwrap();
            }
            write.finish(&writer, &*files, &set).unwrap();
        }
        let inputs = set.active(&*files).unwrap()[..2].to_vec();
        let name = merged_name("t", &inputs).unwrap();
        let merges = files.caches().get::<MergesInProgress>();
        let claimed = vec![inputs[0].name, inputs[1].name, name];
        merges
            .tables()
            .entry(7)
            .or_default()
            .extend(claimed.iter().copied());
        let claim = PartsClaim {
            merges: Arc::clone(&merges),
            table_id: 7,
            parts: claimed,
        };
        let tmp_dir = name.tmp_merge(next_tmp());
        let pending = Arc::new(Vec::new());
        let first = MergeTask {
            files: Arc::clone(&files),
            set: Arc::clone(&set),
            shape,
            pending,
            observer: None,
            inputs,
            name,
            tmp_dir,
            rewrite: true,
            move_to: None,
            drop_tombstones: false,
            claim,
        };
        let mut queue: Vec<Box<dyn MaintenanceTask>> = vec![Box::new(first)];
        // Only what runs at once: a look at the selection comes seconds later.
        while let Some(position) = queue.iter().position(|task| task.delay().is_zero()) {
            let mut task = queue.remove(position);
            assert_eq!(task.run(&Cancel::default()).unwrap(), Ran::Done);
            queue.extend(task.next(MaintenanceBudget::idle()));
        }
        let active = set.active(&*files).unwrap();
        assert_eq!(
            active
                .iter()
                .map(|p| p.name.to_string())
                .collect::<Vec<_>>(),
            ["all_1_7_2"]
        );
    }

    #[test]
    fn column_only_ttl_without_storage_clause_is_detected_as_due() {
        struct DummyExpr;
        impl coordinator_storage::RowExpr for DummyExpr {
            fn reads(&self) -> &[usize] {
                &[0]
            }
            fn eval(&self, row: &[Value]) -> Result<Value> {
                Ok(row[0].clone())
            }
            fn holds(&self, _row: &[Value]) -> Result<bool> {
                Ok(true)
            }
        }
        struct DummyCompiler;
        impl coordinator_storage::TtlCompiler for DummyCompiler {
            fn compile_ttl(
                &self,
                _def: &coordinator_catalog::TableDef,
                _database: &str,
            ) -> Result<Arc<coordinator_storage::TtlProgram>> {
                Ok(Arc::new(coordinator_storage::TtlProgram {
                    current_database: Arc::from("default"),
                    rules: Vec::new(),
                    columns: vec![coordinator_storage::TtlColumnProgram {
                        id: Arc::from("col_ttl_1"),
                        position: 1,
                        expr: Arc::new(DummyExpr),
                        ty: coordinator_types::DataType::DateTime(None),
                    }],
                }))
            }
        }

        let sql = "CREATE TABLE t(ts DateTime, secret String TTL ts + INTERVAL 1 SECOND)";
        let Statement::CreateTable(stmt) = &parse(sql).unwrap().statements[0] else {
            unreachable!()
        };
        let mut def = coordinator_catalog::table_def_from_ast(stmt, None).unwrap();
        assert!(
            def.storage.clause.is_none(),
            "default engine table without ENGINE/ORDER BY/SETTINGS has storage.clause == None"
        );
        def.storage.table_id = 9;
        def.storage.sorting_key = Some(coordinator_catalog::SortingKey {
            columns: vec![0],
            primary_len: 1,
        });
        let shape = TableShape::of(&def).unwrap();
        let files = MemFiles::new();
        files
            .caches()
            .get::<coordinator_storage::TtlCompilerSlot>()
            .set(Arc::new(DummyCompiler));

        let part = PartEntry {
            name: PartName::new_block(1),
            rows: 1,
            key_stats: Default::default(),
            deleted: 0,
            bytes: 100,
            marks: 1,
            granularity: 8192,
            granule_ends: None,
            modified: 0,
            ttl: crate::part::meta::PartTtl {
                rules: Vec::new(),
                columns: vec![crate::part::meta::TtlColumnRange {
                    range: crate::part::meta::TtlRange {
                        id: "col_ttl_1".to_string(),
                        min: Some(1),
                        max: Some(1),
                    },
                    column: "secret".to_string(),
                    expired: false,
                }],
                ..crate::part::meta::PartTtl::default()
            },
            partition: crate::partition::PartPartitionMeta::default(),
            min_key: Vec::new(),
            max_key: Vec::new(),
            references: Default::default(),
        };
        assert!(ttl_due(&files, &shape, &part).unwrap());
    }
}
