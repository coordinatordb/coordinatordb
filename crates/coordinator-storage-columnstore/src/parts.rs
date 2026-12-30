/*!
 * [`PartSet`]: what a table is, which is what its part directories say. A table's state is
 * nothing but those directories, as for `ColumnStore`: each process loads them
 * once, keeps the parts in memory, and from then on every change of a table is a directory
 * renamed into place and an atomic swap of the list a reader takes.
 *
 * # The parts
 *
 * Active parts are those no other part covers ([`PartName::contains`]); a covered part is
 * outdated: it stays on disk, for the readers that hold it and for
 * `old_parts_retention` seconds (none in a store in memory, which no crash would leave a part
 * in), and then [cleanup](PartSet::cleanup) removes it. A reader
 * takes the active list once per statement ([`PartSet::view`]), an `Arc` of `Arc`s, so an
 * outdated part is still being read exactly while something other than the outdated list
 * holds its entry, as the engine's `use_count` says.
 *
 * # The locks
 *
 * Two, always in this order, both short:
 *
 * * **Commit** (`commit`): held from taking a block number to publishing the part, across
 *   the rename and the directory's fsync, so a published part is never numbered above a part
 *   not yet published: a merge would cover the missing number, and a mutation that took a
 *   greater number would count as done without it.
 * * **Inner** (`inner`): held for the swap and for reading the list. Nothing waits for a
 *   file under it, except the one load of the table.
 *
 * # Mutations
 *
 * The set also holds the table's queue of mutations ([`crate::mutation`]). A part reaches the
 * mutations above its data version one at a time; a mutation is done when no active part is below
 * it, and whoever waits for it hears so here. The changes of columns not done yet are what a
 * reader sees a part through ([`crate::columns`]), so a reader takes them with its parts, under
 * one lock. A change of columns is taken up before the catalog records it and runs only after
 * ([`PartSet::commit_mutation`]): until then nothing plans around it, so a catalog that refuses
 * the change leaves every part as it was.
 *
 * # Loading
 *
 * The first [`active`](PartSet::active) of a table in a process (the engine's `recover`
 * does it for every table when the database opens) lists the table's directory:
 * `tmp_*` directories are what a crash left and are removed, `detached` and unknown entries
 * are left alone, and a part whose `meta` cannot be read or whose files are not as long as
 * it says goes to `detached/broken-on-start_<name>`, which brings back whatever it alone
 * covered. That is the price of `sync_on_insert = 0`.
 *
 * Only damage makes a part broken: a file that is missing or does not decode. Any other error
 * of the file store (too many open files, a failed read) says nothing of the part, so it fails
 * the load, and the next statement tries again. More broken parts than
 * `max_broken_parts`, or more of their bytes than
 * `max_broken_parts_bytes`, are no crash's doing either: the load moves nothing and
 * fails with `TOO_MANY_UNEXPECTED_DATA_PARTS`, until a change of the
 * settings lets it through.
 */

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::time::Duration;

use coordinator_catalog::TableDef;
use coordinator_files::{FileStore, TxCommitLog};
#[cfg(test)]
use coordinator_storage::DataProgram;
use coordinator_storage::{
    ColumnCommand, MutationBody, MutationInfo, NewMutation, OwnedLock, OwnedLockGuard,
    PendingMutation,
};
use coordinator_types::{DataType, Error, ErrorCode, Result, Value};
use roaring::RoaringTreemap;

use crate::cache::PartCache;
use crate::columns::{Fills, PendingCommand, data_version};
use crate::key::{Key, compare_keys};
use crate::mutation::{self, Body, MutationEntry, MutationFail};
use crate::observer::{Observer, Point, Work};
use crate::part::meta::PartMeta;
use crate::part::{
    MASK_FILE, META_FILE, PATCH_FILE, PRIMARY_FILE, PartName, dict_file, marks_file, part_dir,
    stream_file, table_dir,
};
use crate::scan::OwnedRange;
use crate::settings::Settings;

/** The first block number of a table. */
const FIRST_BLOCK: u64 = 1;

/** The directory of a table that holds parts it no longer uses. */
const DETACHED: &str = "detached";

/** Prefix of crash-safe drop tombstones (`drop_<part_name>`) for dropped/detached parts. */
const DROP_MARKER_PREFIX: &str = ".drop_part_";

fn drop_marker_path(table_id: u128, name: &PartName) -> String {
    part_dir(table_id, &format!("{DROP_MARKER_PREFIX}{name}"))
}

/**
 * How long a cleanup waits before it looks again at an outdated part whose time has come
 * and that a reader still holds.
 */
const HELD_RETRY: Duration = Duration::from_millis(100);

/**
 * The `at` of an outdated part that goes without waiting for `old_parts_retention`: an empty
 * part, whose removal loses nothing. the engine's `remove_time` of 0 for such a part.
 */
const NO_LIFETIME: u64 = 0;

/** How long a part waits before it tries a mutation that failed on it the first time. */
const MUTATION_RETRY_DELAY: u64 = 1;

/** The longest a part waits before it tries a failed mutation again, as the engine's backoff. */
const MAX_MUTATION_RETRY_DELAY: u64 = 300;

/** The seconds since the Unix epoch, 0 before it. */
pub fn unix_seconds() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/** The number the next temporary directory takes, unique in the process. */
static NEXT_TMP: AtomicU64 = AtomicU64::new(1);

/** A number for a temporary directory's name, unique in the process. */
pub fn next_tmp() -> u64 {
    NEXT_TMP.fetch_add(1, Ordering::Relaxed)
}

/** The atomic lease count of one physical part. */
#[derive(Debug, Default)]
pub struct PartReferences(AtomicU32);

impl PartialEq for PartReferences {
    fn eq(&self, other: &Self) -> bool {
        self.0.load(Ordering::Acquire) == other.0.load(Ordering::Acquire)
    }
}

/** One part, as a table keeps it in memory: what its `meta` file says of it. */
#[derive(Debug, Clone, PartialEq)]
pub struct PartEntry {
    /** Its name, and so its directory's. */
    pub name: PartName,
    /** Its rows, those its mask removes included. */
    pub rows: u64,
    pub(crate) key_stats: Arc<[crate::part::meta::PrefixStats]>,

    /** The total length of its files. */
    pub bytes: u64,
    /** Its granules. */
    pub marks: u64,
    /** Physical rows per full granule in this part. */
    pub granularity: u64,
    pub granule_ends: Option<Arc<[u64]>>,
    /** When it was written, in seconds since the Unix epoch. */
    pub modified: u64,
    /** The rows its mask removes. */
    pub deleted: u64,
    /** The primary key of its first row; empty for a part of no rows. */
    pub min_key: Vec<Value>,
    /** The primary key of its last row; empty for a part of no rows. */
    pub max_key: Vec<Value>,
    /** Lifecycle ranges and physical storage state from its metadata. */
    pub ttl: crate::part::meta::PartTtl,
    /** Partition identity, display value, key tuple, and observed column bounds. */
    pub partition: crate::partition::PartPartitionMeta,
    /** Long-lived read and background-operation leases, excluding the part list itself. */
    pub references: Arc<PartReferences>,
}

impl PartEntry {
    #[inline]
    pub(crate) fn layout(&self) -> crate::part::meta::GranuleMap<'_> {
        crate::part::meta::GranuleMap {
            rows: self.rows,
            step: self.granularity,
            ends: self.granule_ends.as_deref().unwrap_or_default(),
        }
    }

    /** The entry of the part `name` whose `meta` file, `meta_len` long, says `meta`. */
    pub fn of_meta(name: PartName, meta: PartMeta, meta_len: u64) -> PartEntry {
        PartEntry {
            name,
            rows: meta.rows,
            key_stats: meta.key_stats,
            bytes: meta.bytes + meta_len,
            marks: meta.granules,
            granularity: meta.granularity,
            granule_ends: meta.granule_ends,
            modified: meta.modified,
            deleted: meta.deleted,
            min_key: meta.min_key,
            max_key: meta.max_key,
            ttl: meta.ttl,
            partition: meta.partition,
            references: Arc::new(PartReferences::default()),
        }
    }

    /** The list reference plus every live read or background lease. */
    pub fn reference_count(&self) -> u32 {
        1 + self.references.0.load(Ordering::Acquire)
    }

    /** Whether a scan finds no row in the part. */
    pub fn is_empty(&self) -> bool {
        self.rows == self.deleted
    }
}

/** One counted long-lived reference to a part. */
#[derive(Debug)]
pub struct PartLease(Arc<PartEntry>);

impl PartLease {
    fn new(part: &Arc<PartEntry>) -> Self {
        part.references.0.fetch_add(1, Ordering::AcqRel);
        Self(Arc::clone(part))
    }
}

impl Clone for PartLease {
    fn clone(&self) -> Self {
        Self::new(&self.0)
    }
}

impl Drop for PartLease {
    fn drop(&mut self) {
        self.0.references.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/** Immutable part directory shared by all queries reading one publication. */
#[derive(Debug)]
pub struct PartVersion {
    entries: PartList,
    pub rows: u64,
    bounds: OnceLock<Option<PartBounds>>,
}

#[derive(Debug)]
struct PartBounds {
    types: Vec<DataType>,
    by_min: Vec<usize>,
    prefix_max: Vec<usize>,
}

impl std::ops::Deref for PartVersion {
    type Target = [Arc<PartEntry>];
    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}

impl PartVersion {
    pub(crate) fn new(entries: Vec<Arc<PartEntry>>) -> Self {
        Self {
            rows: entries.iter().map(|part| part.rows).sum(),
            entries: Arc::new(entries),
            bounds: OnceLock::new(),
        }
    }

    /** Clone the underlying shared [`PartList`] without copying the entry vector. */
    pub(crate) fn part_list(&self) -> PartList {
        Arc::clone(&self.entries)
    }

    /** Locate overlapping ranges without changing scan order. Prefix maxima make
     * the lower-bound search valid even when an earlier part covers many later parts. */
    #[cfg(test)]
    pub(crate) fn candidates(
        &self,
        types: &[DataType],
        ranges: &[OwnedRange],
    ) -> Cow<'_, [Arc<PartEntry>]> {
        self.candidates_with_partitions(types, ranges, &[])
    }

    /**
     * Filter active parts by both conservative `partition_filter` predicates (evaluated before
     * opening any files) and primary-key bounds `ranges`.
     */
    pub(crate) fn candidates_with_partitions(
        &self,
        types: &[DataType],
        ranges: &[OwnedRange],
        partition_filter: &[coordinator_storage::PartitionPredicate],
    ) -> Cow<'_, [Arc<PartEntry>]> {
        let base = self.candidates_by_key(types, ranges);
        if partition_filter.is_empty() {
            return base;
        }
        let filtered: Vec<Arc<PartEntry>> = base
            .iter()
            .filter(|part| crate::partition::part_matches_partition_filter(part, partition_filter))
            .cloned()
            .collect();
        Cow::Owned(filtered)
    }

    fn candidates_by_key(
        &self,
        types: &[DataType],
        ranges: &[OwnedRange],
    ) -> Cow<'_, [Arc<PartEntry>]> {
        if ranges.is_empty() || types.is_empty() || self.len() < 16 {
            return Cow::Borrowed(self);
        }
        let Some(index) = self.bounds.get_or_init(|| {
            let mut by_min: Vec<_> = (0..self.len()).filter(|&i| !self[i].is_empty()).collect();
            if by_min.iter().any(|&i| {
                self[i].min_key.len() < types.len() || self[i].max_key.len() < types.len()
            }) {
                return None;
            }
            by_min
                .sort_unstable_by(|&i, &j| compare_keys(types, &self[i].min_key, &self[j].min_key));
            let mut prefix_max = Vec::with_capacity(by_min.len());
            let mut largest = by_min.first().copied().unwrap_or(0);
            for &i in &by_min {
                if compare_keys(types, &self[i].max_key, &self[largest].max_key).is_gt() {
                    largest = i;
                }
                prefix_max.push(largest);
            }
            Some(PartBounds {
                types: types.to_vec(),
                by_min,
                prefix_max,
            })
        }) else {
            return Cow::Borrowed(self);
        };
        if index.types != types {
            return Cow::Borrowed(self);
        }
        let mut selected = Vec::new();
        for range in ranges {
            let lo = index
                .prefix_max
                .partition_point(|&i| range.wholly_below(types, &self[i].max_key));
            let hi = index
                .by_min
                .partition_point(|&i| !range.wholly_above(types, &self[i].min_key));
            if lo >= hi {
                continue;
            }
            if hi - lo > self.len() / 2 - selected.len() {
                return Cow::Borrowed(self);
            }
            // The normal scan still tests exact intersection for every candidate.
            selected.extend_from_slice(&index.by_min[lo..hi]);
        }
        selected.sort_unstable();
        selected.dedup();
        Cow::Owned(selected.into_iter().map(|i| self[i].clone()).collect())
    }

    /** Pin the address space used by a ranked scan through candidate and payload reads. */
    pub(crate) fn candidate_list_with_partitions(
        &self,
        types: &[DataType],
        ranges: &[OwnedRange],
        partition_filter: &[coordinator_storage::PartitionPredicate],
    ) -> PartList {
        match self.candidates_with_partitions(types, ranges, partition_filter) {
            Cow::Borrowed(_) => Arc::clone(&self.entries),
            Cow::Owned(parts) => Arc::new(parts),
        }
    }

    fn leased(&self) -> Parts {
        Parts {
            entries: Arc::clone(&self.entries),
            _leases: self.entries.iter().map(PartLease::new).collect(),
        }
    }
}

/** Active parts with individually counted background-operation leases. */
#[derive(Debug, Clone)]
pub struct Parts {
    entries: PartList,
    _leases: Vec<PartLease>,
}

impl std::ops::Deref for Parts {
    type Target = [Arc<PartEntry>];

    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}

/** An uncounted snapshot used only to render `system.data_parts`. */
pub type PartList = Arc<Vec<Arc<PartEntry>>>;

/** An outdated part: covered by an active one, still on disk. */
#[derive(Debug, Clone)]
pub struct OutdatedPart {
    /** The part. */
    pub entry: Arc<PartEntry>,
    /** When it became outdated, in seconds since the Unix epoch. */
    pub at: u64,
}

/**
 * What a table is at the moment, for the work done apart from a statement (merges, cleanup):
 * the definition its latest handle was opened with, so a chain of tasks follows an `ALTER`.
 */
pub struct TableShape {
    /** The definition. */
    pub def: TableDef,
    /** Its sorting key. */
    pub key: Key,
    /** Its settings. */
    pub settings: Settings,
    /** Its resolved merge-mode folding plan. */
    pub merge_mode: crate::merge_mode::ResolvedMergeMode,
    /** The positions of its stored columns, in column order. */
    pub stored: Vec<usize>,
    /** Its computed columns, for a part that lacks one. */
    pub fills: Fills,
    /** Its lifecycle definition, compiled on first use. */
    pub ttl: crate::ttl::Ttls,
    /** Its `PARTITION BY` definition, compiled on first use. */
    pub partitions: crate::partition::Partitions,
    pub(crate) indexes: crate::part::skipping::Programs,
}

impl TableShape {
    /**
     * The shape of `def`.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when the definition has no resolved sorting key, or a stored clause
     * `validate` refuses.
     */
    pub fn of(def: &TableDef) -> Result<TableShape> {
        crate::codec::validate_table_codecs(def)?;
        let key = Key::of(def)?;
        let settings = Settings::of(def)?;
        let merge_mode = crate::merge_mode::ResolvedMergeMode::of(def, &key, &settings)?;
        Ok(TableShape {
            def: def.clone(),
            key,
            settings,
            merge_mode,
            stored: (0..def.columns.len())
                .filter(|&c| def.stores_column(c))
                .collect(),
            fills: Fills::default(),
            ttl: crate::ttl::Ttls::default(),
            partitions: crate::partition::Partitions::default(),
            indexes: Default::default(),
        })
    }
}

/**
 * What a table is at one moment, for a reader or a merge: its parts, and what it takes to read
 * them.
 */
#[derive(Clone)]
pub struct TableView {
    /** The active parts. */
    pub parts: Arc<PartVersion>,
    /** The changes of columns not yet applied to every part, oldest first. */
    pub pending: Arc<Vec<PendingCommand>>,
    /** What the table is, once a handle of it was opened in the process. */
    pub shape: Option<Arc<TableShape>>,
}

/** A mutation for one part ([`PartSet::runnable_mutations`]). */
pub struct RunnableMutation {
    /** The part. */
    pub part: Arc<PartEntry>,
    /** Its background-operation lease. */
    pub _lease: PartLease,
    /** The mutation's number, and so the new version's. */
    pub version: u64,
    /** What it does. */
    pub body: MutationBody,
    /** The changes of columns not yet applied to every part, oldest first. */
    pub pending: Arc<Vec<PendingCommand>>,
    /** What the table is. */
    pub shape: Arc<TableShape>,
}

/** How many times a part failed a mutation, and when it may try again. */
#[derive(Debug, Clone, Copy)]
struct Retry {
    wait: u64,
    at: u64,
}

/** Historical MVCC snapshot retained for open transactions reading at `snapshot_lsn`. */
#[derive(Clone)]
struct VersionedView {
    parts: Arc<PartVersion>,
    pending: Arc<Vec<PendingCommand>>,
}

/** Row-level lineage event for First-Committer-Wins conflict detection on base parts. */
#[derive(Clone)]
pub(crate) enum LineageEvent {
    /** Lightweight delete/update preserving physical row numbers within `(min, max, level)`. */
    Lightweight {
        mutation: u64,
        modified_rows: RoaringTreemap,
    },
    /** Full physical rewrite invalidating row numbering within `(min, max, level)`. */
    FullRewrite { mutation: u64 },
}

/** Borrowed live table state inspected under `PartSet::commit()` during transactional commit. */
pub(crate) struct TxInspect<'a> {
    pub gone: bool,
    pub active: &'a Arc<PartVersion>,
    pub shape: Option<&'a TableShape>,
    pub mutations: &'a BTreeMap<u64, MutationEntry>,
    pub lineage_log: &'a HashMap<(u64, u64, u32), Vec<LineageEvent>>,
}

/** What the inner lock of a [`PartSet`] holds. */
struct Inner {
    /** Whether the table's directory was read. */
    loaded: bool,
    active: Arc<PartVersion>,
    retired_views: Vec<Weak<PartVersion>>,
    outdated: Vec<OutdatedPart>,
    /** The next number of the block counter: block numbers and versions of parts both. */
    next_block: u64,
    shape: Option<Arc<TableShape>>,
    /** The table was dropped, or its `CREATE` rolled back: nothing is published any more. */
    gone: bool,
    /** A cleanup task is queued for the table. */
    cleanup_scheduled: bool,
    /** Another look at the table's merge selection is queued. */
    selection_scheduled: bool,
    /** The queue of mutations, by number: those not done, and the latest done. */
    mutations: BTreeMap<u64, MutationEntry>,
    /** The column commands of the committed mutations not done, oldest first. */
    pending: Arc<Vec<PendingCommand>>,
    /** The parts a task is mutating now, and to which mutation. */
    mutating: HashMap<PartName, u64>,
    /** The parts that failed a mutation, until one succeeds on them. */
    retries: HashMap<PartName, Retry>,
    /** MVCC history indexed by `TxCommitLog` LSN, pruned below the oldest active snapshot. */
    history: BTreeMap<u64, VersionedView>,
    /** Per-part-lineage mutation history for row-level First-Committer-Wins conflict detection. */
    lineage_log: HashMap<(u64, u64, u32), Vec<LineageEvent>>,
    /** Base parts pinned against background merges by active UPDATE/DELETE transactions. */
    merge_pins: HashMap<PartName, u32>,
}

impl Inner {
    fn publish_parts(&mut self, entries: Vec<Arc<PartEntry>>) {
        self.retired_views.retain(|view| view.strong_count() != 0);
        if Arc::strong_count(&self.active) > 1 {
            self.retired_views.push(Arc::downgrade(&self.active));
        }
        self.active = Arc::new(PartVersion::new(entries));
    }

    fn seed_history_before_publish(&mut self, oldest_active: Option<u64>) {
        if let Some(oldest) = oldest_active
            && self.history.range(..=oldest).next_back().is_none()
        {
            self.history.insert(
                0,
                VersionedView {
                    parts: Arc::clone(&self.active),
                    pending: Arc::clone(&self.pending),
                },
            );
        }
    }

    fn record_history(&mut self, lsn: u64, oldest_active: Option<u64>) {
        if oldest_active.is_some() || !self.history.is_empty() {
            self.history.insert(
                lsn,
                VersionedView {
                    parts: Arc::clone(&self.active),
                    pending: Arc::clone(&self.pending),
                },
            );
            self.prune_history(oldest_active);
        }
    }

    fn prune_history(&mut self, oldest_active: Option<u64>) {
        let Some(oldest) = oldest_active else {
            self.history.clear();
            self.lineage_log.clear();
            return;
        };
        if let Some(&floor) = self.history.range(..=oldest).next_back().map(|(k, _)| k) {
            self.history.retain(|&k, _| k >= floor);
        }
    }

    /** The commands [`pending`](Inner::pending) holds, from the queue. */
    fn rebuild_pending(&mut self) {
        let mut pending = Vec::new();
        for entry in self.mutations.values().filter(|entry| !entry.done) {
            if let Body::Columns(commands) = &entry.body {
                pending.extend(
                    commands
                        .iter()
                        .filter(|cmd| {
                            !matches!(
                                cmd,
                                ColumnCommand::DropIndex(_) | ColumnCommand::BuildIndex(_)
                            )
                        })
                        .map(|command| PendingCommand {
                            version: entry.version,
                            command: command.clone(),
                        }),
                );
            }
        }
        self.pending = Arc::new(pending);
    }

    /**
     * Mark done the mutations no active part is below, and tell whoever waits. A mutation not
     * committed is not done: it may yet go.
     */
    fn settle_mutations(&mut self, now: u64, loading: bool) -> bool {
        let lowest = self
            .active
            .iter()
            .map(|part| data_version(part.name))
            .min()
            .unwrap_or(u64::MAX);
        let mut changed = false;
        for entry in self
            .mutations
            .values_mut()
            .filter(|entry| !entry.done && entry.committed)
        {
            if entry.version <= lowest {
                entry.done = true;
                entry.finish_time = if loading { 0 } else { now };
                entry.fail = None;
                changed = true;
            }
        }
        if changed {
            self.rebuild_pending();
        }
        changed
    }

    /**
     * The number of the newest mutation at or below the part's data version: the mutation the
     * part is at. Only parts at the same one merge; a merge of others would
     * make one version of rows that no mutation has seen whole.
     */
    pub fn current_mutation(&self, name: PartName) -> u64 {
        let version = data_version(name);
        self.mutations
            .range(..=version)
            .next_back()
            .map_or(0, |(number, _)| *number)
    }
}

/**
 * The parts of one table, shared by the connections and tasks of the process (see the
 * [module documentation](self)). The files themselves are passed in by whoever calls: the
 * set lives in the file store's caches, and holding the store here would keep it forever.
 */
pub struct PartSet {
    table_id: u128,
    inner: Mutex<Inner>,
    /** See the [module documentation](self#the-locks). */
    commit: Arc<OwnedLock>,
    /** Wakes a statement that waits for a mutation. */
    mutations_changed: Condvar,
}

/** A committed transactional `ALTER TABLE` column mutation published atomically in [`PartSet::swap_at_lsn`]. */
pub(crate) struct TxColumnMutation {
    pub version: u64,
    pub create_time: u64,
    pub commands: Vec<ColumnCommand>,
    pub texts: Vec<String>,
}

/** A part ready to take its place: its temporary directory, and what its entry says. */
pub struct NewPart {
    /** The directory in the table's directory where it was written. */
    pub tmp_dir: String,
    /** Its entry; its name is replaced when the part takes a block number. */
    pub entry: PartEntry,
}

/** How a publication is checked, observed, and made durable. */
#[derive(Clone, Copy)]
pub struct PublishTo<'o> {
    /** The table's name, for the observer. */
    pub table: &'o str,
    /** The observer. */
    pub observer: Option<&'o dyn Observer>,
    /** Whether a directory's rename is made durable at once (`sync_on_rename`). */
    pub sync_dir: bool,
    /** Whether an INSERT recovery record is synchronized before its parts move. */
    pub sync_file: bool,
    /** The table definition an INSERT was planned and written with. */
    pub metadata_revision: u128,
}

impl PublishTo<'_> {
    /** Tell the observer that `point` was reached. */
    fn notify(&self, point: Point) {
        if let Some(observer) = self.observer {
            observer.reached(self.table, point);
        }
    }
}

/** What a merge's publication did. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeOutcome {
    /** The merged part took its place. */
    Published,
    /** An input is no longer active: the merged part is not the table's rows. */
    Stale,
}

impl PartSet {
    /** The set of table `table_id`, not yet loaded. */
    fn new(table_id: u128) -> PartSet {
        PartSet {
            table_id,
            inner: Mutex::new(Inner {
                loaded: false,
                active: Arc::new(PartVersion::new(Vec::new())),
                retired_views: Vec::new(),
                outdated: Vec::new(),
                next_block: FIRST_BLOCK,
                shape: None,
                gone: false,
                cleanup_scheduled: false,
                selection_scheduled: false,
                mutations: BTreeMap::new(),
                pending: Arc::new(Vec::new()),
                mutating: HashMap::new(),
                retries: HashMap::new(),
                history: BTreeMap::new(),
                lineage_log: HashMap::new(),
                merge_pins: HashMap::new(),
            }),
            commit: OwnedLock::new(),
            mutations_changed: Condvar::new(),
        }
    }

    /** The table's id. */
    pub fn table_id(&self) -> u128 {
        self.table_id
    }

    /** The inner state, locked. Each change is one step, so a poisoned lock is taken over. */
    fn inner(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /** The commit lock. Returns an owned guard usable across two-phase transaction commits. */
    pub(crate) fn commit(&self) -> OwnedLockGuard {
        self.commit.lock()
    }

    /** Bounded-timeout variant of [`Self::commit`] used by distributed 2PC `PREPARE`. */
    pub(crate) fn commit_timeout(&self, timeout: Duration) -> Option<OwnedLockGuard> {
        self.commit.lock_timeout(timeout)
    }

    /** Force reload from disk on the next read after an in-doubt 2PC transaction settles. */
    pub(crate) fn invalidate_loaded(&self) {
        let _commit = self.commit();
        let mut inner = self.inner();
        inner.loaded = false;
        inner.active = Arc::new(PartVersion::new(Vec::new()));
        inner.outdated.clear();
    }

    /** Pin a base part against background merges while a transaction stages UPDATE/DELETE on it. */
    pub(crate) fn pin_merge(&self, name: PartName) {
        let mut inner = self.inner();
        *inner.merge_pins.entry(name).or_insert(0) += 1;
    }

    /** Release a previously acquired merge pin on `name`. */
    pub(crate) fn unpin_merge(&self, name: PartName) {
        let mut inner = self.inner();
        if let Some(count) = inner.merge_pins.get_mut(&name) {
            if *count <= 1 {
                inner.merge_pins.remove(&name);
            } else {
                *count -= 1;
            }
        }
    }

    /** Whether any open transaction holds a merge pin on `name`. */
    /** Whether `name` is currently pinned against background merges by an active transaction. */
    pub(crate) fn is_merge_pinned(&self, name: &PartName) -> bool {
        self.inner().merge_pins.contains_key(name)
    }

    /** Count active parts belonging to `partition` (used for per-partition `part_limit`). */
    pub fn active_count_in_partition(
        &self,
        files: &dyn FileStore,
        partition: &crate::partition::PartitionId,
    ) -> Result<u64> {
        let active = self.active(files)?;
        Ok(active
            .iter()
            .filter(|p| &p.name.partition == partition)
            .count() as u64)
    }

    /**
     * Snapshot the table's active parts as of `snapshot_lsn`, returning the immutable
     * [`PartVersion`] and per-part [`PartLease`] guards that prevent background cleanup
     * from removing those parts until dropped.
     *
     * # Errors
     *
     * * `UNKNOWN_TABLE` if the table has already been dropped.
     * * `IO_ERROR` / `FORMAT_ERROR` if initial directory loading fails.
     */
    pub(crate) fn active_at_lsn(
        &self,
        files: &dyn FileStore,
        table_name: &str,
        snapshot_lsn: u64,
    ) -> Result<(Arc<PartVersion>, Vec<PartLease>)> {
        let mut inner = self.inner();
        self.ensure_loaded(files, &mut inner)?;
        self.check_there(&inner, table_name)?;
        let version = inner
            .history
            .range(..=snapshot_lsn)
            .next_back()
            .map(|(_, v)| Arc::clone(&v.parts))
            .unwrap_or_else(|| Arc::clone(&inner.active));
        let leases = version.iter().map(PartLease::new).collect();
        Ok((version, leases))
    }

    /**
     * Atomically publish validated parts from an online backup restore session.
     *
     * Allocates fresh monotonic block numbers from `next_block` so restored parts never collide
     * with existing active parts, outdated parts still held by readers, or historical mutations.
     * Uses [`crate::insert_intent::PendingInsert`] when publishing multiple parts and crash-safe
     * `.drop_part_` tombstones when replacing existing parts in [`RestoreTableMode::Replace`].
     */
    pub(crate) fn publish_backup_restore(
        &self,
        files: &dyn FileStore,
        table: &TableDef,
        mode: coordinator_storage::RestoreTableMode,
        partition_ids: Option<&[String]>,
        staged_parts: Vec<(String, PartEntry)>,
        sync: bool,
    ) -> Result<()> {
        let _commit = self.commit();
        let (first, replaced) = {
            let mut inner = self.inner();
            self.ensure_loaded(files, &mut inner)?;
            self.check_there(&inner, &table.name)?;
            let replaced = match mode {
                coordinator_storage::RestoreTableMode::Replace => inner
                    .active
                    .iter()
                    .filter(|part| {
                        partition_ids.is_none_or(|ids| {
                            ids.iter().any(|id| {
                                id == part.name.partition.as_str()
                                    || id == part.partition.partition_value.as_ref()
                            })
                        })
                    })
                    .map(|part| part.name)
                    .collect(),
                coordinator_storage::RestoreTableMode::Create
                | coordinator_storage::RestoreTableMode::Append => Vec::new(),
            };
            let first = inner.next_block;
            inner.next_block += staged_parts.len() as u64;
            (first, replaced)
        };

        let mut staged_names: Vec<(String, PartName)> = Vec::with_capacity(staged_parts.len());
        let mut entries: Vec<PartEntry> = Vec::with_capacity(staged_parts.len());
        for (offset, (tmp_dir, entry)) in staged_parts.into_iter().enumerate() {
            let new_name =
                PartName::new_partition_block(entry.name.partition, first + offset as u64);
            staged_names.push((tmp_dir, new_name));
            entries.push(PartEntry {
                name: new_name,
                ..entry
            });
        }

        let committed_intent = if staged_names.is_empty() {
            None
        } else if staged_names.len() == 1 {
            let (tmp_dir, final_name) = &staged_names[0];
            files.rename_dir(
                &part_dir(self.table_id, tmp_dir),
                &part_dir(self.table_id, &final_name.to_string()),
            )?;
            if sync {
                files.sync_dir(&table_dir(self.table_id))?;
            }
            None
        } else {
            let serial = next_tmp();
            let pending = match crate::insert_intent::PendingInsert::write(
                files,
                self.table_id,
                serial,
                &staged_names,
                sync,
                sync,
            ) {
                Ok(pending) => pending,
                Err(error) => {
                    for (tmp_dir, _) in &staged_names {
                        let _ = files.remove_dir(&part_dir(self.table_id, tmp_dir));
                    }
                    return Err(error);
                }
            };
            Some(pending.commit(files, sync, || {})?)
        };

        let covered_outdated = if replaced.is_empty() {
            Vec::new()
        } else {
            let covered = self.outdated_covered_by(&replaced);
            for name in replaced.iter().chain(&covered) {
                write_drop_marker(files, self.table_id, name)?;
            }
            if sync {
                files.sync_dir(&table_dir(self.table_id))?;
            }
            covered
        };

        if !covered_outdated.is_empty() {
            let mut inner = self.inner();
            for existing in &mut inner.outdated {
                if covered_outdated.contains(&existing.entry.name) {
                    existing.at = NO_LIFETIME;
                }
            }
        }

        let part_refs: Vec<_> = entries
            .iter()
            .map(|entry| crate::replication::part_ref(&entry.name))
            .collect();
        self.swap_with_notify_and_history(files, entries, &replaced, true, false);

        if !replaced.is_empty() {
            files.caches().get::<PartCache>().evict_table(self.table_id);
        }

        let sync_error = committed_intent.and_then(|committed| committed.finish(files));
        if let Some(error) = sync_error {
            return Err(error);
        }

        let repl_slot = coordinator_replication::ReplicationHookSlot::of(files);
        if mode == coordinator_storage::RestoreTableMode::Replace && !replaced.is_empty() {
            if let Some(pids) = partition_ids {
                for pid in pids {
                    let _ = repl_slot.emit_columnstore_drop_partition(self.table_id, pid);
                }
            } else {
                let _ = repl_slot.emit_columnstore_truncate(self.table_id);
            }
        }
        if !part_refs.is_empty() {
            let _ = repl_slot.emit_columnstore_parts(self.table_id, part_refs, None);
        }

        Ok(())
    }

    /**
     * Read the table's view as of `snapshot_lsn`, preserving Snapshot Isolation across
     * multiple statements and multiple tables in one transaction.
     */
    pub(crate) fn view_at(&self, files: &dyn FileStore, snapshot_lsn: u64) -> Result<TableView> {
        let mut inner = self.inner();
        self.ensure_loaded(files, &mut inner)?;
        if let Some(view) = inner
            .history
            .range(..=snapshot_lsn)
            .next_back()
            .map(|(_, v)| v)
        {
            return Ok(TableView {
                parts: Arc::clone(&view.parts),
                pending: Arc::clone(&view.pending),
                shape: inner.shape.clone(),
            });
        }
        // Snapshot taken before any history entry existed: record current active at snapshot_lsn
        // so later commits do not overwrite what this transaction observed.
        let view = VersionedView {
            parts: Arc::clone(&inner.active),
            pending: Arc::clone(&inner.pending),
        };
        inner.history.insert(snapshot_lsn, view);
        Ok(TableView {
            parts: Arc::clone(&inner.active),
            pending: Arc::clone(&inner.pending),
            shape: inner.shape.clone(),
        })
    }

    /**
     * Inspect active parts, metadata revision, pending undone mutations, and lineage history
     * while the caller holds [`PartSet::commit`].
     */
    pub(crate) fn inspect_for_tx_commit<R>(
        &self,
        files: &dyn FileStore,
        f: impl FnOnce(&TxInspect<'_>) -> Result<R>,
    ) -> Result<R> {
        let mut inner = self.inner();
        self.ensure_loaded(files, &mut inner)?;
        let inspect = TxInspect {
            gone: inner.gone,
            active: &inner.active,
            shape: inner.shape.as_deref(),
            mutations: &inner.mutations,
            lineage_log: &inner.lineage_log,
        };
        f(&inspect)
    }

    /** Reserve `count` consecutive block/mutation numbers (caller holds `commit()`). */
    pub(crate) fn reserve_blocks(&self, count: u64) -> u64 {
        let mut inner = self.inner();
        let first = inner.next_block;
        inner.next_block += count;
        first
    }

    /**
     * Phase 3 infallible RAM publication for one table of a committed transaction.
     * Caller holds [`PartSet::commit`] and [`RamPublishGuard`].
     */
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn swap_at_lsn(
        &self,
        commit_lsn: u64,
        oldest_active: Option<u64>,
        added: Vec<PartEntry>,
        replaced: &[PartName],
        lineage: Vec<((u64, u64, u32), LineageEvent)>,
        new_shape: Option<Arc<TableShape>>,
        column_mutations: Vec<TxColumnMutation>,
        release_pins: &[PartName],
    ) {
        let now = unix_seconds();
        let mut inner = self.inner();
        let mut active: Vec<Arc<PartEntry>> = Vec::with_capacity(inner.active.len() + added.len());
        let mut outdated = Vec::with_capacity(replaced.len());
        for part in inner.active.iter() {
            if replaced.contains(&part.name) {
                outdated.push(OutdatedPart {
                    entry: Arc::clone(part),
                    at: now,
                });
            } else {
                active.push(Arc::clone(part));
            }
        }
        active.extend(added.into_iter().map(Arc::new));
        active.sort_by_key(|a| a.name);
        inner.seed_history_before_publish(oldest_active);
        inner.publish_parts(active);
        inner.outdated.extend(outdated);
        if let Some(shape) = new_shape {
            inner.shape = Some(shape);
        }
        let has_col_mutations = !column_mutations.is_empty();
        for cm in column_mutations {
            inner.mutations.insert(
                cm.version,
                MutationEntry {
                    version: cm.version,
                    create_time: cm.create_time,
                    texts: cm.texts,
                    current_database: String::new(),
                    body: Body::Columns(cm.commands),
                    committed: false,
                    done: false,
                    finish_time: 0,
                    fail: None,
                    before: None,
                    before_shape: None,
                },
            );
        }
        if has_col_mutations {
            inner.rebuild_pending();
        }
        for (key, event) in lineage {
            inner.lineage_log.entry(key).or_default().push(event);
        }
        for pin in release_pins {
            if let Some(count) = inner.merge_pins.get_mut(pin) {
                if *count <= 1 {
                    inner.merge_pins.remove(pin);
                } else {
                    *count -= 1;
                }
            }
        }
        inner.record_history(commit_lsn, oldest_active);
        let settled = inner.settle_mutations(now, false);
        if settled {
            self.mutations_changed.notify_all();
        }
    }

    /**
     * Atomically publish autocommit row-addressed DML (part replacements + newly appended parts),
     * recording MVCC history and per-part lightweight lineage for concurrent transactions.
     * Caller holds [`PartSet::commit`].
     */
    pub(crate) fn swap_autocommit_dml(
        &self,
        files: &dyn FileStore,
        added: Vec<PartEntry>,
        replaced: &[PartName],
        lineage: Vec<((u64, u64, u32), LineageEvent)>,
    ) {
        let now = unix_seconds();
        let tx_log = TxCommitLog::of(files);
        let oldest_active = tx_log.oldest_active_snapshot_lsn();
        let ram_guard = oldest_active.map(|_| tx_log.begin_ram_publish());
        let mut inner = self.inner();
        let mut active: Vec<Arc<PartEntry>> = Vec::with_capacity(inner.active.len() + added.len());
        let mut outdated = Vec::with_capacity(replaced.len());
        for part in inner.active.iter() {
            if replaced.contains(&part.name) {
                outdated.push(OutdatedPart {
                    entry: Arc::clone(part),
                    at: now,
                });
            } else {
                active.push(Arc::clone(part));
            }
        }
        active.extend(added.into_iter().map(Arc::new));
        active.sort_by_key(|a| a.name);
        inner.seed_history_before_publish(oldest_active);
        inner.publish_parts(active);
        inner.outdated.extend(outdated);
        if let Some(guard) = ram_guard {
            for (key, event) in lineage {
                inner.lineage_log.entry(key).or_default().push(event);
            }
            let lsn = guard.commit_lsn();
            inner.record_history(lsn, oldest_active);
            guard.publish();
        } else {
            inner.prune_history(None);
        }
        let settled = inner.settle_mutations(now, false);
        if settled {
            self.mutations_changed.notify_all();
        }
    }

    /**
     * Record what the table is, when no handle has yet: an `ALTER` that a statement planned
     * before does not undo, since only an `ALTER` changes it from then on
     * ([`set_shape`](PartSet::set_shape)).
     */
    pub fn set_shape_if_none(&self, shape: impl FnOnce() -> Arc<TableShape>) {
        let mut inner = self.inner();
        if inner.shape.is_none() {
            inner.shape = Some(shape());
        }
    }

    /** Record what the table is now: an `ALTER` changed it, or a failed one is taken back. */
    pub fn set_shape(&self, shape: Arc<TableShape>) {
        self.inner().shape = Some(shape);
    }

    /** What the table is now, once a handle of it was opened in the process. */
    pub fn shape(&self) -> Option<Arc<TableShape>> {
        self.inner().shape.clone()
    }

    /** Whether the table is gone ([`PartSets::forget`]). */
    pub fn is_gone(&self) -> bool {
        self.inner().gone
    }

    /**
     * The table's active parts now, reading its directory if this is the first time in
     * the process.
     *
     * # Errors
     *
     * * `IO_ERROR` - the directory cannot be listed or a leftover removed.
     * * `FORMAT_ERROR` - two parts intersect and neither covers the other: no sequence of
     *   statements leaves that, so the directory was changed by hand.
     */
    pub fn active(&self, files: &dyn FileStore) -> Result<Parts> {
        let mut inner = self.inner();
        self.ensure_loaded(files, &mut inner)?;
        Ok(inner.active.leased())
    }

    /**
     * What a reader of the table takes: its active parts, and the changes of columns they are
     * read through, at one moment.
     *
     * # Errors
     *
     * As [`active`](PartSet::active).
     */
    pub fn view(&self, files: &dyn FileStore) -> Result<TableView> {
        let mut inner = self.inner();
        self.ensure_loaded(files, &mut inner)?;
        Ok(TableView {
            parts: Arc::clone(&inner.active),
            pending: Arc::clone(&inner.pending),
            shape: inner.shape.clone(),
        })
    }

    /**
     * The table's active and outdated parts at one moment, reading its directory if need be, so
     * no part is in both and none in neither. Whoever keeps what this returns keeps those parts
     * on disk.
     *
     * # Errors
     *
     * As [`active`](PartSet::active).
     */
    pub fn listing(
        &self,
        files: &dyn FileStore,
    ) -> Result<(PartList, Vec<OutdatedPart>, HashMap<PartName, u32>)> {
        let mut inner = self.inner();
        self.ensure_loaded(files, &mut inner)?;
        // A view owns the whole immutable directory. Calculate individual reader
        // counts only when listing parts, under the same lock that selects the list.
        let mut counts = HashMap::new();
        let mut add = |version: &PartVersion, readers: usize| {
            if readers != 0 {
                for part in version.iter() {
                    *counts.entry(part.name).or_default() += readers as u32;
                }
            }
        };
        add(&inner.active, Arc::strong_count(&inner.active) - 1);
        for weak in &inner.retired_views {
            if let Some(version) = weak.upgrade() {
                add(&version, Arc::strong_count(&version) - 1);
            }
        }
        Ok((
            Arc::clone(&inner.active.entries),
            inner.outdated.clone(),
            counts,
        ))
    }

    /**
     * Read the table's directory now if nothing has yet, by `settings`: for the open of a
     * database, which has a table's definition but no handle of it.
     *
     * # Errors
     *
     * As [`active`](PartSet::active).
     */
    pub fn load_with(&self, files: &dyn FileStore, settings: &Settings) -> Result<()> {
        self.load_by(files, &mut self.inner(), settings)
    }

    /** Read the table's directory, once, by the settings of its latest handle. */
    fn ensure_loaded(&self, files: &dyn FileStore, inner: &mut Inner) -> Result<()> {
        let settings = inner
            .shape
            .as_ref()
            .map_or_else(Settings::default, |shape| shape.settings.clone());
        self.load_by(files, inner, &settings)
    }

    /** Read the table's directory, once, by `settings`. */
    fn load_by(&self, files: &dyn FileStore, inner: &mut Inner, settings: &Settings) -> Result<()> {
        if inner.loaded {
            return Ok(());
        }
        let loaded = load(files, self.table_id, settings)?;
        inner.publish_parts(loaded.active);
        inner.outdated = loaded.outdated;
        inner.next_block = loaded.next_block;
        inner.mutations = loaded.mutations;
        inner.loaded = true;
        inner.rebuild_pending();
        inner.settle_mutations(0, true);
        Ok(())
    }

    /**
     * Fail unless the table is still there.
     *
     * # Errors
     *
     * `UNKNOWN_TABLE` once the table is gone: what a statement wrote can no longer be
     * published, as it would be for a table dropped while the statement ran.
     */
    fn check_there(&self, inner: &Inner, table: &str) -> Result<()> {
        if inner.gone {
            return Err(Error::new(
                ErrorCode::UnknownTable,
                format!("table {table} was dropped while the statement ran"),
            ));
        }
        Ok(())
    }

    /** Publish one staged part in the single-part tests of the group publication path. */
    #[cfg(test)]
    pub fn publish(&self, files: &dyn FileStore, to: PublishTo<'_>, block: NewPart) -> Result<()> {
        self.publish_insert(files, to, vec![block])
    }

    /**
     * Publish every staged part of one INSERT as a single snapshot change. Block numbers and
     * the commit lock cover the whole batch. A durable intent makes an interrupted publication
     * recoverable: before its atomic commit rename the whole statement is rolled back, and after
     * it every part is retained.
     *
     * # Errors
     *
     * * `UNKNOWN_TABLE` - the table is gone.
     * * `CONCURRENT_DDL` - the table's definition changed while the INSERT was writing.
     * * `IO_ERROR` - before the commit point no part is published; a directory fsync failure
     *   after that point leaves the complete batch published.
     */
    pub fn publish_insert(
        &self,
        files: &dyn FileStore,
        to: PublishTo<'_>,
        blocks: Vec<NewPart>,
    ) -> Result<()> {
        if blocks.is_empty() {
            return Ok(());
        }
        let _commit = self.commit();
        self.publish_insert_with_commit(files, to, blocks)
    }

    fn publish_insert_with_commit(
        &self,
        files: &dyn FileStore,
        to: PublishTo<'_>,
        blocks: Vec<NewPart>,
    ) -> Result<()> {
        if blocks.is_empty() {
            return Ok(());
        }
        let first =
            (|| {
                let mut inner = self.inner();
                self.ensure_loaded(files, &mut inner)?;
                self.check_there(&inner, to.table)?;
                if inner.shape.as_ref().is_some_and(|shape| {
                    shape.def.storage.metadata_revision != to.metadata_revision
                }) {
                    return Err(Error::new(
                        ErrorCode::ConcurrentDdl,
                        format!(
                            "table {} changed while the statement ran; retry the INSERT",
                            to.table
                        ),
                    ));
                }
                let first = inner.next_block;
                inner.next_block += blocks.len() as u64;
                Ok(first)
            })();
        let first = match first {
            Ok(first) => first,
            Err(error) => {
                for block in &blocks {
                    let _ = files.remove_dir(&part_dir(self.table_id, &block.tmp_dir));
                }
                return Err(error);
            }
        };
        let mut staged = Vec::with_capacity(blocks.len());
        let mut entries = Vec::with_capacity(blocks.len());
        for (offset, block) in blocks.into_iter().enumerate() {
            let name =
                PartName::new_partition_block(block.entry.name.partition, first + offset as u64);
            staged.push((block.tmp_dir, name));
            entries.push(PartEntry {
                name,
                ..block.entry
            });
        }
        if staged.len() == 1 {
            let (temporary, name) = staged.remove(0);
            files.rename_dir(
                &part_dir(self.table_id, &temporary),
                &part_dir(self.table_id, &name.to_string()),
            )?;
            to.notify(Point::PartRenamed(Work::Insert));
            let synced = if to.sync_dir {
                files.sync_dir(&table_dir(self.table_id))
            } else {
                Ok(())
            };
            if synced.is_ok() {
                to.notify(Point::Synced);
            }
            let part_refs: Vec<_> = entries
                .iter()
                .map(|entry| crate::replication::part_ref(&entry.name))
                .collect();
            self.swap_with_notify_and_history(files, entries, &[], true, false);
            synced?;
            let _ = coordinator_replication::ReplicationHookSlot::of(files).emit_columnstore_parts(
                self.table_id,
                part_refs,
                None,
            );
            to.notify(Point::PartsPublished);
            return Ok(());
        }
        let serial = next_tmp();
        let pending = match crate::insert_intent::PendingInsert::write(
            files,
            self.table_id,
            serial,
            &staged,
            to.sync_file,
            to.sync_dir,
        ) {
            Ok(pending) => pending,
            Err(error) => {
                for (temporary, _) in &staged {
                    let _ = files.remove_dir(&part_dir(self.table_id, temporary));
                }
                return Err(error);
            }
        };
        let committed = pending.commit(files, to.sync_dir, || {
            to.notify(Point::PartRenamed(Work::Insert));
        })?;
        let after_commit = committed.sync_error().is_none();
        let part_refs: Vec<_> = entries
            .iter()
            .map(|entry| crate::replication::part_ref(&entry.name))
            .collect();
        self.swap_with_notify_and_history(files, entries, &[], true, false);
        let sync_error = committed.finish(files);
        if after_commit {
            to.notify(Point::Synced);
        }
        if let Some(error) = sync_error {
            return Err(error);
        }
        let _ = coordinator_replication::ReplicationHookSlot::of(files).emit_columnstore_parts(
            self.table_id,
            part_refs,
            None,
        );
        to.notify(Point::PartsPublished);
        Ok(())
    }

    /**
     * Publish the merged part `merged` in place of `inputs`, unless an input is no longer active.
     * An input that is gone leaves the part out, and the caller removes its temporary directory.
     *
     * # Errors
     *
     * `UNKNOWN_TABLE` when the table is gone; `IO_ERROR` when the rename failed, which changes
     * nothing, or the fsync failed, after which the part is published all the same, as in
     * [`publish`](PartSet::publish).
     */
    pub fn publish_merge(
        &self,
        files: &dyn FileStore,
        to: PublishTo<'_>,
        merged: NewPart,
        inputs: &[Arc<PartEntry>],
    ) -> Result<MergeOutcome> {
        let (outcome, _) =
            self.publish_replacing(files, to, merged, inputs, Work::Merge, None, true)?;
        Ok(outcome)
    }

    /**
     * Publish the new version `version` of `part`, the work of mutation `mutation`, in place of
     * it, unless the part is no longer active or the mutation was killed meanwhile. What failed on
     * the part before is forgotten.
     *
     * # Errors
     *
     * As [`publish_merge`](PartSet::publish_merge).
     */
    pub fn publish_mutated(
        &self,
        files: &dyn FileStore,
        to: PublishTo<'_>,
        version: NewPart,
        part: &Arc<PartEntry>,
        mutation: u64,
    ) -> Result<MergeOutcome> {
        let (outcome, _) = self.publish_mutated_inner(files, to, version, part, mutation, true)?;
        Ok(outcome)
    }

    /**
     * Same as [`publish_mutated`](PartSet::publish_mutated), but defers notifying
     * `wait_mutation` waiters so the background [`MutateTask`] can release its part claim
     * and plan any follow-up merge before the mutating client submits the next mutation.
     * Callers must invoke [`notify_mutations_changed`](PartSet::notify_mutations_changed)
     * when the returned `bool` is `true`.
     */
    pub fn publish_mutated_deferred(
        &self,
        files: &dyn FileStore,
        to: PublishTo<'_>,
        version: NewPart,
        part: &Arc<PartEntry>,
        mutation: u64,
    ) -> Result<(MergeOutcome, bool)> {
        self.publish_mutated_inner(files, to, version, part, mutation, false)
    }

    /** Wake any callers waiting in [`wait_mutation`](PartSet::wait_mutation). */
    pub fn notify_mutations_changed(&self) {
        self.mutations_changed.notify_all();
    }

    fn publish_mutated_inner(
        &self,
        files: &dyn FileStore,
        to: PublishTo<'_>,
        version: NewPart,
        part: &Arc<PartEntry>,
        mutation: u64,
        notify: bool,
    ) -> Result<(MergeOutcome, bool)> {
        let name = part.name;
        let (outcome, settled) = self.publish_replacing(
            files,
            to,
            version,
            std::slice::from_ref(part),
            Work::Mutation,
            Some(mutation),
            notify,
        )?;
        if outcome == MergeOutcome::Published {
            self.mutation_succeeded(name);
        }
        Ok((outcome, settled))
    }

    /** See [`publish_merge`](PartSet::publish_merge) and [`publish_mutated`](PartSet::publish_mutated). */
    #[allow(clippy::too_many_arguments)]
    fn publish_replacing(
        &self,
        files: &dyn FileStore,
        to: PublishTo<'_>,
        new: NewPart,
        inputs: &[Arc<PartEntry>],
        work: Work,
        mutation: Option<u64>,
        notify: bool,
    ) -> Result<(MergeOutcome, bool)> {
        let _commit = self.commit();
        {
            let inner = self.inner();
            self.check_there(&inner, to.table)?;
            let inputs_active = inputs
                .iter()
                .all(|input| inner.active.iter().any(|p| Arc::ptr_eq(p, input)));
            let merge_pinned = work == Work::Merge
                && inputs
                    .iter()
                    .any(|input| inner.merge_pins.contains_key(&input.name));
            // Never publish a merge combining inputs at different current mutation versions
            // (which would stamp the output with the highest version and skip pending mutations
            // on the lower-version input parts).
            let merge_version_mismatch = work == Work::Merge && inputs.len() >= 2 && {
                let first = inner.current_mutation(inputs[0].name);
                inputs[1..]
                    .iter()
                    .any(|input| inner.current_mutation(input.name) != first)
            };
            let mutation_there =
                mutation.is_none_or(|number| inner.mutations.contains_key(&number));
            if !inputs_active || merge_pinned || merge_version_mismatch || !mutation_there {
                return Ok((MergeOutcome::Stale, false));
            }
        }
        let id = self.table_id;
        files.rename_dir(
            &part_dir(id, &new.tmp_dir),
            &part_dir(id, &new.entry.name.to_string()),
        )?;
        to.notify(Point::PartRenamed(work));
        let synced = if to.sync_dir {
            files.sync_dir(&table_dir(id))
        } else {
            Ok(())
        };
        if synced.is_ok() {
            to.notify(Point::Synced);
        }
        let replaced: Vec<PartName> = inputs.iter().map(|p| p.name).collect();
        let new_ref = crate::replication::part_ref(&new.entry.name);
        let replace_range = replaced
            .iter()
            .map(|p| p.min_block)
            .min()
            .zip(replaced.iter().map(|p| p.max_block).max());
        let settled = self.swap_with_notify_and_history(
            files,
            vec![new.entry],
            &replaced,
            notify,
            work == Work::Mutation,
        );
        if let Err(error) = synced {
            // The mutation is already settled in memory; wake waiters now because the
            // caller will not receive `Ok((_, true))` to perform a deferred notify.
            if settled && !notify {
                self.notify_mutations_changed();
            }
            return Err(error);
        }
        let _ = coordinator_replication::ReplicationHookSlot::of(files).emit_columnstore_parts(
            self.table_id,
            vec![new_ref],
            replace_range,
        );
        to.notify(Point::PartsPublished);
        Ok((MergeOutcome::Published, settled))
    }

    /** Move one active part and publish its destination and metadata revision. */
    pub fn move_to_disk(&self, files: &dyn FileStore, name: PartName, disk: &str) -> Result<()> {
        let _commit = self.commit();
        {
            let inner = self.inner();
            if !inner.active.iter().any(|part| part.name == name) {
                return Ok(());
            }
        }
        let dir = part_dir(self.table_id, &name.to_string());
        files.move_dir_to_disk(disk, &dir)?;
        let (mut meta, old_meta_len) = PartMeta::read_sized(files, &dir)?;
        meta.ttl.disk = disk.to_string();
        let tmp = format!("{dir}/tmp_disk_meta_{}", next_tmp());
        files.create_dir(&tmp)?;
        let new_meta_len = (|| -> Result<u64> {
            let len = meta.write(files, &tmp, true)?;
            files.rename(&format!("{tmp}/{META_FILE}"), &format!("{dir}/{META_FILE}"))?;
            Ok(len)
        })();
        let _ = files.remove_dir(&tmp);
        let new_meta_len = new_meta_len?;
        files.sync_dir(&dir)?;
        let mut inner = self.inner();
        let mut active = inner.active.to_vec();
        let Some(part) = active.iter_mut().find(|part| part.name == name) else {
            return Ok(());
        };
        let mut updated = (**part).clone();
        updated.ttl.disk = disk.to_string();
        updated.bytes = updated.bytes.saturating_sub(old_meta_len) + new_meta_len;
        *part = Arc::new(updated);
        inner.publish_parts(active);
        drop(inner);
        files.finish_move(&dir)
    }

    /** Ensure `PartSet` has loaded from disk (cleaning any pre-existing stale `tmp_*` dirs). */
    pub(crate) fn ensure_loaded_for_replication(&self, files: &dyn FileStore) -> Result<()> {
        let mut inner = self.inner();
        self.ensure_loaded(files, &mut inner)
    }

    /**
     * Validate and atomically publish a replicated part staged under `tmp_dir_name`.
     *
     * Idempotent: if an equal or strictly covering active part already exists, cleans up
     * `tmp_dir_name` and returns `Ok(false)`. Any existing active parts strictly covered by
     * `name` (`[min_block..=max_block]`) are atomically replaced and marked outdated.
     */
    pub(crate) fn publish_replicated_part(
        &self,
        files: &dyn FileStore,
        tmp_dir_name: &str,
        name: PartName,
        sync: bool,
    ) -> Result<bool> {
        let _commit = self.commit();
        let tmp_full = part_dir(self.table_id, tmp_dir_name);
        let final_full = part_dir(self.table_id, &name.to_string());

        let (already_covered, replaced) = {
            let mut inner = self.inner();
            self.ensure_loaded(files, &mut inner)?;
            if inner.gone {
                let _ = files.remove_dir(&tmp_full);
                return Err(Error::new(
                    ErrorCode::UnknownTable,
                    format!("table {} was dropped on replica", self.table_id),
                ));
            }
            let covered = inner
                .active
                .iter()
                .any(|existing| existing.name.contains(&name));
            if covered {
                (true, Vec::new())
            } else {
                let mut replaced = Vec::new();
                for existing in inner.active.iter() {
                    if name.contains(&existing.name) {
                        replaced.push(existing.name);
                    } else if existing.name.partition == name.partition
                        && existing.name.min_block <= name.max_block
                        && name.min_block <= existing.name.max_block
                    {
                        let existing_name = existing.name;
                        drop(inner);
                        let _ = files.remove_dir(&tmp_full);
                        return Err(Error::format(format!(
                            "replicated part {name} of table {} intersects active part {existing_name} without containment",
                            self.table_id
                        )));
                    }
                }
                (false, replaced)
            }
        };

        if already_covered {
            let _ = files.remove_dir(&tmp_full);
            return Ok(false);
        }

        // Adapt `meta.ttl.disk` when primary and replica have different `<storage><disks>` layouts.
        let disk_names = files.disk_names();
        if let Ok((mut meta, _)) = PartMeta::read_sized(files, &tmp_full)
            && !meta.ttl.disk.is_empty()
            && !disk_names.iter().any(|d| d == &meta.ttl.disk)
        {
            meta.ttl.disk = "default".to_owned();
            let tmp_meta = format!("{tmp_full}/tmp_repl_meta_{}", next_tmp());
            let adapt_res = (|| -> Result<()> {
                files.create_dir(&tmp_meta)?;
                meta.write(files, &tmp_meta, sync)?;
                files.rename(
                    &format!("{tmp_meta}/{META_FILE}"),
                    &format!("{tmp_full}/{META_FILE}"),
                )
            })();
            let _ = files.remove_dir(&tmp_meta);
            if let Err(err) = adapt_res {
                let _ = files.remove_dir(&tmp_full);
                return Err(err);
            }
        }

        // Validate every file and recorded byte length before publishing.
        let entry = match read_part(files, &tmp_full, name) {
            Ok(entry) => entry,
            Err(err) => {
                let _ = files.remove_dir(&tmp_full);
                return Err(err);
            }
        };

        // Remove any stale outdated tracking, cached handles, drop tombstone, or leftover
        // directory under `name` so cleanup or restart recovery cannot later delete the new part.
        {
            let mut inner = self.inner();
            inner.outdated.retain(|old| old.entry.name != name);
        }
        files.caches().get::<PartCache>().evict(self.table_id, name);
        let marker = drop_marker_path(self.table_id, &name);
        if files.exists(&marker)? {
            files.remove_file(&marker)?;
        }
        if files.exists(&final_full)? {
            let stale = part_dir(self.table_id, &format!("tmp_delete_{name}_{}", next_tmp()));
            if files.rename_dir(&final_full, &stale).is_ok() {
                let _ = files.remove_dir(&stale);
            } else {
                let _ = files.remove_dir(&final_full);
            }
        }
        if let Err(err) = files.rename_dir(&tmp_full, &final_full) {
            let _ = files.remove_dir(&tmp_full);
            return Err(err);
        }
        if sync {
            files.sync_dir(&table_dir(self.table_id))?;
        }

        {
            let mut inner = self.inner();
            inner.next_block = inner
                .next_block
                .max(name.max_block.saturating_add(1))
                .max(name.mutation.saturating_add(1));
        }
        self.swap(vec![entry], &replaced);
        Ok(true)
    }

    /** Remove all active parts of this table on a replica (used for replicated TRUNCATE). */
    pub(crate) fn truncate_replicated(&self, files: &dyn FileStore) -> Result<()> {
        let _commit = self.commit();
        self.drop_parts_locked(files, None, false)?;
        Ok(())
    }

    /** Remove all active parts of `partition_id` on a replica (replicated DROP/DETACH PARTITION). */
    pub(crate) fn drop_partition_replicated(
        &self,
        files: &dyn FileStore,
        partition_id: &str,
    ) -> Result<()> {
        let _commit = self.commit();
        self.drop_parts_locked(files, Some(partition_id), false)?;
        Ok(())
    }

    /**
     * Crash-safely drop all active parts of the table (used by `TRUNCATE TABLE`), retiring them
     * immediately without scanning rows and keeping active readers alive until their pins drop.
     */
    pub(crate) fn drop_all_parts(&self, files: &dyn FileStore, sync_dir: bool) -> Result<()> {
        let _commit = self.commit();
        self.drop_parts_locked(files, None, sync_dir)?;
        let _ = coordinator_replication::ReplicationHookSlot::of(files)
            .emit_columnstore_truncate(self.table_id);
        Ok(())
    }

    /**
     * Crash-safely drop all active parts of `partition_id` (no-op when no active part belongs to
     * `partition_id`). Active readers retain valid files until their snapshot leases end.
     */
    pub(crate) fn drop_partition(
        &self,
        files: &dyn FileStore,
        partition_id: &str,
        sync_dir: bool,
    ) -> Result<()> {
        let _commit = self.commit();
        let dropped = self.drop_parts_locked(files, Some(partition_id), sync_dir)?;
        if dropped {
            let _ = coordinator_replication::ReplicationHookSlot::of(files)
                .emit_columnstore_drop_partition(self.table_id, partition_id);
        }
        Ok(())
    }

    /**
     * Hard-link all active parts of `partition_id` into `<table_dir>/detached/<part_name>` and
     * crash-safely retire them from `active` (no-op when no active part belongs to `partition_id`).
     */
    pub(crate) fn detach_partition(
        &self,
        files: &dyn FileStore,
        partition_id: &str,
        sync_dir: bool,
    ) -> Result<()> {
        let _commit = self.commit();
        let victims: Vec<Arc<PartEntry>> = {
            let mut inner = self.inner();
            self.ensure_loaded(files, &mut inner)?;
            inner
                .active
                .iter()
                .filter(|p| p.name.partition.as_str() == partition_id)
                .cloned()
                .collect()
        };
        if victims.is_empty() {
            return Ok(());
        }
        let detached_root = part_dir(self.table_id, DETACHED);
        files.create_dir(&detached_root)?;
        let mut created_detached: Vec<String> = Vec::with_capacity(victims.len());
        for part in &victims {
            let src = part_dir(self.table_id, &part.name.to_string());
            let mut dst = format!("{detached_root}/{}", part.name);
            if files.exists(&dst)? {
                let mut suffix = 1u64;
                loop {
                    let candidate = format!("{dst}_detached_{suffix}");
                    if !files.exists(&candidate)? {
                        dst = candidate;
                        break;
                    }
                    suffix += 1;
                }
            }
            if let Err(err) = copy_part_dir_hardlink(files, &src, &dst) {
                let _ = files.remove_dir(&dst);
                for prev in &created_detached {
                    let _ = files.remove_dir(prev);
                }
                return Err(err);
            }
            created_detached.push(dst);
        }
        if sync_dir {
            files.sync_dir(&detached_root)?;
        }
        let mut names = Vec::with_capacity(victims.len());
        for part in &victims {
            names.push(part.name);
        }
        let covered_outdated = self.outdated_covered_by(&names);
        for name in names.iter().chain(&covered_outdated) {
            write_drop_marker(files, self.table_id, name)?;
        }
        if sync_dir {
            files.sync_dir(&table_dir(self.table_id))?;
        }
        self.retire_dropped_parts(files, &names, &covered_outdated);
        let _ = coordinator_replication::ReplicationHookSlot::of(files)
            .emit_columnstore_drop_partition(self.table_id, partition_id);
        Ok(())
    }

    /**
     * Re-attach all detached parts matching `partition_id` (or one specific `part_name`) from
     * `<table_dir>/detached/` into the active table with freshly allocated block numbers.
     */
    pub(crate) fn attach_from_detached(
        &self,
        files: &dyn FileStore,
        to: PublishTo<'_>,
        expected_key: &crate::key::Key,
        partition_id: Option<&str>,
        single_part_name: Option<&str>,
    ) -> Result<()> {
        let _commit = self.commit();
        let detached_root = part_dir(self.table_id, DETACHED);
        if !files.exists(&detached_root)? {
            return Err(Error::new(
                ErrorCode::UnknownPartition,
                match (partition_id, single_part_name) {
                    (Some(pid), _) => format!("no detached parts found for partition '{pid}'"),
                    (_, Some(name)) => format!("detached part '{name}' does not exist"),
                    _ => "no detached parts found".to_string(),
                },
            ));
        }
        let mut candidates: Vec<(String, PartName)> = Vec::new();
        for entry in files.list(&detached_root)? {
            let full = format!("{detached_root}/{entry}");
            if !files.is_dir(&full)? {
                continue;
            }
            // Match canonical part names or collision-suffixed `<name>_detached_<k>`.
            let base_name = entry
                .split_once("_detached_")
                .map_or(entry.as_str(), |(prefix, _)| prefix);
            if let Some(target_name) = single_part_name {
                if entry != target_name {
                    continue;
                }
                let Some(parsed) = PartName::from_dir(base_name) else {
                    return Err(Error::new(
                        ErrorCode::UnknownPartition,
                        format!("detached directory '{entry}' is not a valid part name"),
                    ));
                };
                candidates.push((entry, parsed));
            } else if let Some(pid) = partition_id
                && let Some(parsed) = PartName::from_dir(base_name)
                && parsed.partition.as_str() == pid
            {
                candidates.push((entry, parsed));
            }
        }
        if candidates.is_empty() {
            return Err(Error::new(
                ErrorCode::UnknownPartition,
                match (partition_id, single_part_name) {
                    (Some(pid), _) => format!("no detached parts found for partition '{pid}'"),
                    (_, Some(name)) => format!("detached part '{name}' does not exist"),
                    _ => "no detached parts found".to_string(),
                },
            ));
        }
        candidates.sort_by_key(|a| a.1);

        let mut staged_blocks: Vec<NewPart> = Vec::with_capacity(candidates.len());
        let mut attached_sources: Vec<String> = Vec::with_capacity(candidates.len());
        for (dir_name, parsed) in candidates {
            let src = format!("{detached_root}/{dir_name}");
            let meta = match PartMeta::read(files, &src) {
                Ok(meta) => meta,
                Err(err) => {
                    for b in &staged_blocks {
                        let _ = files.remove_dir(&part_dir(self.table_id, &b.tmp_dir));
                    }
                    return Err(err);
                }
            };
            if meta.key_columns != expected_key.names
                || meta.primary_len != expected_key.primary_len
                || meta.partition.partition_id != parsed.partition
            {
                for b in &staged_blocks {
                    let _ = files.remove_dir(&part_dir(self.table_id, &b.tmp_dir));
                }
                return Err(Error::new(
                    ErrorCode::FormatError,
                    format!(
                        "detached part '{dir_name}' has incompatible metadata for table {}",
                        to.table
                    ),
                ));
            }
            // Validate every part file and recorded byte length before publishing.
            let validated = match read_part(files, &src, parsed) {
                Ok(entry) => entry,
                Err(err) => {
                    for b in &staged_blocks {
                        let _ = files.remove_dir(&part_dir(self.table_id, &b.tmp_dir));
                    }
                    return Err(err);
                }
            };
            let tmp_dir = PartName::tmp_insert_partition(&parsed.partition, next_tmp());
            let dst = part_dir(self.table_id, &tmp_dir);
            if let Err(e) = copy_part_dir_hardlink(files, &src, &dst) {
                let _ = files.remove_dir(&dst);
                for b in &staged_blocks {
                    let _ = files.remove_dir(&part_dir(self.table_id, &b.tmp_dir));
                }
                return Err(e);
            }
            let entry = PartEntry {
                name: PartName::new_partition_block(parsed.partition, 0),
                ..validated
            };
            staged_blocks.push(NewPart { tmp_dir, entry });
            attached_sources.push(src);
        }

        self.publish_insert_with_commit(files, to, staged_blocks)?;
        for src in attached_sources {
            let _ = files.remove_dir(&src);
        }
        Ok(())
    }

    /** Move all active parts of `partition_id` to `disk`. Fails with `UNKNOWN_PARTITION` if empty. */
    pub(crate) fn move_partition_to_disk(
        &self,
        files: &dyn FileStore,
        partition_id: &str,
        disk: &str,
    ) -> Result<()> {
        let mut saw_any = false;
        for _ in 0..8 {
            let targets: Vec<PartName> = {
                let active = self.active(files)?;
                let mut list = Vec::new();
                for part in active.iter() {
                    if part.name.partition.as_str() != partition_id {
                        continue;
                    }
                    saw_any = true;
                    let dir = part_dir(self.table_id, &part.name.to_string());
                    if files.disk_of(&dir)? != disk {
                        list.push(part.name);
                    }
                }
                list
            };
            if targets.is_empty() {
                if !saw_any {
                    return Err(Error::new(
                        ErrorCode::UnknownPartition,
                        format!("partition '{partition_id}' has no active parts to move"),
                    ));
                }
                return Ok(());
            }
            for name in targets {
                self.move_to_disk(files, name, disk)?;
            }
        }
        Ok(())
    }

    fn drop_parts_locked(
        &self,
        files: &dyn FileStore,
        partition_id: Option<&str>,
        sync_dir: bool,
    ) -> Result<bool> {
        let replaced: Vec<PartName> = {
            let mut inner = self.inner();
            self.ensure_loaded(files, &mut inner)?;
            inner
                .active
                .iter()
                .filter(|p| partition_id.is_none_or(|pid| p.name.partition.as_str() == pid))
                .map(|p| p.name)
                .collect()
        };
        if replaced.is_empty() {
            return Ok(false);
        }
        let covered_outdated = self.outdated_covered_by(&replaced);
        for name in replaced.iter().chain(&covered_outdated) {
            write_drop_marker(files, self.table_id, name)?;
        }
        if sync_dir {
            files.sync_dir(&table_dir(self.table_id))?;
        }
        self.retire_dropped_parts(files, &replaced, &covered_outdated);
        Ok(true)
    }

    /**
     * Outdated parts still waiting on disk whose block ranges are covered by `dropped`.
     *
     * Without tombstoning these alongside the covering active part, cleanup of the dropped part
     * (or a restart) would leave the older pre-merge parts uncovered and resurrect dropped rows.
     */
    fn outdated_covered_by(&self, dropped: &[PartName]) -> Vec<PartName> {
        let inner = self.inner();
        inner
            .outdated
            .iter()
            .map(|o| o.entry.name)
            .filter(|name| dropped.iter().any(|d| d.contains(name)))
            .collect()
    }

    fn retire_dropped_parts(
        &self,
        files: &dyn FileStore,
        replaced: &[PartName],
        covered_outdated: &[PartName],
    ) {
        let now = unix_seconds();
        let tx_log = TxCommitLog::of(files);
        let oldest_active = tx_log.oldest_active_snapshot_lsn();
        let ram_guard = oldest_active.map(|_| tx_log.begin_ram_publish());
        let mut inner = self.inner();
        for existing in &mut inner.outdated {
            if covered_outdated.contains(&existing.entry.name) {
                existing.at = NO_LIFETIME;
            }
        }
        let mut active: Vec<Arc<PartEntry>> = Vec::with_capacity(inner.active.len());
        let mut outdated = Vec::with_capacity(replaced.len());
        for part in inner.active.iter() {
            if replaced.contains(&part.name) {
                outdated.push(OutdatedPart {
                    entry: Arc::clone(part),
                    at: NO_LIFETIME,
                });
            } else {
                active.push(Arc::clone(part));
            }
        }
        inner.seed_history_before_publish(oldest_active);
        inner.publish_parts(active);
        inner.outdated.extend(outdated);
        if let Some(guard) = ram_guard {
            let lsn = guard.commit_lsn();
            inner.record_history(lsn, oldest_active);
            guard.publish();
        } else {
            inner.prune_history(None);
        }
        if inner.settle_mutations(now, false) {
            self.mutations_changed.notify_all();
        }
    }

    /**
     * Replace the parts `replaced` of the active list with `added`, keeping block order;
     * those replaced become outdated from now on. Readers take either list whole.
     */
    fn swap(&self, added: Vec<PartEntry>, replaced: &[PartName]) {
        self.swap_with_notify(added, replaced, true);
    }

    fn swap_with_notify(&self, added: Vec<PartEntry>, replaced: &[PartName], notify: bool) -> bool {
        self.swap_inner(None, added, replaced, notify, false)
    }

    fn swap_with_notify_and_history(
        &self,
        files: &dyn FileStore,
        added: Vec<PartEntry>,
        replaced: &[PartName],
        notify: bool,
        is_mutation: bool,
    ) -> bool {
        self.swap_inner(Some(files), added, replaced, notify, is_mutation)
    }

    fn swap_inner(
        &self,
        files: Option<&dyn FileStore>,
        added: Vec<PartEntry>,
        replaced: &[PartName],
        notify: bool,
        is_mutation: bool,
    ) -> bool {
        let now = unix_seconds();
        let tx_log = files.map(TxCommitLog::of);
        let oldest_active = tx_log.as_ref().and_then(|l| l.oldest_active_snapshot_lsn());
        let ram_guard = tx_log
            .as_ref()
            .filter(|_| oldest_active.is_some())
            .map(|log| log.begin_ram_publish());
        let mut inner = self.inner();
        if is_mutation && oldest_active.is_some() {
            for entry in &added {
                let key = (entry.name.min_block, entry.name.max_block, entry.name.level);
                inner
                    .lineage_log
                    .entry(key)
                    .or_default()
                    .push(LineageEvent::FullRewrite {
                        mutation: entry.name.mutation,
                    });
            }
        }
        let mut active: Vec<Arc<PartEntry>> = Vec::with_capacity(inner.active.len() + added.len());
        let mut outdated = Vec::with_capacity(replaced.len());
        for part in inner.active.iter() {
            if replaced.contains(&part.name) {
                outdated.push(OutdatedPart {
                    entry: Arc::clone(part),
                    at: now,
                });
            } else {
                active.push(Arc::clone(part));
            }
        }
        active.extend(added.into_iter().map(Arc::new));
        active.sort_by_key(|a| a.name);
        inner.seed_history_before_publish(oldest_active);
        inner.publish_parts(active);
        inner.outdated.extend(outdated);
        if tx_log.is_some() {
            if let Some(guard) = ram_guard {
                let lsn = guard.commit_lsn();
                inner.record_history(lsn, oldest_active);
                guard.publish();
            } else {
                inner.prune_history(None);
            }
        }
        let settled = inner.settle_mutations(now, false);
        if settled && notify {
            self.mutations_changed.notify_all();
        }
        settled
    }

    /**
     * Take up the mutation `mutation`: it takes the next number of the block counter, its file
     * is written, and it joins the queue, not yet to run. A part published after this has a
     * greater number, so it has no need of the mutation; the commit lock keeps a part that has its
     * number from being published after. `after` is the table with the columns the mutation goes
     * with, which readers and merges see from now on: a statement planned over `before` keeps
     * seeing those columns.
     *
     * # Returns
     *
     * The mutation's number.
     *
     * # Errors
     *
     * `UNKNOWN_TABLE` when the table is gone; `IO_ERROR` from the file store. A row mutation
     * whose file took its name stays queued even if the following directory sync fails.
     * A column mutation waits for its catalog transaction's recovery decision.
     */
    pub fn add_mutation(
        &self,
        files: &dyn FileStore,
        mutation: NewMutation,
        table: &str,
        before: Option<Vec<(String, DataType)>>,
        after: Option<Arc<TableShape>>,
        sync_dir: bool,
    ) -> Result<u64> {
        let _commit = self.commit();
        let mut inner = self.inner();
        self.ensure_loaded(files, &mut inner)?;
        self.check_there(&inner, table)?;
        let version = inner.next_block;
        // A failed write may already have published its intent or file. Never give that
        // number to another mutation while recovery still has to decide its fate.
        inner.next_block += 1;
        let create_time = unix_seconds();
        if let Some((before, after)) = mutation.catalog_version {
            crate::column_intent::write(
                files,
                crate::column_intent::Intent {
                    table_id: self.table_id,
                    mutation: version,
                    before,
                    after,
                },
            )?;
        }
        let sync_error = mutation::write_file(
            files,
            self.table_id,
            version,
            create_time,
            &mutation.commands,
            match &mutation.body {
                MutationBody::Data(program) => &program.current_database,
                MutationBody::Ttl(program) => &program.current_database,
                MutationBody::Columns(_) | MutationBody::Index { .. } => "",
            },
            sync_dir || mutation.catalog_version.is_some(),
            Some(&mutation.body),
        )?;
        // The row mutation's rename already committed it, and an error means the caller
        // cannot reach commit_mutation. Its queue must agree with what a restart reads.
        let committed = sync_error.is_some() && mutation.catalog_version.is_none();
        let before_shape = after.as_ref().and_then(|_| inner.shape.clone());
        inner.mutations.insert(
            version,
            MutationEntry {
                version,
                create_time,
                texts: mutation.commands,
                current_database: match &mutation.body {
                    MutationBody::Data(program) => program.current_database.clone(),
                    MutationBody::Ttl(program) => program.current_database.to_string(),
                    MutationBody::Columns(_) | MutationBody::Index { .. } => String::new(),
                },
                body: mutation.body.into(),
                committed,
                done: false,
                finish_time: 0,
                fail: None,
                before: before.map(Arc::new),
                before_shape,
            },
        );
        if let Some(shape) = after {
            inner.shape = Some(shape);
        }
        inner.rebuild_pending();
        if committed && inner.settle_mutations(unix_seconds(), false) {
            self.mutations_changed.notify_all();
        }
        match sync_error {
            Some(error) => Err(error),
            None => Ok(version),
        }
    }

    /** What mutation `version` goes with is recorded: it may run. */
    pub fn commit_mutation(&self, version: u64) {
        let mut inner = self.inner();
        if let Some(entry) = inner.mutations.get_mut(&version) {
            entry.committed = true;
            entry.before_shape = None;
        }
        if inner.settle_mutations(unix_seconds(), false) {
            self.mutations_changed.notify_all();
        }
    }

    /** Whether the queue remembers `version` as a change of columns. */
    pub fn is_column_mutation(&self, version: u64) -> bool {
        self.inner()
            .mutations
            .get(&version)
            .is_some_and(|entry| matches!(entry.body, Body::Columns(_)))
    }

    /** A catalog writer or startup durably resolved a column mutation's intent. */
    pub fn resolve_column_intent(&self, version: u64, committed: bool) {
        let mut inner = self.inner();
        if committed {
            if let Some(entry) = inner.mutations.get_mut(&version) {
                entry.committed = true;
                entry.before_shape = None;
            }
        } else {
            if let Some(entry) = inner.mutations.remove(&version)
                && let Some(shape) = entry.before_shape
            {
                inner.shape = Some(shape);
            }
        }
        inner.rebuild_pending();
        if inner.settle_mutations(unix_seconds(), false) {
            self.mutations_changed.notify_all();
        }
    }

    /**
     * What mutation `version` goes with was refused: it goes, with its file. No part reached it,
     * since none may before [`commit_mutation`](PartSet::commit_mutation). A file that cannot be
     * removed stays, and a restart runs it: there is nothing more to do with the failure of a
     * failure.
     */
    pub fn discard_mutation(&self, files: &dyn FileStore, version: u64) {
        let mut inner = self.inner();
        if inner.mutations.remove(&version).is_some() {
            let _ = mutation::remove_file(files, self.table_id, version);
            inner.rebuild_pending();
        }
    }

    /**
     * The number of the newest mutation taken up when the table had the columns `columns`: a
     * statement that planned over them sees none from it on; `None` when no mutation remembers
     * them.
     */
    pub fn version_after_columns(&self, columns: &[(String, DataType)]) -> Option<u64> {
        let inner = self.inner();
        inner
            .mutations
            .values()
            .rev()
            .find(|entry| {
                entry
                    .before
                    .as_ref()
                    .is_some_and(|before| before.as_slice() == columns)
            })
            .map(|entry| entry.version)
    }

    /** Whether a mutation is taken up and what it goes with is not yet recorded. */
    pub fn is_altering(&self) -> bool {
        self.inner()
            .mutations
            .values()
            .rev()
            .any(|entry| !entry.committed)
    }

    /**
     * Wait until mutation `version` and those before it are done.
     *
     * # Errors
     *
     * * `UNFINISHED` - one of them failed on a part, or was killed while waiting; it says so as
     *   The engine does, with every failed one it waits for.
     * * `UNKNOWN_TABLE` - the table is gone.
     */
    pub fn wait_mutation(&self, table: &str, version: u64) -> Result<()> {
        let mut inner = self.inner();
        loop {
            self.check_there(&inner, table)?;
            if !inner.mutations.contains_key(&version) {
                return Err(Error::new(
                    ErrorCode::Unfinished,
                    format!("Mutation {} was killed", mutation::file_name(version)),
                ));
            }
            let failed: Vec<(String, &MutationFail)> = inner
                .mutations
                .range(..=version)
                .filter(|(_, entry)| !entry.done)
                .filter_map(|(_, entry)| entry.fail.as_ref().map(|fail| (entry.id(), fail)))
                .collect();
            if let Some((_, fail)) = failed.first() {
                return Err(unfinished(&failed, fail));
            }
            if inner
                .mutations
                .range(..=version)
                .all(|(_, entry)| entry.done)
            {
                return Ok(());
            }
            inner = self
                .mutations_changed
                .wait(inner)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    /**
     * The mutations not done, oldest first.
     *
     * # Errors
     *
     * The errors of loading the table.
     */
    pub fn pending_mutations(
        &self,
        files: &dyn FileStore,
        def: &TableDef,
    ) -> Result<Vec<PendingMutation>> {
        let mut inner = self.inner();
        self.ensure_loaded(files, &mut inner)?;
        Ok(inner
            .mutations
            .values()
            .filter(|entry| !entry.done && entry.committed)
            .map(|entry| PendingMutation {
                on_read: match &entry.body {
                    Body::Data(_) => Some(coordinator_storage::OnReadKind::Data),
                    Body::Columns(commands)
                        if commands.iter().all(|command| {
                            matches!(command, ColumnCommand::DropIndex(_) | ColumnCommand::BuildIndex(_))
                        }) =>
                    {
                        None
                    }
                    Body::Columns(commands) => Some(if commands.iter().any(|command| matches!(command, ColumnCommand::Rename { .. })) {
                        coordinator_storage::OnReadKind::Metadata
                    } else {
                        coordinator_storage::OnReadKind::Column
                    }),
                    _ => None,
                },
                version: entry.version,
                mutation_id: entry.id(),
                renames: matches!(&entry.body, Body::Columns(commands) if commands.iter().any(|c| matches!(c, ColumnCommand::Rename { .. }))),
                touches: match &entry.body {
                    Body::Data(program) => program.touched().into_iter().filter_map(|c| program.def.columns.get(c)).map(|c| c.name.clone()).collect(),
                    // A restart compiled it not yet: it is taken to touch whatever its text names.
                    Body::Uncompiled => def.columns.iter().filter(|c| entry.texts.iter().any(|text| text.contains(&c.name))).map(|c| c.name.clone()).collect(),
                    Body::Ttl(_) => def.columns.iter().map(|column| column.name.clone()).collect(),
                    Body::Columns(_) | Body::Index { .. } | Body::Invalid(_) => Vec::new(),
                },
            })
            .collect())
    }

    /**
     * One row of `system.table_changes` per command of each mutation remembered, by mutation.
     *
     * # Errors
     *
     * The errors of loading the table.
     */
    pub fn mutation_infos(&self, files: &dyn FileStore) -> Result<Vec<MutationInfo>> {
        let mut inner = self.inner();
        self.ensure_loaded(files, &mut inner)?;
        let mut infos = Vec::new();
        for entry in inner.mutations.values().filter(|entry| entry.committed) {
            let parts_to_do: Vec<String> = if entry.done {
                Vec::new()
            } else {
                inner
                    .active
                    .iter()
                    .filter(|p| data_version(p.name) < entry.version)
                    .map(|p| p.name.to_string())
                    .collect()
            };
            let parts_in_progress: Vec<String> = inner
                .mutating
                .iter()
                .filter(|(_, number)| **number == entry.version)
                .map(|(part, _)| part.to_string())
                .collect();
            for text in &entry.texts {
                infos.push(MutationInfo {
                    mutation_id: entry.id(),
                    command: format!("({text})"),
                    create_time: entry.create_time,
                    finish_time: entry.finish_time,
                    version: entry.version,
                    parts_in_progress: parts_in_progress.clone(),
                    parts_to_do: parts_to_do.clone(),
                    postpone_reasons: Vec::new(),
                    is_done: entry.done,
                    latest_failed_part: entry
                        .fail
                        .as_ref()
                        .map_or_else(String::new, |fail| fail.part.clone()),
                    latest_fail_time: entry.fail.as_ref().map_or(0, |fail| fail.time),
                    latest_fail_reason: entry
                        .fail
                        .as_ref()
                        .map_or_else(String::new, |fail| fail.reason.clone()),
                    latest_fail_code: entry
                        .fail
                        .as_ref()
                        .map_or_else(String::new, |fail| fail.code.clone()),
                });
            }
        }
        Ok(infos)
    }

    /**
     * Forget the mutation `id`, with its file: the parts not yet at it never get to it. A task
     * mutating a part for it finds out when it publishes.
     *
     * # Returns
     *
     * Whether the table had it.
     *
     * # Errors
     *
     * The errors of loading the table; `IO_ERROR` when its file cannot be removed, and it stays.
     */
    pub fn kill_mutation(&self, files: &dyn FileStore, id: &str) -> Result<bool> {
        let mut inner = self.inner();
        self.ensure_loaded(files, &mut inner)?;
        let Some(version) = mutation::version_of_file(id).filter(|version| {
            inner
                .mutations
                .get(version)
                .is_some_and(|entry| entry.committed)
        }) else {
            return Ok(false);
        };
        // A completed catalog decision must survive removal of its mutation file, even
        // if the submitting connection failed to finalize the intent's root sync.
        crate::column_intent::finish(files, self.table_id, version)?;
        mutation::remove_file(files, self.table_id, version)?;
        inner.mutations.remove(&version);
        inner.rebuild_pending();
        inner.retries.clear();
        inner.settle_mutations(unix_seconds(), false);
        self.mutations_changed.notify_all();
        Ok(true)
    }

    /**
     * The mutations a restart read from their files that change rows and are not compiled, with
     * the text of their commands.
     *
     * # Errors
     *
     * The errors of loading the table.
     */
    pub fn uncompiled_mutations(
        &self,
        files: &dyn FileStore,
    ) -> Result<Vec<coordinator_storage::UncompiledMutation>> {
        let mut inner = self.inner();
        self.ensure_loaded(files, &mut inner)?;
        Ok(inner
            .mutations
            .values()
            .filter(|entry| !entry.done && matches!(entry.body, Body::Uncompiled))
            .map(|entry| coordinator_storage::UncompiledMutation {
                version: entry.version,
                commands: entry.texts.clone(),
                current_database: entry.current_database.clone(),
            })
            .collect())
    }

    /** What compiling mutation `version` gave. */
    pub fn install_mutation(&self, version: u64, body: Result<MutationBody>) {
        if let Some(entry) = self.inner().mutations.get_mut(&version) {
            entry.body = match body {
                Ok(body) => body.into(),
                Err(e) => Body::Invalid(e),
            };
        }
    }

    /**
     * What each part not taken by `claimed` has to do next: the oldest mutation above its data
     * version, once it may try. A mutation that failed on a part keeps those after it from the
     * part; other parts go on. A mutation that cannot compile fails on the part here.
     */
    pub fn runnable_mutations(
        &self,
        files: &dyn FileStore,
        claimed: impl Fn(PartName) -> bool,
        limit: usize,
    ) -> Result<Vec<RunnableMutation>> {
        let mut inner = self.inner();
        self.ensure_loaded(files, &mut inner)?;
        let Some(shape) = inner.shape.clone() else {
            return Ok(Vec::new());
        };
        let now = unix_seconds();
        let mut runnable = Vec::new();
        let mut failed: Vec<(PartName, u64, Error)> = Vec::new();
        for part in inner.active.iter() {
            if runnable.len() >= limit {
                break;
            }
            let version = data_version(part.name);
            let Some((&number, entry)) = inner
                .mutations
                .range(version + 1..)
                .find(|(_, entry)| !entry.done)
            else {
                continue;
            };
            if !entry.committed || claimed(part.name) || inner.mutating.contains_key(&part.name) {
                continue;
            }
            if inner
                .retries
                .get(&part.name)
                .is_some_and(|retry| retry.at > now)
            {
                continue;
            }
            let body = match &entry.body {
                Body::Index { id, materialize } => MutationBody::Index {
                    id: *id,
                    materialize: *materialize,
                },
                Body::Columns(commands) => MutationBody::Columns(commands.clone()),
                Body::Data(program) => MutationBody::Data(Arc::clone(program)),
                Body::Ttl(program) => MutationBody::Ttl(Arc::clone(program)),
                Body::Uncompiled => continue,
                Body::Invalid(e) => {
                    failed.push((part.name, number, e.clone()));
                    continue;
                }
            };
            runnable.push(RunnableMutation {
                part: Arc::clone(part),
                _lease: PartLease::new(part),
                version: number,
                body,
                pending: Arc::clone(&inner.pending),
                shape: Arc::clone(&shape),
            });
        }
        drop(inner);
        for (part, number, error) in failed {
            self.mutation_failed(part, number, &error);
        }
        Ok(runnable)
    }

    /** Whether a mutation of this table has a part still to reach. */
    fn has_undone(inner: &Inner) -> bool {
        inner
            .mutations
            .values()
            .any(|entry| !entry.done && entry.committed)
    }

    /** A task starts mutating `part` for mutation `version`, for `system.table_changes`. */
    pub fn mutation_started(&self, part: PartName, version: u64) {
        self.inner().mutating.insert(part, version);
    }

    /** The task mutating `part` ended, however it ended. */
    pub fn mutation_ended(&self, part: PartName) {
        self.inner().mutating.remove(&part);
    }

    /**
     * Mutation `version` failed on `part`. Every mutation the part has yet to reach shows the
     * failure, and whoever waits for one hears of it. The part tries again later, each wait twice
     * the last.
     *
     * Reports from a mutation that was already killed or settled (or for a part that is no longer
     * active) are ignored so an in-flight retry cannot poison later mutations.
     */
    pub fn mutation_failed(&self, part: PartName, version: u64, error: &Error) {
        let now = unix_seconds();
        let mut inner = self.inner();
        if !inner
            .mutations
            .get(&version)
            .is_some_and(|entry| !entry.done)
            || !inner.active.iter().any(|p| p.name == part)
        {
            return;
        }
        let fail = MutationFail {
            part: part.to_string(),
            time: now,
            reason: error.to_string(),
            code: error.error_code().name().to_string(),
        };
        for entry in inner
            .mutations
            .values_mut()
            .filter(|entry| !entry.done && entry.version >= version)
        {
            entry.fail = Some(fail.clone());
        }
        let wait = inner
            .retries
            .get(&part)
            .map_or(MUTATION_RETRY_DELAY, |retry| {
                (retry.wait * 2).min(MAX_MUTATION_RETRY_DELAY)
            });
        inner.retries.insert(
            part,
            Retry {
                wait,
                at: now + wait,
            },
        );
        self.mutations_changed.notify_all();
    }

    /** `part` got past a mutation: what failed on it is forgotten, as is waiting to try again. */
    fn mutation_succeeded(&self, part: PartName) {
        let name = part.to_string();
        let mut inner = self.inner();
        inner.retries.remove(&part);
        for entry in inner.mutations.values_mut() {
            if entry.fail.as_ref().is_some_and(|fail| fail.part == name) {
                entry.fail = None;
            }
        }
    }

    /** The numbers of the mutations each active part is at, in the list's order. */
    pub fn current_mutations(&self, parts: &[Arc<PartEntry>]) -> Vec<u64> {
        let inner = self.inner();
        parts
            .iter()
            .map(|part| inner.current_mutation(part.name))
            .collect()
    }

    /**
     * Forget all but the latest `keep` done mutations, with their files.
     *
     * # Errors
     *
     * `IO_ERROR`, the first of them, from removing a file; the mutation goes from the queue all
     * the same, and a restart finds it done again.
     */
    fn trim_mutations(&self, files: &dyn FileStore, keep: u64) -> Result<()> {
        let excess: Vec<u64> = {
            let mut inner = self.inner();
            let done: Vec<u64> = inner
                .mutations
                .values()
                .filter(|entry| entry.done)
                .map(|entry| entry.version)
                .collect();
            let excess = done[..done.len().saturating_sub(keep as usize)].to_vec();
            for version in &excess {
                inner.mutations.remove(version);
            }
            excess
        };
        let mut first_error = None;
        for version in excess {
            if let Err(e) = crate::column_intent::finish(files, self.table_id, version)
                .and_then(|()| mutation::remove_file(files, self.table_id, version))
            {
                first_error.get_or_insert(e);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /**
     * Claim the table's cleanup for one task, if outdated parts are waiting or an empty
     * part may be removable and no such task is queued.
     *
     * # Returns
     *
     * Whether the caller makes the task.
     */
    pub fn claim_cleanup(&self) -> bool {
        let mut inner = self.inner();
        let keep = inner
            .shape
            .as_ref()
            .map_or(Settings::default().mutation_history_size, |shape| {
                shape.settings.mutation_history_size
            });
        let wanted = !inner.gone
            && inner.loaded
            && (!inner.outdated.is_empty()
                || inner.active.iter().any(|p| p.rows == 0)
                || inner.mutations.values().filter(|entry| entry.done).count() as u64 > keep);
        if wanted && !inner.cleanup_scheduled {
            inner.cleanup_scheduled = true;
            return true;
        }
        false
    }

    /** The cleanup task of the table ended. */
    pub fn release_cleanup(&self) {
        self.inner().cleanup_scheduled = false;
    }

    /**
     * Claim another look at the table's merge selection for one task, if it has parts a merge
     * could take and no such task is queued.
     *
     * # Returns
     *
     * Whether the caller makes the task.
     */
    pub fn claim_selection(&self) -> bool {
        let mut inner = self.inner();
        // Parts may wait for a mutation or a lifecycle deadline, however few they are.
        let has_ttl = inner.shape.as_ref().is_some_and(|shape| {
            shape.def.storage.clause.as_ref().is_some_and(|clause| {
                !clause.ttl.is_empty()
                    || shape.def.columns.iter().any(|column| column.ttl.is_some())
            })
        });
        let wanted = !inner.gone
            && inner.loaded
            && (inner.active.len() >= 2
                || (has_ttl && !inner.active.is_empty())
                || PartSet::has_undone(&inner));
        if wanted && !inner.selection_scheduled {
            inner.selection_scheduled = true;
            return true;
        }
        false
    }

    /** The look at the table's merge selection ended. */
    pub fn release_selection(&self) {
        self.inner().selection_scheduled = false;
    }

    /**
     * Remove the outdated parts whose `lifetime` has passed and that nothing else holds, then
     * make outdated the empty parts that no longer cover anything and remove those nothing
     * holds, the engine's `clearOldPartsFromFilesystem` and `clearEmptyParts`. An empty part is
     * what a merge of parts of no surviving row leaves, and it goes last: until every part it
     * covers is removed, the next load would bring those back.
     *
     * # Returns
     *
     * How long until a part may be removable, or `None` when no part waits.
     *
     * # Errors
     *
     * `IO_ERROR` when a part cannot be removed; a part that keeps its name stays listed, and
     * the next cleanup tries again.
     */
    pub fn cleanup(
        &self,
        files: &dyn FileStore,
        lifetime: u64,
        to: PublishTo<'_>,
    ) -> Result<Option<Duration>> {
        let now = unix_seconds();
        let keep = self
            .inner()
            .shape
            .as_ref()
            .map_or(Settings::default().mutation_history_size, |shape| {
                shape.settings.mutation_history_size
            });
        self.trim_mutations(files, keep)?;
        self.remove_outdated(files, lifetime, now, to)?;
        if self.retire_empty_parts() {
            self.remove_outdated(files, lifetime, now, to)?;
        }
        let inner = self.inner();
        Ok(inner
            .outdated
            .iter()
            .map(|p| {
                let due = if p.at == NO_LIFETIME {
                    now
                } else {
                    p.at.saturating_add(lifetime)
                };
                if due > now {
                    Duration::from_secs(due - now)
                } else {
                    HELD_RETRY
                }
            })
            .min())
    }

    /**
     * Remove the outdated parts that are due and that nothing but the list holds. They leave the
     * list under the lock that hands it out, so no reader takes one any more. Each is first
     * renamed to `tmp_delete_<name>`, which is atomic with `delete_tmp_`: a
     * crash in the middle of removing its files leaves a directory the next load removes, not
     * a part with some of its files, which it would take for a broken one.
     *
     * # Errors
     *
     * `IO_ERROR`, the first of them, after going through all the parts: one that could not be
     * renamed is back in the list, one whose removal failed goes at the next load.
     */
    fn remove_outdated(
        &self,
        files: &dyn FileStore,
        lifetime: u64,
        now: u64,
        to: PublishTo<'_>,
    ) -> Result<()> {
        let due = {
            let mut inner = self.inner();
            if inner.gone {
                return Ok(());
            }
            let (due, kept): (Vec<OutdatedPart>, Vec<OutdatedPart>) =
                std::mem::take(&mut inner.outdated)
                    .into_iter()
                    .partition(|p| {
                        let lapsed = p.at == NO_LIFETIME || now.saturating_sub(p.at) >= lifetime;
                        // A disk move can replace the metadata entry while preserving the same
                        // physical part. Both revisions share its reference counter.
                        lapsed
                            && Arc::strong_count(&p.entry) == 1
                            && Arc::strong_count(&p.entry.references) == 1
                    });
            inner.outdated = kept;
            due
        };
        let cache = files.caches().get::<PartCache>();
        let id = self.table_id;
        let mut first_error = None;
        for part in due {
            let name = part.entry.name;
            let doomed = part_dir(id, &name.tmp_delete());
            if let Err(e) = files.rename_dir(&part_dir(id, &name.to_string()), &doomed) {
                self.inner().outdated.push(part);
                first_error.get_or_insert(e);
                continue;
            }
            cache.evict(id, name);
            to.notify(Point::PartRemoving);
            if let Err(e) = files.remove_dir(&doomed) {
                first_error.get_or_insert(e);
            }
            let marker = drop_marker_path(id, &name);
            if files.exists(&marker).unwrap_or(false) {
                let _ = files.remove_file(&marker);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /**
     * Make outdated, at [`NO_LIFETIME`], the empty active parts that cover no outdated part. The
     * readers that hold them are counted as for any outdated part.
     *
     * # Returns
     *
     * Whether any was.
     */
    fn retire_empty_parts(&self) -> bool {
        let mut inner = self.inner();
        let (retired, active): (Vec<Arc<PartEntry>>, Vec<Arc<PartEntry>>) =
            inner.active.iter().cloned().partition(|p| {
                p.rows == 0
                    && !inner
                        .outdated
                        .iter()
                        .any(|o| p.name.contains(&o.entry.name))
            });
        if retired.is_empty() {
            return false;
        }
        inner.publish_parts(active);
        inner
            .outdated
            .extend(retired.into_iter().map(|entry| OutdatedPart {
                entry,
                at: NO_LIFETIME,
            }));
        // Retiring an empty input can finish a committed mutation without a worker
        // publishing a replacement. Settle under the active-list lock and wake waiters.
        if inner.settle_mutations(unix_seconds(), false) {
            self.mutations_changed.notify_all();
        }
        true
    }
}

/**
 * The error a statement that waited for mutations gets when `failed` of them failed; `fail` is the first of them, whose failure it shows.
 */
fn unfinished(failed: &[(String, &MutationFail)], fail: &MutationFail) -> Error {
    let ids: Vec<&str> = failed.iter().map(|(id, _)| id.as_str()).collect();
    let (word, ids) = if ids.len() > 1 {
        ("mutations", ids.join(", "))
    } else {
        ("mutation", ids.join(""))
    };
    Error::new(
        ErrorCode::Unfinished,
        format!(
            "Exception happened during execution of {word} '{ids}' with part '{}' reason: '{}'. This error maybe retryable or not. \
             In case of unretryable error, mutation can be killed with KILL MUTATION query",
            fail.part, fail.reason
        ),
    )
}

/**
 * The [`PartSet`]s of a database's tables, by table id, one per database in the process
 * (`files.caches().get::<PartSets>()`).
 *
 * # Examples
 *
 * ```ignore
 * let set = files.caches().get::<PartSets>().get(7);
 * let parts = set.active(&*files)?;
 * ```
 */
#[derive(Default)]
pub struct PartSets {
    tables: Mutex<HashMap<u128, Arc<PartSet>>>,
}

impl PartSets {
    /** The tables, locked. Each change is one step, so a poisoned lock is taken over. */
    fn tables(&self) -> MutexGuard<'_, HashMap<u128, Arc<PartSet>>> {
        self.tables.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /** The set of table `table_id`, made at the first use. */
    pub fn get(&self, table_id: u128) -> Arc<PartSet> {
        Arc::clone(
            self.tables()
                .entry(table_id)
                .or_insert_with(|| Arc::new(PartSet::new(table_id))),
        )
    }

    /**
     * The table `table_id` is gone: its `DROP TABLE` committed, or its `CREATE TABLE` rolled
     * back and its id may be given out again. A running statement or task finds out when it
     * publishes.
     */
    pub fn retire(self: &Arc<Self>, table_id: u128, pins: &coordinator_snapshot::SnapshotPins) {
        let Some(set) = self.tables().get(&table_id).cloned() else {
            return;
        };
        {
            // A publisher holding the commit lock finishes before the drop returns.
            let _commit = set.commit();
            set.inner().gone = true;
        }
        set.mutations_changed.notify_all();
        let sets = Arc::clone(self);
        pins.retire_after_readers(move || {
            let mut tables = sets.tables();
            if tables
                .get(&table_id)
                .is_some_and(|current| Arc::ptr_eq(current, &set))
            {
                tables.remove(&table_id);
            }
        });
    }
}

/** What the directory of a table says. */
struct Loaded {
    active: Vec<Arc<PartEntry>>,
    outdated: Vec<OutdatedPart>,
    next_block: u64,
    mutations: BTreeMap<u64, MutationEntry>,
}

/**
 * Read the directory of table `table_id`: the parts, and which of them are active (see the
 * [module documentation](self#loading)).
 *
 * # Errors
 *
 * * `IO_ERROR` - from the file store, for a part's files too: that says nothing of the part.
 * * `FORMAT_ERROR` - two parts intersect and neither covers the other.
 * * `TOO_MANY_UNEXPECTED_DATA_PARTS` - more broken parts than `settings` take for a crash's;
 *   none was moved.
 */
fn load(files: &dyn FileStore, table_id: u128, settings: &Settings) -> Result<Loaded> {
    let dir = table_dir(table_id);
    crate::insert_intent::recover(files, table_id)?;
    let mut parts: Vec<PartEntry> = Vec::new();
    let mut broken: Vec<PartName> = Vec::new();
    let mut broken_bytes = 0u64;
    let mut next_block = FIRST_BLOCK;
    let mut mutations = BTreeMap::new();
    if files.exists(&dir)? {
        let entries = files.list(&dir)?;
        // First sweep crash-safe `.drop_part_<part_name>` tombstones left by DROP/DETACH PARTITION.
        let mut tombstones = std::collections::HashSet::new();
        let mut dropped_parts: Vec<PartName> = Vec::new();
        for entry in &entries {
            if let Some(dropped_name) = entry.strip_prefix(DROP_MARKER_PREFIX) {
                let marker_path = part_dir(table_id, entry);
                if files.is_dir(&marker_path)? {
                    continue;
                }
                let victim_path = part_dir(table_id, dropped_name);
                if files.exists(&victim_path)? {
                    if files.is_dir(&victim_path)? {
                        files.remove_dir(&victim_path)?;
                    } else {
                        files.remove_file(&victim_path)?;
                    }
                }
                if let Some(parsed) = PartName::from_dir(dropped_name) {
                    next_block = next_block
                        .max(parsed.max_block.saturating_add(1))
                        .max(parsed.mutation.saturating_add(1));
                    dropped_parts.push(parsed);
                }
                if files.exists(&marker_path)? {
                    files.remove_file(&marker_path)?;
                }
                tombstones.insert(dropped_name.to_owned());
            }
        }
        for entry in entries {
            if entry.starts_with(DROP_MARKER_PREFIX) || tombstones.contains(&entry) {
                continue;
            }
            let path = part_dir(table_id, &entry);
            if entry.starts_with("tmp_") {
                if files.is_dir(&path)? {
                    files.remove_dir(&path)?
                } else {
                    files.remove_file(&path)?
                }
                continue;
            }
            if let Some(version) = mutation::version_of_file(&entry) {
                next_block = next_block.max(version.saturating_add(1));
                mutations.insert(
                    version,
                    mutation::read_file(files, table_id, version, &entry)?,
                );
                continue;
            }
            let Some(name) = PartName::from_dir(&entry) else {
                continue;
            };
            if dropped_parts.iter().any(|dropped| dropped.contains(&name)) {
                if files.exists(&path)? {
                    if files.is_dir(&path)? {
                        files.remove_dir(&path)?;
                    } else {
                        files.remove_file(&path)?;
                    }
                }
                next_block = next_block
                    .max(name.max_block.saturating_add(1))
                    .max(name.mutation.saturating_add(1));
                continue;
            }
            if crate::tx_intent::is_in_doubt_part(files, table_id, name) {
                next_block = next_block
                    .max(name.max_block.saturating_add(1))
                    .max(name.mutation.saturating_add(1));
                continue;
            }
            next_block = next_block
                .max(name.max_block.saturating_add(1))
                .max(name.mutation.saturating_add(1));
            match read_part(files, &path, name) {
                Ok(part) => parts.push(part),
                Err(e) if is_damage(&e) => {
                    broken.push(name);
                    broken_bytes = broken_bytes.saturating_add(files_length(files, &path));
                }
                Err(e) => return Err(e),
            }
        }
    }
    if broken.len() as u64 > settings.max_broken_parts
        || broken_bytes > settings.max_broken_parts_bytes
    {
        return Err(Error::new(
            ErrorCode::TooManyUnexpectedDataParts,
            format!(
                "table {table_id} has {} broken parts of {broken_bytes} bytes, more than its settings max_broken_parts \
                 ({}) and max_broken_parts_bytes ({}) allow; none was moved",
                broken.len(),
                settings.max_broken_parts,
                settings.max_broken_parts_bytes
            ),
        ));
    }
    for name in broken {
        detach_broken(files, table_id, name)?;
    }
    parts.sort_by_key(|p| p.name.cover_order());
    let mut active: Vec<Arc<PartEntry>> = Vec::new();
    let mut outdated = Vec::new();
    for part in parts {
        let part = Arc::new(part);
        match active.last() {
            Some(cover) if cover.name.contains(&part.name) => {
                let at = part.modified;
                outdated.push(OutdatedPart { entry: part, at });
            }
            Some(previous)
                if previous.name.partition == part.name.partition
                    && part.name.min_block <= previous.name.max_block =>
            {
                return Err(Error::format(format!(
                    "part {} of table {table_id} intersects part {} and neither covers the other",
                    part.name, previous.name
                )));
            }
            _ => active.push(part),
        }
    }
    Ok(Loaded {
        active,
        outdated,
        next_block,
        mutations,
    })
}

/**
 * The entry of the part `name` in directory `dir`, when its `meta` file reads and its files
 * are as long as it says.
 *
 * # Errors
 *
 * The file store's and `meta`'s errors; `FORMAT_ERROR` for a file that is missing or of another
 * length. [`is_damage`] tells which of them say the part is broken.
 */
pub(crate) fn validate_part_dir(
    files: &dyn FileStore,
    dir: &str,
    name: PartName,
) -> Result<PartEntry> {
    read_part(files, dir, name)
}

fn read_part(files: &dyn FileStore, dir: &str, name: PartName) -> Result<PartEntry> {
    let length = |file: String| -> Result<u64> {
        let path = format!("{dir}/{file}");
        if !files.exists(&path)? {
            return Err(Error::format(format!("file {path} of a part is missing")));
        }
        files.open(&path)?.len()
    };
    length(META_FILE.to_string())?;
    let (meta, meta_len) = PartMeta::read_sized(files, dir)?;
    let mut bytes = length(PRIMARY_FILE.to_string())?;
    let mut expect = |file: String, recorded: u64| -> Result<()> {
        let found = length(file.clone())?;
        if found != recorded {
            return Err(Error::format(format!(
                "file {dir}/{file} is {found} bytes long, its part's meta says {recorded}"
            )));
        }
        bytes += found;
        Ok(())
    };
    for column in &meta.columns {
        if column.expired {
            if column.marks_bytes != 0 || !column.streams.is_empty() {
                return Err(Error::format(format!(
                    "expired column {} of part {dir} still has files",
                    column.name
                )));
            }
            continue;
        }
        expect(marks_file(&column.name), column.marks_bytes)?;
        for stream in &column.streams {
            expect(stream_file(&column.name, &stream.path), stream.bytes)?;
            if stream.dict_bytes > 0 {
                expect(dict_file(&column.name, &stream.path), stream.dict_bytes)?;
            }
        }
    }
    for index in &meta.indexes {
        let (data, marks) = crate::part::skipping::file_names(index.id);
        expect(data, index.bytes)?;
        expect(marks, index.marks_bytes)?;
    }
    if meta.patch_bytes > 0 {
        expect(PATCH_FILE.to_string(), meta.patch_bytes)?;
    }
    if meta.deleted > 0 {
        bytes += length(MASK_FILE.to_string())?;
    }
    if bytes != meta.bytes {
        return Err(Error::format(format!(
            "the files of part {dir} are {bytes} bytes long, its meta says {}",
            meta.bytes
        )));
    }
    let mut entry = PartEntry::of_meta(name, meta, meta_len);
    entry.ttl.disk = files.disk_of(dir)?;
    Ok(entry)
}

/**
 * Whether `error`, from [`read_part`], says that a file of the part is damaged, and not that the
 * file store could not tell: the engine rethrows the errors it may retry the same way.
 */
fn is_damage(error: &Error) -> bool {
    matches!(
        error.error_code(),
        ErrorCode::FormatError | ErrorCode::ChecksumDoesntMatch | ErrorCode::CannotDecompress
    )
}

/** The length of the files in directory `dir`, of those whose length can be told. */
fn files_length(files: &dyn FileStore, dir: &str) -> u64 {
    let length = |file: String| {
        files
            .open(&format!("{dir}/{file}"))
            .and_then(|f| f.len())
            .unwrap_or(0)
    };
    files
        .list(dir)
        .unwrap_or_default()
        .into_iter()
        .map(length)
        .sum()
}

/**
 * Move the unreadable part `name` to `detached/broken-on-start_<name>` (`_try<N>` for a name
 * already taken): it is not lost, and it stays out of the table.
 *
 * # Errors
 *
 * `IO_ERROR` from the file store.
 */
fn detach_broken(files: &dyn FileStore, table_id: u128, name: PartName) -> Result<()> {
    let detached = part_dir(table_id, DETACHED);
    files.create_dir(&detached)?;
    let base = format!("{detached}/broken-on-start_{name}");
    let mut to = base.clone();
    let mut attempt = 0;
    while files.exists(&to)? {
        attempt += 1;
        to = format!("{base}_try{attempt}");
    }
    files.rename_dir(&part_dir(table_id, &name.to_string()), &to)
}

/** Write an empty crash-safe tombstone file `drop_<part_name>` so crash recovery drops `name`. */
fn write_drop_marker(files: &dyn FileStore, table_id: u128, name: &PartName) -> Result<()> {
    let path = drop_marker_path(table_id, name);
    if !files.exists(&path)? {
        let _ = files.create(&path)?;
    }
    Ok(())
}

/** Recursively hard-link every file of part directory `src` into `dst` (same disk, zero copy). */
fn copy_part_dir_hardlink(files: &dyn FileStore, src: &str, dst: &str) -> Result<()> {
    let disk = files.disk_of(src)?;
    files.place_on_disk(&disk, dst)?;
    files.create_dir(dst)?;
    for entry in files.list(src)? {
        let from = format!("{src}/{entry}");
        let to = format!("{dst}/{entry}");
        if files.is_dir(&from)? {
            copy_part_dir_hardlink(files, &from, &to)?;
        } else {
            files.hard_link(&from, &to)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::part::meta::ColumnMeta;
    use crate::testfiles::LoggedFiles;
    use coordinator_files::MemFiles;
    use coordinator_types::DataType;

    /** Make part `name` with a readable `meta` file and no column. */
    fn make_part(files: &MemFiles, id: u128, name: PartName, rows: u64) {
        let dir = part_dir(id, &name.to_string());
        files.create_dir(&dir).unwrap();
        write_part_files(files, &dir, rows);
    }

    /** Write in `dir` the files of a part of `rows` rows and no column. */
    fn write_part_files(files: &MemFiles, dir: &str, rows: u64) {
        files.create(&format!("{dir}/{PRIMARY_FILE}")).unwrap();
        let meta = PartMeta {
            rows,
            key_stats: Default::default(),
            granularity: 8192,
            granule_ends: None,
            granules: u64::from(rows > 0),
            deleted: 0,
            bytes: 0,
            modified: 100,
            patch_bytes: 0,
            indexes: Vec::new(),
            key_columns: Vec::new(),
            primary_len: 0,
            primary_bytes: 0,
            primary_pages: Vec::new(),
            columns: Vec::new(),
            ttl: Default::default(),
            partition: Default::default(),
            min_key: Vec::new(),
            max_key: Vec::new(),
        };
        meta.write(files, dir, false).unwrap();
    }

    /** A definition with no column of its own: only what the queue reads of it is its name. */
    fn table_def() -> TableDef {
        let sql = "CREATE TABLE t(k Int64)";
        let coordinator_sql::Statement::CreateTable(stmt) =
            &coordinator_sql::parse(sql).unwrap().statements[0]
        else {
            unreachable!()
        };
        let mut def = coordinator_catalog::table_def_from_ast(stmt, None).unwrap();
        def.storage.table_id = 7;
        def.storage.metadata_revision = 5;
        def
    }

    fn name(min: u64, max: u64, level: u32, mutation: u64) -> PartName {
        PartName {
            partition: crate::partition::PartitionId::ALL,
            min_block: min,
            max_block: max,
            level,
            mutation,
        }
    }

    fn active_names(set: &PartSet, files: &MemFiles) -> Vec<PartName> {
        active_names_of(set, files)
    }

    fn active_names_of(set: &PartSet, files: &dyn FileStore) -> Vec<PartName> {
        set.active(files).unwrap().iter().map(|p| p.name).collect()
    }

    #[test]
    fn reference_counts_track_only_long_lived_leases() {
        let files = MemFiles::new();
        make_part(&files, 7, name(1, 1, 0, 0), 1);
        let set = PartSet::new(7);
        assert_eq!(set.active(&files).unwrap()[0].reference_count(), 2);
        let reader = set.active(&files).unwrap();
        assert_eq!(reader[0].reference_count(), 2);
        let cloned = reader.clone();
        assert_eq!(reader[0].reference_count(), 3);
        drop(cloned);
        assert_eq!(reader[0].reference_count(), 2);
        let listed = set.listing(&files).unwrap();
        assert_eq!(listed.0[0].reference_count(), 2);
        drop(reader);
        assert_eq!(listed.0[0].reference_count(), 1);
        drop(listed);
        assert_eq!(set.listing(&files).unwrap().0[0].reference_count(), 1);
    }

    #[test]
    fn a_table_never_written_has_no_parts() {
        let files = MemFiles::new();
        let set = PartSet::new(7);
        assert!(set.active(&files).unwrap().is_empty());
        assert_eq!(set.inner().next_block, FIRST_BLOCK);
    }

    #[test]
    fn covered_parts_are_outdated_and_leftovers_go() {
        let files = MemFiles::new();
        for part in [
            name(1, 1, 0, 0),
            name(2, 2, 0, 0),
            name(1, 2, 1, 0),
            name(3, 3, 0, 0),
            name(3, 3, 0, 9),
            name(4, 4, 0, 0),
        ] {
            make_part(&files, 7, part, 1);
        }
        files
            .create_dir("store/000/00000000-0000-0000-0000-000000000007/tmp_insert_all_5_5_0")
            .unwrap();
        files
            .create_dir("store/000/00000000-0000-0000-0000-000000000007/detached")
            .unwrap();
        files
            .create_dir("store/000/00000000-0000-0000-0000-000000000007/unknown")
            .unwrap();
        let set = PartSet::new(7);
        assert_eq!(
            active_names(&set, &files),
            [name(1, 2, 1, 0), name(3, 3, 0, 9), name(4, 4, 0, 0)]
        );
        let outdated: Vec<PartName> = set
            .listing(&files)
            .unwrap()
            .1
            .iter()
            .map(|p| p.entry.name)
            .collect();
        assert_eq!(
            outdated,
            [name(1, 1, 0, 0), name(2, 2, 0, 0), name(3, 3, 0, 0)]
        );
        assert!(
            !files
                .exists("store/000/00000000-0000-0000-0000-000000000007/tmp_insert_all_5_5_0")
                .unwrap()
        );
        assert!(
            files
                .exists("store/000/00000000-0000-0000-0000-000000000007/unknown")
                .unwrap(),
            "what is not ours stays"
        );
        assert_eq!(
            set.inner().next_block,
            10,
            "past the greatest number any directory has"
        );
    }

    #[test]
    fn a_broken_part_is_detached_and_what_it_covered_comes_back() {
        let files = MemFiles::new();
        make_part(&files, 7, name(1, 1, 0, 0), 1);
        make_part(&files, 7, name(2, 2, 0, 0), 1);
        files
            .create_dir("store/000/00000000-0000-0000-0000-000000000007/all_1_2_1")
            .unwrap();
        files
            .create("store/000/00000000-0000-0000-0000-000000000007/all_1_2_1/meta")
            .unwrap();
        files
            .create_dir(
                "store/000/00000000-0000-0000-0000-000000000007/detached/broken-on-start_all_1_2_1",
            )
            .unwrap();
        let set = PartSet::new(7);
        assert_eq!(
            active_names(&set, &files),
            [name(1, 1, 0, 0), name(2, 2, 0, 0)]
        );
        assert!(files.exists("store/000/00000000-0000-0000-0000-000000000007/detached/broken-on-start_all_1_2_1_try1/meta").unwrap());
    }

    /** Make part `name` with one column whose marks file `meta` says is `marks` bytes long. */
    fn make_part_with_column(files: &MemFiles, name: PartName, marks: u64) {
        let dir = part_dir(7, &name.to_string());
        files.create_dir(&dir).unwrap();
        files.create(&format!("{dir}/{PRIMARY_FILE}")).unwrap();
        files
            .create(&format!("{dir}/{}", marks_file("k")))
            .unwrap()
            .write_all_at(&[0; 8], 0)
            .unwrap();
        let column = ColumnMeta {
            name: "k".into(),
            ty: DataType::Int64,
            expired: false,
            marks_bytes: marks,
            bounds: None,
            bound_rows: None,
            string_cycle: Vec::new(),
            string_marks: Vec::new(),
            streams: Vec::new(),
        };
        let meta = PartMeta {
            rows: 1,
            key_stats: Default::default(),
            granularity: 8192,
            granule_ends: None,
            granules: 1,
            deleted: 0,
            bytes: marks,
            modified: 100,
            patch_bytes: 0,
            indexes: Vec::new(),
            key_columns: Vec::new(),
            primary_len: 0,
            primary_bytes: 0,
            primary_pages: Vec::new(),
            columns: vec![column],
            ttl: Default::default(),
            partition: Default::default(),
            min_key: Vec::new(),
            max_key: Vec::new(),
        };
        meta.write(files, &dir, false).unwrap();
    }

    #[test]
    fn a_part_whose_file_is_not_as_long_as_its_meta_says_is_broken() {
        for (part, recorded) in [(name(1, 1, 0, 0), 16), (name(2, 2, 0, 0), 4)] {
            let files = MemFiles::new();
            make_part_with_column(&files, part, recorded);
            let set = PartSet::new(7);
            assert!(set.active(&files).unwrap().is_empty(), "{recorded}");
            assert!(files.exists(&format!("store/000/00000000-0000-0000-0000-000000000007/detached/broken-on-start_{part}")).unwrap(), "{recorded}");
        }
        let files = MemFiles::new();
        make_part_with_column(&files, name(1, 1, 0, 0), 8);
        assert_eq!(
            active_names(&PartSet::new(7), &files),
            [name(1, 1, 0, 0)],
            "as long as it says"
        );
    }

    #[test]
    fn a_part_missing_a_file_is_broken() {
        for file in ["meta", "primary.idx", "k.mrk"] {
            let files = MemFiles::new();
            make_part_with_column(&files, name(1, 1, 0, 0), 8);
            files
                .remove_file(&format!(
                    "store/000/00000000-0000-0000-0000-000000000007/all_1_1_0/{file}"
                ))
                .unwrap();
            let set = PartSet::new(7);
            assert!(set.active(&files).unwrap().is_empty(), "{file}");
            assert!(files.exists("store/000/00000000-0000-0000-0000-000000000007/detached/broken-on-start_all_1_1_0").unwrap(), "{file}");
        }
    }

    /** An error of the store says nothing of the part: it stays, and the next load finds it. */
    #[test]
    fn a_failed_read_at_load_detaches_nothing() {
        for fault in [
            "open store/000/00000000-0000-0000-0000-000000000007/all_1_1_0/meta",
            "open store/000/00000000-0000-0000-0000-000000000007/all_1_1_0/primary.idx",
            "open store/000/00000000-0000-0000-0000-000000000007/all_1_1_0/k.mrk",
        ] {
            let files = LoggedFiles::default();
            make_part_with_column(&files.inner, name(1, 1, 0, 0), 8);
            files.fail(fault);
            let set = PartSet::new(7);
            assert_eq!(
                set.active(&files).unwrap_err().error_code(),
                ErrorCode::IoError,
                "{fault}"
            );
            assert!(
                files
                    .inner
                    .exists("store/000/00000000-0000-0000-0000-000000000007/all_1_1_0/meta")
                    .unwrap(),
                "{fault}"
            );
            assert!(
                !files
                    .inner
                    .exists("store/000/00000000-0000-0000-0000-000000000007/detached")
                    .unwrap(),
                "{fault}"
            );
            files.heal();
            assert_eq!(active_names_of(&set, &files), [name(1, 1, 0, 0)], "{fault}");
        }
    }

    #[test]
    fn too_many_broken_parts_move_nothing() {
        let files = MemFiles::new();
        for block in 1..=3 {
            make_part(&files, 7, name(block, block, 0, 0), 1);
            files
                .remove_file(&format!(
                    "store/000/00000000-0000-0000-0000-000000000007/all_{block}_{block}_0/meta"
                ))
                .unwrap();
        }
        let refused = |settings: Settings| {
            let err = load(&files, 7, &settings).map(|_| ()).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::TooManyUnexpectedDataParts);
            assert!(
                files
                    .exists("store/000/00000000-0000-0000-0000-000000000007/all_1_1_0")
                    .unwrap()
                    && !files
                        .exists("store/000/00000000-0000-0000-0000-000000000007/detached")
                        .unwrap()
            );
        };
        refused(Settings {
            max_broken_parts: 2,
            ..Settings::default()
        });
        files
            .create("store/000/00000000-0000-0000-0000-000000000007/all_1_1_0/more")
            .unwrap()
            .write_all_at(&[0; 8], 0)
            .unwrap();
        refused(Settings {
            max_broken_parts_bytes: 7,
            ..Settings::default()
        });
        let loaded = load(
            &files,
            7,
            &Settings {
                max_broken_parts: 3,
                ..Settings::default()
            },
        )
        .map_err(|e| e.message().to_string())
        .unwrap();
        assert!(loaded.active.is_empty());
        assert_eq!(
            loaded.next_block, 4,
            "the numbers of broken parts stay taken"
        );
        assert!(files.exists("store/000/00000000-0000-0000-0000-000000000007/detached/broken-on-start_all_3_3_0").unwrap());
    }

    #[test]
    fn a_failed_rename_publishes_nothing_and_a_number_is_never_given_twice() {
        let files = LoggedFiles::default();
        let set = PartSet::new(7);
        set.active(&files).unwrap();
        let first = new_part(&files.inner, 7, "tmp_a", PartName::new_block(0));
        set.publish(&files, TO, first).unwrap();
        let second = new_part(&files.inner, 7, "tmp_b", PartName::new_block(0));
        files.fail("rename store/000/00000000-0000-0000-0000-000000000007/tmp_b");
        assert_eq!(
            set.publish(&files, TO, second).unwrap_err().error_code(),
            ErrorCode::IoError
        );
        assert_eq!(active_names_of(&set, &files), [PartName::new_block(1)]);
        assert!(
            files
                .inner
                .exists("store/000/00000000-0000-0000-0000-000000000007/all_1_1_0")
                .unwrap()
                && files
                    .inner
                    .exists("store/000/00000000-0000-0000-0000-000000000007/tmp_b")
                    .unwrap()
        );
        files.heal();
        let next = new_part(&files.inner, 7, "tmp_c", PartName::new_block(0));
        set.publish(&files, TO, next).unwrap();
        assert_eq!(
            active_names_of(&set, &files),
            [PartName::new_block(1), PartName::new_block(3)]
        );
    }

    /** The directory says the same as the list after a failed fsync, whatever comes next. */
    #[test]
    fn a_failed_directory_sync_still_lists_what_was_renamed() {
        let files = LoggedFiles::default();
        let set = PartSet::new(7);
        set.active(&files).unwrap();
        for tmp in ["tmp_a", "tmp_b"] {
            let block = new_part(&files.inner, 7, tmp, PartName::new_block(0));
            set.publish(&files, TO, block).unwrap();
        }
        files.fail("sync_dir store/000/00000000-0000-0000-0000-000000000007");
        let block = new_part(&files.inner, 7, "tmp_c", PartName::new_block(0));
        assert_eq!(
            set.publish(&files, TO, block).unwrap_err().error_code(),
            ErrorCode::IoError
        );
        assert_eq!(
            active_names_of(&set, &files),
            [
                PartName::new_block(1),
                PartName::new_block(2),
                PartName::new_block(3)
            ]
        );
        let inputs: Vec<Arc<PartEntry>> = set.active(&files).unwrap()[..2].to_vec();
        let merged = new_part(&files.inner, 7, "tmp_m", name(1, 2, 1, 0));
        assert_eq!(
            set.publish_merge(&files, TO, merged, &inputs)
                .unwrap_err()
                .error_code(),
            ErrorCode::IoError
        );
        assert_eq!(
            active_names_of(&set, &files),
            [name(1, 2, 1, 0), PartName::new_block(3)],
            "no merge plans this range again"
        );
        files.heal();
        let reloaded = PartSet::new(7);
        assert_eq!(
            active_names_of(&reloaded, &files),
            active_names_of(&set, &files)
        );
    }

    #[test]
    fn a_failed_merge_rename_changes_nothing() {
        let files = LoggedFiles::default();
        let set = PartSet::new(7);
        set.active(&files).unwrap();
        for tmp in ["tmp_a", "tmp_b"] {
            let block = new_part(&files.inner, 7, tmp, PartName::new_block(0));
            set.publish(&files, TO, block).unwrap();
        }
        let inputs = set.active(&files).unwrap();
        let merged = new_part(&files.inner, 7, "tmp_m", name(1, 2, 1, 0));
        files.fail("rename store/000/00000000-0000-0000-0000-000000000007/tmp_m");
        assert_eq!(
            set.publish_merge(&files, TO, merged, &inputs)
                .unwrap_err()
                .error_code(),
            ErrorCode::IoError
        );
        assert_eq!(
            active_names_of(&set, &files),
            [PartName::new_block(1), PartName::new_block(2)]
        );
    }

    #[test]
    fn intersecting_parts_are_a_format_error() {
        let files = MemFiles::new();
        make_part(&files, 7, name(1, 2, 1, 0), 1);
        make_part(&files, 7, name(2, 3, 1, 0), 1);
        let err = PartSet::new(7).active(&files).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::FormatError);
    }

    /**
     * The parts of table 7, already loaded: the load removes every `tmp_*` directory, so a
     * statement's first step, before it writes one, loads the table.
     */
    fn loaded(files: &MemFiles) -> PartSet {
        let set = PartSet::new(7);
        set.active(files).unwrap();
        set
    }

    /** A new part written under `tmp`. */
    fn new_part(files: &MemFiles, id: u128, tmp: &str, name: PartName) -> NewPart {
        files.create_dir(&part_dir(id, tmp)).unwrap();
        write_part_files(files, &part_dir(id, tmp), 1);
        NewPart {
            tmp_dir: tmp.to_string(),
            entry: PartEntry {
                key_stats: Default::default(),
                name,
                rows: 1,
                bytes: 1,
                marks: 1,
                granularity: 1,
                granule_ends: None,
                modified: 1,
                deleted: 0,
                ttl: Default::default(),
                partition: Default::default(),
                references: Arc::new(PartReferences::default()),
                min_key: Vec::new(),
                max_key: Vec::new(),
            },
        }
    }

    const TO: PublishTo<'static> = PublishTo {
        table: "t",
        observer: None,
        sync_dir: true,
        sync_file: true,
        metadata_revision: 0,
    };

    #[test]
    fn a_merge_of_parts_no_longer_active_is_stale() {
        let files = MemFiles::new();
        let set = loaded(&files);
        for tmp in ["tmp_a", "tmp_b"] {
            let block = new_part(&files, 7, tmp, PartName::new_block(0));
            set.publish(&files, TO, block).unwrap();
        }
        let inputs = set.active(&files).unwrap();
        let merged = new_part(&files, 7, "tmp_m", name(1, 2, 1, 0));
        assert_eq!(
            set.publish_merge(&files, TO, merged, &inputs).unwrap(),
            MergeOutcome::Published
        );
        assert_eq!(active_names(&set, &files), [name(1, 2, 1, 0)]);
        let again = new_part(&files, 7, "tmp_n", name(1, 2, 1, 0));
        assert_eq!(
            set.publish_merge(&files, TO, again, &inputs).unwrap(),
            MergeOutcome::Stale
        );
        assert!(
            files
                .exists("store/000/00000000-0000-0000-0000-000000000007/tmp_n")
                .unwrap(),
            "the caller removes it"
        );
    }

    #[test]
    fn nothing_is_published_once_the_table_is_gone() {
        let files = MemFiles::new();
        let sets = Arc::new(PartSets::default());
        let set = sets.get(7);
        sets.retire(7, files.snapshots());
        let block = new_part(&files, 7, "tmp_a", PartName::new_block(0));
        let err = set.publish(&files, TO, block).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::UnknownTable);
        assert!(
            !Arc::ptr_eq(&set, &sets.get(7)),
            "an id given out again is another table"
        );
    }

    #[test]
    fn part_directory_finds_overlapping_intervals_in_publication_order() {
        use coordinator_storage::{KeyPrefix, KeyRange};

        let files = MemFiles::new();
        let entry = new_part(&files, 7, "tmp_a", PartName::new_block(0)).entry;
        let parts = PartVersion::new(
            (0..64)
                .rev()
                .map(|i| {
                    let mut part = entry.clone();
                    part.name = PartName::new_block(i + 1);
                    part.min_key = vec![Value::UInt64(i * 10), Value::UInt64(1)];
                    part.max_key = vec![
                        Value::UInt64(i * 10 + if i == 57 { 50 } else { 4 }),
                        Value::UInt64(5),
                    ];
                    Arc::new(part)
                })
                .collect(),
        );
        let interval = |low, high| {
            let low = [Value::UInt64(low)];
            let high = [Value::UInt64(high)];
            OwnedRange::of(
                &KeyRange {
                    low: Some(KeyPrefix {
                        values: &low,
                        inclusive: false,
                    }),
                    high: Some(KeyPrefix {
                        values: &high,
                        inclusive: true,
                    }),
                },
                2,
            )
        };
        let types = [DataType::UInt64, DataType::UInt64];
        for ranges in [
            vec![interval(604, 610), interval(609, 620)],
            vec![interval(1, 640)],
            vec![interval(789, 800)],
        ] {
            let candidates = parts.candidates(&types, &ranges);
            let matches = |p: &&Arc<PartEntry>| {
                ranges
                    .iter()
                    .any(|r| r.may_hold(&types, &p.min_key, &p.max_key))
            };
            assert_eq!(
                candidates
                    .iter()
                    .filter(matches)
                    .map(|p| p.name)
                    .collect::<Vec<_>>(),
                parts
                    .iter()
                    .filter(matches)
                    .map(|p| p.name)
                    .collect::<Vec<_>>()
            );
            if ranges.len() == 2 {
                assert!(candidates.len() < parts.len() / 2);
            }
        }
    }

    #[test]
    fn shared_statement_views_pin_the_retired_directory() {
        let files = MemFiles::new();
        let set = loaded(&files);
        for tmp in ["tmp_a", "tmp_b"] {
            set.publish(&files, TO, new_part(&files, 7, tmp, PartName::new_block(0)))
                .unwrap();
        }
        let view = set.view(&files).unwrap();
        let other = set.view(&files).unwrap();
        assert!(Arc::ptr_eq(&view.parts, &other.parts));
        assert_eq!(view.parts.rows, 2);
        let first = view.parts[0].name;
        let merged = new_part(&files, 7, "tmp_m", name(1, 2, 1, 0));
        set.publish_merge(&files, TO, merged, &view.parts).unwrap();
        assert_eq!(set.listing(&files).unwrap().2[&first], 2);
        drop(other);
        assert_eq!(set.listing(&files).unwrap().2[&first], 1);
        assert_eq!(set.cleanup(&files, 0, TO).unwrap(), Some(HELD_RETRY));
        drop(view);
        assert_eq!(set.cleanup(&files, 0, TO).unwrap(), None);
    }

    #[test]
    fn cleanup_waits_for_readers_and_the_lifetime() {
        let files = MemFiles::new();
        let set = loaded(&files);
        for tmp in ["tmp_a", "tmp_b"] {
            let block = new_part(&files, 7, tmp, PartName::new_block(0));
            set.publish(&files, TO, block).unwrap();
        }
        let reader = set.active(&files).unwrap();
        let merged = new_part(&files, 7, "tmp_m", name(1, 2, 1, 0));
        set.publish_merge(&files, TO, merged, &reader.clone())
            .unwrap();
        assert!(set.claim_cleanup());
        assert!(!set.claim_cleanup(), "one task at a time");
        set.release_cleanup();
        assert_eq!(
            set.cleanup(&files, 1000, TO)
                .unwrap()
                .map(|d| d.as_secs() > 900),
            Some(true),
            "the lifetime is not over"
        );
        assert_eq!(
            set.cleanup(&files, 0, TO).unwrap(),
            Some(HELD_RETRY),
            "a reader holds them"
        );
        assert!(
            files
                .exists("store/000/00000000-0000-0000-0000-000000000007/all_1_1_0")
                .unwrap()
        );
        drop(reader);
        assert_eq!(set.cleanup(&files, 0, TO).unwrap(), None);
        assert!(
            !files
                .exists("store/000/00000000-0000-0000-0000-000000000007/all_1_1_0")
                .unwrap()
                && !files
                    .exists("store/000/00000000-0000-0000-0000-000000000007/all_2_2_0")
                    .unwrap()
        );
        assert!(
            files
                .exists("store/000/00000000-0000-0000-0000-000000000007/all_1_2_1")
                .unwrap()
        );
    }

    #[test]
    fn an_empty_part_goes_only_after_everything_it_covers() {
        let files = MemFiles::new();
        make_part(&files, 7, name(1, 1, 0, 0), 1);
        make_part(&files, 7, name(1, 1, 1, 0), 0);
        let set = PartSet::new(7);
        assert_eq!(active_names(&set, &files), [name(1, 1, 1, 0)]);
        assert!(set.claim_cleanup());
        let wait = set.cleanup(&files, u64::MAX, TO).unwrap();
        assert!(wait.is_some());
        assert_eq!(
            active_names(&set, &files),
            [name(1, 1, 1, 0)],
            "the part it covers would come back"
        );
        assert_eq!(set.cleanup(&files, 0, TO).unwrap(), None);
        assert!(active_names(&set, &files).is_empty());
        assert!(
            !files
                .exists("store/000/00000000-0000-0000-0000-000000000007/all_1_1_1")
                .unwrap()
                && !files
                    .exists("store/000/00000000-0000-0000-0000-000000000007/all_1_1_0")
                    .unwrap()
        );
    }

    /**
     * An empty part goes through the list of outdated parts, so a merge or a scan that holds the
     * list it was active in keeps its files; no lifetime is waited for.
     */
    #[test]
    fn an_empty_part_stays_while_a_reader_holds_it() {
        let files = MemFiles::new();
        make_part(&files, 7, name(1, 1, 1, 0), 0);
        let set = PartSet::new(7);
        let reader = set.active(&files).unwrap();
        assert_eq!(set.cleanup(&files, u64::MAX, TO).unwrap(), Some(HELD_RETRY));
        assert!(
            active_names(&set, &files).is_empty(),
            "a new reader does not see it"
        );
        assert!(
            files
                .exists("store/000/00000000-0000-0000-0000-000000000007/all_1_1_1/meta")
                .unwrap(),
            "the reader may read it"
        );
        let (_, outdated, _) = set.listing(&files).unwrap();
        assert_eq!(outdated[0].at, NO_LIFETIME);
        drop(outdated);
        drop(reader);
        assert_eq!(set.cleanup(&files, u64::MAX, TO).unwrap(), None);
        assert!(
            !files
                .exists("store/000/00000000-0000-0000-0000-000000000007/all_1_1_1")
                .unwrap()
        );
    }

    /** Whoever keeps a listing keeps its parts, and sees each in one of the lists. */
    #[test]
    fn a_listing_keeps_its_parts_on_disk() {
        let files = MemFiles::new();
        let set = loaded(&files);
        for tmp in ["tmp_a", "tmp_b"] {
            let block = new_part(&files, 7, tmp, PartName::new_block(0));
            set.publish(&files, TO, block).unwrap();
        }
        let inputs = set.active(&files).unwrap();
        let merged = new_part(&files, 7, "tmp_m", name(1, 2, 1, 0));
        set.publish_merge(&files, TO, merged, &inputs).unwrap();
        drop(inputs);
        let listing = set.listing(&files).unwrap();
        assert_eq!(listing.0.len() + listing.1.len(), 3);
        assert_eq!(set.cleanup(&files, 0, TO).unwrap(), Some(HELD_RETRY));
        assert!(
            files
                .exists("store/000/00000000-0000-0000-0000-000000000007/all_1_1_0")
                .unwrap()
                && files
                    .exists("store/000/00000000-0000-0000-0000-000000000007/all_2_2_0")
                    .unwrap()
        );
        drop(listing);
        assert_eq!(set.cleanup(&files, 0, TO).unwrap(), None);
        assert!(
            !files
                .exists("store/000/00000000-0000-0000-0000-000000000007/all_1_1_0")
                .unwrap()
                && !files
                    .exists("store/000/00000000-0000-0000-0000-000000000007/all_2_2_0")
                    .unwrap()
        );
    }

    /** What a crash in the middle of a removal leaves goes at the next load, and no part is broken. */
    #[test]
    fn a_part_being_removed_is_not_taken_for_a_broken_one() {
        let files = LoggedFiles::default();
        let set = PartSet::new(7);
        set.active(&files).unwrap();
        for tmp in ["tmp_a", "tmp_b"] {
            let block = new_part(&files.inner, 7, tmp, PartName::new_block(0));
            set.publish(&files, TO, block).unwrap();
        }
        let inputs: Vec<Arc<PartEntry>> = set.active(&files).unwrap().to_vec();
        let merged = new_part(&files.inner, 7, "tmp_m", name(1, 2, 1, 0));
        set.publish_merge(&files, TO, merged, &inputs).unwrap();
        drop(inputs);
        files.take_events();
        files
            .fail("remove_dir store/000/00000000-0000-0000-0000-000000000007/tmp_delete_all_1_1_0");
        assert_eq!(
            set.cleanup(&files, 0, TO).unwrap_err().error_code(),
            ErrorCode::IoError
        );
        assert_eq!(
            files.take_events(),
            [
                "rename store/000/00000000-0000-0000-0000-000000000007/all_1_1_0 store/000/00000000-0000-0000-0000-000000000007/tmp_delete_all_1_1_0",
                "rename store/000/00000000-0000-0000-0000-000000000007/all_2_2_0 store/000/00000000-0000-0000-0000-000000000007/tmp_delete_all_2_2_0"
            ]
        );
        assert!(
            set.listing(&files).unwrap().1.is_empty(),
            "both left the list"
        );
        assert!(
            files
                .inner
                .exists("store/000/00000000-0000-0000-0000-000000000007/tmp_delete_all_1_1_0")
                .unwrap()
        );
        files.heal();
        let reloaded = PartSet::new(7);
        assert_eq!(active_names_of(&reloaded, &files), [name(1, 2, 1, 0)]);
        assert!(
            !files
                .inner
                .exists("store/000/00000000-0000-0000-0000-000000000007/tmp_delete_all_1_1_0")
                .unwrap()
                && !files
                    .inner
                    .exists("store/000/00000000-0000-0000-0000-000000000007/detached")
                    .unwrap()
        );
    }

    /** A part that keeps its name after a failed rename stays listed for the next cleanup. */
    #[test]
    fn a_part_that_cannot_be_renamed_for_removal_stays_listed() {
        let files = LoggedFiles::default();
        let set = PartSet::new(7);
        set.active(&files).unwrap();
        for tmp in ["tmp_a", "tmp_b"] {
            let block = new_part(&files.inner, 7, tmp, PartName::new_block(0));
            set.publish(&files, TO, block).unwrap();
        }
        let inputs: Vec<Arc<PartEntry>> = set.active(&files).unwrap().to_vec();
        let merged = new_part(&files.inner, 7, "tmp_m", name(1, 2, 1, 0));
        set.publish_merge(&files, TO, merged, &inputs).unwrap();
        drop(inputs);
        files.fail("rename store/000/00000000-0000-0000-0000-000000000007/all_1_1_0");
        assert_eq!(
            set.cleanup(&files, 0, TO).unwrap_err().error_code(),
            ErrorCode::IoError
        );
        let outdated: Vec<PartName> = set
            .listing(&files)
            .unwrap()
            .1
            .iter()
            .map(|p| p.entry.name)
            .collect();
        assert_eq!(outdated, [name(1, 1, 0, 0)]);
        files.heal();
        assert_eq!(set.cleanup(&files, 0, TO).unwrap(), None);
        assert!(set.listing(&files).unwrap().1.is_empty());
    }

    fn drop_c() -> NewMutation {
        NewMutation {
            commands: vec!["DROP COLUMN c".to_string()],
            body: MutationBody::Columns(vec![ColumnCommand::Drop("c".to_string())]),
            catalog_version: None,
        }
    }

    fn add_committed(set: &PartSet, files: &dyn FileStore) -> u64 {
        let version = set
            .add_mutation(files, drop_c(), "t", None, None, false)
            .unwrap();
        set.commit_mutation(version);
        version
    }

    #[test]
    fn a_mutation_takes_a_number_and_a_file_and_a_restart_finds_both() {
        let files = MemFiles::new();
        make_part(&files, 7, name(1, 1, 0, 0), 1);
        let set = PartSet::new(7);
        set.active(&files).unwrap();
        let version = add_committed(&set, &files);
        assert_eq!(version, 2);
        assert!(
            files
                .exists("store/000/00000000-0000-0000-0000-000000000007/mutation_2.txt")
                .unwrap()
        );
        assert_eq!(
            set.pending_mutations(&files, &table_def()).unwrap()[0].mutation_id,
            "mutation_2.txt"
        );
        let reloaded = PartSet::new(7);
        assert_eq!(reloaded.view(&files).unwrap().pending.len(), 1);
        assert_eq!(
            reloaded.inner().next_block,
            3,
            "the file's number stays taken"
        );
    }

    /** A post-rename sync error cannot hide a row mutation that a restart will execute. */
    #[test]
    fn a_row_mutation_stays_queued_after_its_directory_sync_fails() {
        for fault in [
            "rename store/000/00000000-0000-0000-0000-000000000007/tmp_mutation_2.txt",
            "sync_dir store/000/00000000-0000-0000-0000-000000000007",
        ] {
            let files = LoggedFiles::default();
            make_part(&files.inner, 7, name(1, 1, 0, 0), 1);
            let set = PartSet::new(7);
            set.active(&files).unwrap();
            let def = table_def();
            let mutation = NewMutation {
                commands: vec!["DELETE WHERE 0".to_string()],
                body: MutationBody::Data(Arc::new(DataProgram {
                    current_database: "default".into(),
                    def: Arc::new(def.clone()),
                    commands: Vec::new(),
                })),
                catalog_version: None,
            };
            files.fail(fault);
            assert_eq!(
                set.add_mutation(&files, mutation, "t", None, None, true)
                    .unwrap_err()
                    .error_code(),
                ErrorCode::IoError
            );
            let published = fault == "sync_dir store/000/00000000-0000-0000-0000-000000000007";
            assert_eq!(
                files
                    .exists("store/000/00000000-0000-0000-0000-000000000007/mutation_2.txt")
                    .unwrap(),
                published
            );
            let remembered = set.pending_mutations(&files, &def).unwrap();
            assert_eq!(remembered.len(), usize::from(published));
            if published {
                assert_eq!(remembered[0].mutation_id, "mutation_2.txt");
                assert_eq!(
                    set.mutation_infos(&files).unwrap()[0].parts_to_do,
                    ["all_1_1_0"]
                );
            }
            files.heal();
            let reloaded = PartSet::new(7);
            assert_eq!(
                reloaded.pending_mutations(&files, &def).unwrap().len(),
                remembered.len()
            );
            assert_eq!(
                add_committed(&set, &files),
                3,
                "the failed attempt's number is never reused"
            );
        }
    }

    #[test]
    fn a_mutation_of_a_table_with_nothing_below_it_is_done_at_once() {
        let files = MemFiles::new();
        let set = loaded(&files);
        let version = add_committed(&set, &files);
        set.wait_mutation("t", version).unwrap();
        assert!(set.view(&files).unwrap().pending.is_empty());
        let infos = set.mutation_infos(&files).unwrap();
        assert!(infos[0].is_done && infos[0].finish_time > 0);
    }

    #[test]
    fn cleanup_finishes_a_mutation_when_its_last_older_part_is_empty() {
        for keep_nonempty in [false, true] {
            let files = MemFiles::new();
            make_part(&files, 7, name(1, 1, 0, 0), 0);
            if keep_nonempty {
                make_part(&files, 7, name(2, 2, 0, 0), 1);
            }
            let set = PartSet::new(7);
            set.active(&files).unwrap();
            let version = add_committed(&set, &files);
            assert!(!set.mutation_infos(&files).unwrap()[0].is_done);

            // Cleanup can retire an empty input after submission, before the mutation
            // worker reaches it. No worker will publish a replacement for that input.
            if keep_nonempty {
                set.cleanup(&files, 0, TO).unwrap();
            } else {
                // The lock makes cleanup start only after the waiter releases it. This
                // checks notification as well as completion, without a timing sleep.
                let inner = set.inner();
                std::thread::scope(|scope| {
                    scope.spawn(|| set.cleanup(&files, 0, TO).unwrap());
                    let (inner, timeout) = set
                        .mutations_changed
                        .wait_timeout_while(inner, Duration::from_secs(2), |inner| {
                            !inner.mutations[&version].done
                        })
                        .unwrap();
                    assert!(
                        !timeout.timed_out(),
                        "cleanup must wake the mutation waiter"
                    );
                    drop(inner);
                });
            }
            assert_eq!(
                set.active(&files).unwrap().len(),
                usize::from(keep_nonempty)
            );
            let info = &set.mutation_infos(&files).unwrap()[0];
            assert_eq!(info.is_done, !keep_nonempty);
            if !keep_nonempty {
                assert!(info.parts_to_do.is_empty());
                set.wait_mutation("t", version).unwrap();
            }
        }
    }

    #[test]
    fn a_mutation_not_committed_runs_nowhere_and_a_discard_takes_it_back() {
        let files = MemFiles::new();
        make_part(&files, 7, name(1, 1, 0, 0), 1);
        let set = PartSet::new(7);
        set.active(&files).unwrap();
        let version = set
            .add_mutation(&files, drop_c(), "t", None, None, false)
            .unwrap();
        assert!(set.is_altering());
        set.discard_mutation(&files, version);
        assert!(!set.is_altering());
        assert!(
            !files
                .exists("store/000/00000000-0000-0000-0000-000000000007/mutation_2.txt")
                .unwrap()
        );
        assert!(set.view(&files).unwrap().pending.is_empty());
    }

    #[test]
    fn a_failed_mutation_fails_its_waiters_and_shows_on_every_one_after_it() {
        let files = MemFiles::new();
        make_part(&files, 7, name(1, 1, 0, 0), 1);
        let set = PartSet::new(7);
        set.active(&files).unwrap();
        let (first, second) = (add_committed(&set, &files), add_committed(&set, &files));
        set.mutation_failed(
            name(1, 1, 0, 0),
            first,
            &Error::new(ErrorCode::CannotParseText, "bad"),
        );
        let err = set.wait_mutation("t", second).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::Unfinished);
        assert_eq!(
            err.message(),
            "Exception happened during execution of mutations 'mutation_2.txt, mutation_3.txt' with part 'all_1_1_0' reason: \
             'CoordinatorDB::Exception [code=1043 name=CANNOT_PARSE_TEXT]: bad'. This error maybe retryable or not. In case of unretryable error, mutation \
             can be killed with KILL MUTATION query"
        );
        assert!(
            set.runnable_mutations(&files, |_| false, 8)
                .unwrap()
                .is_empty(),
            "no shape yet, and the part waits"
        );
        assert!(set.kill_mutation(&files, "mutation_2.txt").unwrap());
        assert!(!set.kill_mutation(&files, "mutation_2.txt").unwrap());
        assert_eq!(
            set.wait_mutation("t", first).unwrap_err().message(),
            "Mutation mutation_2.txt was killed"
        );
    }

    #[test]
    fn a_killed_mutation_failure_does_not_poison_a_later_mutation() {
        let files = MemFiles::new();
        make_part(&files, 7, name(1, 1, 0, 0), 1);
        let set = PartSet::new(7);
        set.active(&files).unwrap();
        let killed = add_committed(&set, &files);
        assert!(set.kill_mutation(&files, "mutation_2.txt").unwrap());
        let later = add_committed(&set, &files);
        // Simulate an in-flight retry of the killed mutation reporting an error after KILL MUTATION.
        set.mutation_failed(
            name(1, 1, 0, 0),
            killed,
            &Error::new(ErrorCode::CannotParseText, "stale failure"),
        );
        let inner = set.inner();
        assert!(inner.mutations.get(&later).unwrap().fail.is_none());
        assert!(!inner.retries.contains_key(&name(1, 1, 0, 0)));
    }

    #[test]
    fn only_parts_at_the_same_mutation_count_as_one_version() {
        let files = MemFiles::new();
        make_part(&files, 7, name(1, 1, 0, 0), 1);
        let set = PartSet::new(7);
        let parts = set.active(&files).unwrap();
        add_committed(&set, &files);
        let late = new_part(&files, 7, "tmp_a", PartName::new_block(0));
        set.publish(&files, TO, late).unwrap();
        let parts_after = set.active(&files).unwrap();
        assert_eq!(set.current_mutations(&parts), [0]);
        assert_eq!(set.current_mutations(&parts_after), [0, 2]);
    }

    #[test]
    fn a_later_catalog_writer_restores_a_failed_alters_shape_after_cleanup_sync_failed() {
        use coordinator_storage::StorageEngine;

        let files = LoggedFiles::default();
        let set = files.caches().get::<PartSets>().get(7);
        let shape = |ty: DataType| {
            let mut def = table_def();
            def.columns[0].data_type = ty;
            Arc::new(TableShape {
                def,
                key: Key {
                    columns: Vec::new(),
                    names: Vec::new(),
                    types: Vec::new(),
                    primary_len: 0,
                },
                settings: Settings::default(),
                merge_mode: crate::merge_mode::ResolvedMergeMode::Standard,
                stored: vec![0],
                fills: Fills::default(),
                ttl: crate::ttl::Ttls::default(),
                partitions: crate::partition::Partitions::default(),
                indexes: Default::default(),
            })
        };
        let before = shape(DataType::Int64);
        set.set_shape(Arc::clone(&before));
        let after = shape(DataType::String);
        let mutation = NewMutation {
            commands: vec!["MODIFY COLUMN k String".to_string()],
            body: MutationBody::Columns(vec![ColumnCommand::Modify {
                name: "k".to_string(),
                ty: DataType::String,
            }]),
            catalog_version: Some((5, 6)),
        };
        set.add_mutation(
            &files,
            mutation,
            "t",
            Some(vec![("k".to_string(), DataType::Int64)]),
            Some(after),
            false,
        )
        .unwrap();
        assert_eq!(
            set.shape().unwrap().def.columns[0].data_type,
            DataType::String
        );
        files.fail_exact("sync_dir ");
        let engine = crate::ColumnStoreEngine::new();
        assert_eq!(
            engine
                .prepare_catalog_change(
                    &files,
                    &coordinator_catalog::CatalogSnapshot::single(
                        coordinator_types::DatabaseId::DEFAULT,
                        vec![table_def()]
                    )
                )
                .unwrap_err()
                .error_code(),
            ErrorCode::IoError
        );
        files.heal();
        // This is the next writer, possibly an unrelated CREATE TABLE. The rollback
        // restores the shape under the same lock that forgets its pending mutation.
        engine
            .prepare_catalog_change(
                &files,
                &coordinator_catalog::CatalogSnapshot::single(
                    coordinator_types::DatabaseId::DEFAULT,
                    vec![table_def()],
                ),
            )
            .unwrap();
        assert!(Arc::ptr_eq(&set.shape().unwrap(), &before));
        assert!(!set.is_altering());
        assert!(set.mutation_infos(&files).unwrap().is_empty());
    }

    #[test]
    fn done_mutations_past_the_setting_go_with_their_files() {
        let files = MemFiles::new();
        let set = loaded(&files);
        for _ in 0..3 {
            add_committed(&set, &files);
        }
        set.trim_mutations(&files, 1).unwrap();
        assert_eq!(set.mutation_infos(&files).unwrap().len(), 1);
        assert_eq!(
            files
                .list("store/000/00000000-0000-0000-0000-000000000007")
                .unwrap(),
            ["mutation_3.txt"]
        );
    }
}
