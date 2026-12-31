/*!
 * Thread-safe persistent and in-memory sequence counter store (`SequenceStateStore`).
 *
 * Persistent sequences store their durable allocation watermark in
 * `store/<3hex>/<uuid>/state.bin` with a CRC32C checksum and atomic temp-file swap.
 * When `cache > 1`, `nextval` reserves a block of `cache` values in a single durable
 * write and serves subsequent calls from RAM without `fsync` per call. Sequence
 * advances are intentionally non-transactional and never rolled back on `ROLLBACK`.
 */

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use coordinator_files::FileStore;
use coordinator_replication::ReplicationHookSlot;
use coordinator_types::{Error, ErrorCode, Result, table_data_path};

use crate::SequenceDef;

const STATE_MAGIC: &[u8; 8] = b"SEQST001";
const STATE_LEN: usize = 40;
const STATE_FILE: &str = "state.bin";

/** Snapshot of one sequence's live counter state for `system.sequences` and bootstrap export. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SequenceRuntimeState {
    /** Current value (`start_value` if not yet called, else last issued value). */
    pub current: i128,
    /** Whether `current` has been issued (`nextval` will advance by `increment`). */
    pub is_called: bool,
    /** Highest (inc > 0) or lowest (inc < 0) value durably persisted on disk. */
    pub logged_limit: i128,
    /** Whether `logged_limit` has been persisted as called. */
    pub logged_is_called: bool,
}

#[derive(Debug, Clone)]
struct SequenceCounter {
    current: i128,
    is_called: bool,
    logged_limit: i128,
    logged_is_called: bool,
    generation: u64,
    loaded: bool,
}

impl SequenceCounter {
    fn uninitialized(start_value: i128) -> Self {
        Self {
            current: start_value,
            is_called: false,
            logged_limit: start_value,
            logged_is_called: false,
            generation: 0,
            loaded: false,
        }
    }
}

/**
 * Shared process-local store of live sequence counters.
 *
 * For persistent databases, one shared instance is held inside [`FileStore::caches()`]
 * via [`SequenceStateStore::of`]. For session-local `TEMPORARY` sequences, each session
 * owns a private in-memory instance created via [`SequenceStateStore::new_in_memory`].
 */
#[derive(Default)]
pub struct SequenceStateStore {
    counters: RwLock<HashMap<u128, Arc<Mutex<SequenceCounter>>>>,
}

impl SequenceStateStore {
    /** Fetch (or lazily initialize) the shared persistent store attached to `files`. */
    pub fn of(files: &dyn FileStore) -> Arc<Self> {
        files.caches().get::<Self>()
    }

    /** Create an isolated in-memory store for session-local temporary sequences. */
    pub fn new_in_memory() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /** Drop all in-memory counters (used when resetting a session's temporary sequences). */
    pub fn clear(&self) {
        self.counters
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }

    /** Remove a sequence from RAM (and its `store/<3hex>/<uuid>` directory if `files` is provided). */
    pub fn remove(&self, uuid: u128, files: Option<&dyn FileStore>) {
        self.counters
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&uuid);
        if let Some(files) = files {
            let dir = table_data_path(uuid);
            let _ = files.remove_file(&format!("{dir}/{STATE_FILE}"));
            let _ = files.remove_file(&format!("{dir}/{STATE_FILE}.tmp"));
            let _ = files.remove_dir(&dir);
        }
    }

    fn slot(&self, uuid: u128, start_value: i128) -> Arc<Mutex<SequenceCounter>> {
        if let Some(existing) = self
            .counters
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&uuid)
            .cloned()
        {
            return existing;
        }
        let mut map = self
            .counters
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        Arc::clone(
            map.entry(uuid).or_insert_with(|| {
                Arc::new(Mutex::new(SequenceCounter::uninitialized(start_value)))
            }),
        )
    }

    fn ensure_loaded(
        counter: &mut SequenceCounter,
        files: Option<&dyn FileStore>,
        def: &SequenceDef,
    ) -> Result<()> {
        if counter.loaded {
            return Ok(());
        }
        if let Some(files) = files {
            let path = state_path(def.uuid);
            if files.exists(&path)? {
                let (val, is_called, generation) = read_state_file(files, &path)?;
                counter.current = val;
                counter.is_called = is_called;
                counter.logged_limit = val;
                counter.logged_is_called = is_called;
                counter.generation = generation;
            } else {
                counter.current = def.start_value;
                counter.is_called = false;
                counter.logged_limit = def.start_value;
                counter.logged_is_called = false;
                counter.generation = 0;
            }
        } else {
            counter.current = def.start_value;
            counter.is_called = false;
            counter.logged_limit = def.start_value;
            counter.logged_is_called = false;
            counter.generation = 0;
        }
        counter.loaded = true;
        Ok(())
    }

    /**
     * Allocate and return the next value from `def`.
     *
     * For persistent sequences (`files = Some(...)`), advances that cross the currently
     * cached block are atomically persisted to `store/<3hex>/<uuid>/state.bin` with CRC32C
     * and emitted to the shard replication log (`ReplicationEntry::SequenceAdvance`).
     *
     * # Errors
     *
     * * `SEQUENCE_EXHAUSTED` when a `NO CYCLE` sequence reaches past `max_value` or `min_value`.
     * * `IO_ERROR` / `CHECKSUM_DOESNT_MATCH` / `FORMAT_ERROR` on state file failure.
     */
    pub fn nextval(
        &self,
        files: Option<&dyn FileStore>,
        db_name: Option<&str>,
        def: &SequenceDef,
    ) -> Result<i128> {
        let slot = self.slot(def.uuid, def.start_value);
        let mut counter = slot.lock().unwrap_or_else(PoisonError::into_inner);
        Self::ensure_loaded(&mut counter, files, def)?;

        let (next, wrapped) = compute_next_value(&counter, def)?;
        let need_persist = if files.is_some() {
            if wrapped || !counter.logged_is_called {
                true
            } else if def.increment > 0 {
                next > counter.logged_limit
            } else {
                next < counter.logged_limit
            }
        } else {
            false
        };

        if need_persist {
            let files = files.expect("checked Some above");
            let chunk_limit = compute_cache_limit(next, def);
            let next_gen = counter.generation.saturating_add(1);
            write_state_file(files, def.uuid, chunk_limit, true, next_gen)?;
            if let Some(db) = db_name {
                ReplicationHookSlot::of(files).emit_sequence_advance(
                    db,
                    def.uuid,
                    chunk_limit,
                    true,
                )?;
            }
            counter.logged_limit = chunk_limit;
            counter.logged_is_called = true;
            counter.generation = next_gen;
        }

        counter.current = next;
        counter.is_called = true;
        Ok(next)
    }

    /**
     * Explicitly set the sequence's current value and `is_called` flag (`setval`).
     *
     * # Errors
     *
     * * `INVALID_ARGUMENT` when `value` is outside `[def.min_value, def.max_value]`.
     * * `IO_ERROR` on durable write failure.
     */
    pub fn setval(
        &self,
        files: Option<&dyn FileStore>,
        db_name: Option<&str>,
        def: &SequenceDef,
        value: i128,
        is_called: bool,
    ) -> Result<i128> {
        if value < def.min_value || value > def.max_value {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "setval: value {value} is out of bounds for sequence \"{}\" ({}..{})",
                    def.name, def.min_value, def.max_value
                ),
            ));
        }
        let slot = self.slot(def.uuid, def.start_value);
        let mut counter = slot.lock().unwrap_or_else(PoisonError::into_inner);
        Self::ensure_loaded(&mut counter, files, def)?;

        let next_gen = counter.generation.saturating_add(1);
        if let Some(files) = files {
            write_state_file(files, def.uuid, value, is_called, next_gen)?;
            if let Some(db) = db_name {
                ReplicationHookSlot::of(files)
                    .emit_sequence_advance(db, def.uuid, value, is_called)?;
            }
        }
        counter.current = value;
        counter.is_called = is_called;
        counter.logged_limit = value;
        counter.logged_is_called = is_called;
        counter.generation = next_gen;
        counter.loaded = true;
        Ok(value)
    }

    /**
     * Synchronize counter state after `ALTER SEQUENCE`.
     *
     * When `restart` is `Some(val)`, resets the sequence to `(val, is_called = false)`.
     * Otherwise invalidates any preallocated cache tail so the next `nextval` observes
     * the updated increment/bounds/cache immediately.
     */
    pub fn apply_change(
        &self,
        files: Option<&dyn FileStore>,
        db_name: Option<&str>,
        def: &SequenceDef,
        restart: Option<i128>,
    ) -> Result<()> {
        if let Some(restart_value) = restart {
            let _ = self.setval(files, db_name, def, restart_value, false)?;
            return Ok(());
        }
        let slot = self.slot(def.uuid, def.start_value);
        let mut counter = slot.lock().unwrap_or_else(PoisonError::into_inner);
        Self::ensure_loaded(&mut counter, files, def)?;
        if !counter.is_called {
            // Only track `start_value` if no explicit `setval(..., false)` or `RESTART` has occurred.
            if counter.generation == 0 {
                counter.current = def.start_value;
                counter.logged_limit = def.start_value;
                counter.logged_is_called = false;
            }
            return Ok(());
        }
        // Shrink any unissued cached range back to `current` so future allocations obey new options.
        if counter.logged_limit != counter.current {
            let next_gen = counter.generation.saturating_add(1);
            if let Some(files) = files {
                write_state_file(files, def.uuid, counter.current, true, next_gen)?;
                if let Some(db) = db_name {
                    ReplicationHookSlot::of(files).emit_sequence_advance(
                        db,
                        def.uuid,
                        counter.current,
                        true,
                    )?;
                }
            }
            counter.logged_limit = counter.current;
            counter.logged_is_called = true;
            counter.generation = next_gen;
        }
        Ok(())
    }

    /** Apply a replicated `SequenceAdvance` or bootstrap state directly on a replica. */
    pub fn apply_replicated_advance(
        &self,
        files: &dyn FileStore,
        sequence_id: u128,
        last_value: i128,
        is_called: bool,
    ) -> Result<()> {
        let slot = self.slot(sequence_id, last_value);
        let mut counter = slot.lock().unwrap_or_else(PoisonError::into_inner);
        let next_gen = counter.generation.saturating_add(1);
        write_state_file(files, sequence_id, last_value, is_called, next_gen)?;
        counter.current = last_value;
        counter.is_called = is_called;
        counter.logged_limit = last_value;
        counter.logged_is_called = is_called;
        counter.generation = next_gen;
        counter.loaded = true;
        Ok(())
    }

    /** Inspect a sequence's current state without advancing it. */
    pub fn inspect(
        &self,
        files: Option<&dyn FileStore>,
        def: &SequenceDef,
    ) -> Result<SequenceRuntimeState> {
        let slot = self.slot(def.uuid, def.start_value);
        let mut counter = slot.lock().unwrap_or_else(PoisonError::into_inner);
        Self::ensure_loaded(&mut counter, files, def)?;
        Ok(SequenceRuntimeState {
            current: counter.current,
            is_called: counter.is_called,
            logged_limit: counter.logged_limit,
            logged_is_called: counter.logged_is_called,
        })
    }
}

fn state_path(uuid: u128) -> String {
    format!("{}/{STATE_FILE}", table_data_path(uuid))
}

/** Compute `(next_value, did_cycle_wrap)` without mutating `counter`. */
fn compute_next_value(counter: &SequenceCounter, def: &SequenceDef) -> Result<(i128, bool)> {
    if !counter.is_called {
        let v = counter.current;
        if def.increment > 0 {
            if v > def.max_value {
                if def.cycle {
                    return Ok((def.min_value, true));
                }
                return Err(Error::new(
                    ErrorCode::SequenceExhausted,
                    format!(
                        "nextval: reached maximum value of sequence \"{}\" ({})",
                        def.name, def.max_value
                    ),
                ));
            }
            return Ok((v.max(def.min_value), false));
        } else {
            if v < def.min_value {
                if def.cycle {
                    return Ok((def.max_value, true));
                }
                return Err(Error::new(
                    ErrorCode::SequenceExhausted,
                    format!(
                        "nextval: reached minimum value of sequence \"{}\" ({})",
                        def.name, def.min_value
                    ),
                ));
            }
            return Ok((v.min(def.max_value), false));
        }
    }

    let candidate = counter.current.checked_add(def.increment);
    if def.increment > 0 {
        match candidate {
            Some(v) if v <= def.max_value => Ok((v.max(def.min_value), false)),
            _ if def.cycle => Ok((def.min_value, true)),
            _ => Err(Error::new(
                ErrorCode::SequenceExhausted,
                format!(
                    "nextval: reached maximum value of sequence \"{}\" ({})",
                    def.name, def.max_value
                ),
            )),
        }
    } else {
        match candidate {
            Some(v) if v >= def.min_value => Ok((v.min(def.max_value), false)),
            _ if def.cycle => Ok((def.max_value, true)),
            _ => Err(Error::new(
                ErrorCode::SequenceExhausted,
                format!(
                    "nextval: reached minimum value of sequence \"{}\" ({})",
                    def.name, def.min_value
                ),
            )),
        }
    }
}

/** Compute the furthest value in the current cache chunk without wrapping past min/max. */
fn compute_cache_limit(first_value: i128, def: &SequenceDef) -> i128 {
    let extra_steps = u128::from(def.cache.saturating_sub(1));
    if extra_steps == 0 {
        return first_value;
    }
    if def.increment > 0 {
        if def.max_value <= first_value {
            return first_value;
        }
        let distance = def.max_value.abs_diff(first_value);
        let inc = def.increment as u128;
        let steps = extra_steps.min(distance / inc);
        // `steps * inc <= distance`, so adding it stays within `[first_value, def.max_value]`.
        first_value.wrapping_add_unsigned(steps * inc)
    } else {
        if first_value <= def.min_value {
            return first_value;
        }
        let distance = first_value.abs_diff(def.min_value);
        let abs_inc = def.increment.unsigned_abs();
        let steps = extra_steps.min(distance / abs_inc);
        // `steps * abs_inc <= distance`, so subtracting it stays within `[def.min_value, first_value]`.
        first_value.wrapping_sub_unsigned(steps * abs_inc)
    }
}

fn encode_state(value: i128, is_called: bool, generation: u64) -> [u8; STATE_LEN] {
    let mut buf = [0u8; STATE_LEN];
    buf[0..8].copy_from_slice(STATE_MAGIC);
    buf[8..24].copy_from_slice(&value.to_be_bytes());
    buf[24] = u8::from(is_called);
    buf[28..36].copy_from_slice(&generation.to_be_bytes());
    let crc = crc32c::crc32c(&buf[0..36]);
    buf[36..40].copy_from_slice(&crc.to_be_bytes());
    buf
}

fn decode_state(buf: &[u8]) -> Result<(i128, bool, u64)> {
    let Ok(buf) = <[u8; STATE_LEN]>::try_from(buf) else {
        return Err(Error::new(
            ErrorCode::FormatError,
            "corrupt sequence state.bin header",
        ));
    };
    if &buf[0..8] != STATE_MAGIC {
        return Err(Error::new(
            ErrorCode::FormatError,
            "corrupt sequence state.bin header",
        ));
    }
    let expected = u32::from_be_bytes([buf[36], buf[37], buf[38], buf[39]]);
    let actual = crc32c::crc32c(&buf[0..36]);
    if expected != actual {
        return Err(Error::new(
            ErrorCode::ChecksumDoesntMatch,
            "sequence state.bin CRC32C mismatch",
        ));
    }
    let value = i128::from_be_bytes([
        buf[8], buf[9], buf[10], buf[11], buf[12], buf[13], buf[14], buf[15], buf[16], buf[17],
        buf[18], buf[19], buf[20], buf[21], buf[22], buf[23],
    ]);
    let is_called = buf[24] != 0;
    let generation = u64::from_be_bytes([
        buf[28], buf[29], buf[30], buf[31], buf[32], buf[33], buf[34], buf[35],
    ]);
    Ok((value, is_called, generation))
}

fn read_state_file(files: &dyn FileStore, path: &str) -> Result<(i128, bool, u64)> {
    let file = files.open(path)?;
    let len = file.len()?;
    if len != STATE_LEN as u64 {
        return Err(Error::new(
            ErrorCode::FormatError,
            format!("sequence state file {path} has invalid length {len}"),
        ));
    }
    let mut buf = [0u8; STATE_LEN];
    file.read_exact_at(&mut buf, 0)?;
    decode_state(&buf)
}

fn write_state_file(
    files: &dyn FileStore,
    uuid: u128,
    value: i128,
    is_called: bool,
    generation: u64,
) -> Result<()> {
    let dir = table_data_path(uuid);
    let path = format!("{dir}/{STATE_FILE}");
    let created_dir = !files.exists(&path)?;
    files.create_dir(&dir)?;
    let tmp = format!("{path}.tmp");
    let encoded = encode_state(value, is_called, generation);
    let file = files.create(&tmp)?;
    if let Err(err) = file.write_all_at(&encoded, 0).and_then(|()| file.sync()) {
        drop(file);
        let _ = files.remove_file(&tmp);
        return Err(err);
    }
    drop(file);
    files.rename(&tmp, &path)?;
    files.sync_dir(&dir)?;
    if created_dir && let Some((parent, _)) = dir.rsplit_once('/') {
        let _ = files.sync_dir(parent);
        if let Some((grandparent, _)) = parent.rsplit_once('/') {
            let _ = files.sync_dir(grandparent);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_files::MemFiles;
    use coordinator_types::DataType;

    fn test_def(
        uuid: u128,
        inc: i128,
        min: i128,
        max: i128,
        start: i128,
        cache: u64,
        cycle: bool,
    ) -> SequenceDef {
        SequenceDef {
            uuid,
            name: "s".into(),
            data_type: DataType::Int64,
            increment: inc,
            min_value: min,
            max_value: max,
            start_value: start,
            cache,
            cycle,
            owned_by_table_uuid: None,
            owned_by_column: None,
        }
    }

    #[test]
    fn cache_block_persists_once_per_chunk_and_recovers_after_reopen() {
        let files = MemFiles::new();
        let store = SequenceStateStore::of(&files);
        let def = test_def(42, 2, 1, 100, 1, 5, false);

        // First call persists chunk limit 1 + 4*2 = 9.
        assert_eq!(
            store.nextval(Some(&files), Some("default"), &def).unwrap(),
            1
        );
        assert_eq!(
            store.nextval(Some(&files), Some("default"), &def).unwrap(),
            3
        );
        let st = store.inspect(Some(&files), &def).unwrap();
        assert_eq!(st.current, 3);
        assert_eq!(st.logged_limit, 9);

        // Simulate crash/restart: fresh SequenceStateStore reading the same FileStore resumes after 9!
        let fresh = SequenceStateStore::new_in_memory();
        assert_eq!(
            fresh.nextval(Some(&files), Some("default"), &def).unwrap(),
            11
        );
    }

    #[test]
    fn exhausted_and_cycling_ascending_and_descending() {
        let store = SequenceStateStore::new_in_memory();
        let no_cycle = test_def(1, 2, 1, 4, 1, 1, false);
        assert_eq!(store.nextval(None, None, &no_cycle).unwrap(), 1);
        assert_eq!(store.nextval(None, None, &no_cycle).unwrap(), 3);
        let err = store.nextval(None, None, &no_cycle).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::SequenceExhausted);

        let cyclic = test_def(2, -3, 1, 7, 7, 2, true);
        assert_eq!(store.nextval(None, None, &cyclic).unwrap(), 7);
        assert_eq!(store.nextval(None, None, &cyclic).unwrap(), 4);
        assert_eq!(store.nextval(None, None, &cyclic).unwrap(), 1);
        assert_eq!(store.nextval(None, None, &cyclic).unwrap(), 7);
    }
}
