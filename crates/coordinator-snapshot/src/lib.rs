/*!
 * Snapshot pinning for what a dropped table leaves behind: a statement that started before
 * the drop keeps reading the table until it is done.
 *
 * Generations number the versions of what is published. A reader
 * [`pin`](SnapshotPins::pin)s the current generation and reads that version; a writer
 * [`publish`](SnapshotPins::publish)es the next one. What the new version replaced (the
 * files of a dropped table, the rows of a dropped `MemoryStore` table) may still be in use by
 * readers of older generations, so the writer [`retire`](SnapshotPins::retire)s it with a
 * cleanup, and the cleanup runs once the last reader of an older generation unpins.
 *
 * Cleanups run on the thread that releases the last blocking pin (or on the retiring
 * thread when nothing blocks), outside any lock, so a cleanup may do I/O and may pin or
 * retire again.
 *
 * # Examples
 *
 * ```
 * use std::sync::atomic::{AtomicBool, Ordering};
 * use std::sync::Arc;
 * use coordinator_snapshot::SnapshotPins;
 *
 * let pins = SnapshotPins::new();
 * let reader = pins.pin(); // reads generation 0
 * let replaced_at = pins.publish(); // generation 1 replaces a file of generation 0
 * let removed = Arc::new(AtomicBool::new(false));
 * let flag = Arc::clone(&removed);
 * pins.retire(replaced_at, move || flag.store(true, Ordering::SeqCst));
 * assert!(!removed.load(Ordering::SeqCst)); // the reader may still read it
 * drop(reader);
 * assert!(removed.load(Ordering::SeqCst));
 * ```
 */

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/** A cleanup waiting for the readers of older generations. */
type Cleanup = Box<dyn FnOnce() + Send>;

/** What a [`PinSlot`] holds while it pins nothing. */
const NO_PIN: u64 = u64::MAX;

/**
 * The generations of one published thing (a table, an engine's whole state) and the
 * readers pinning them. Shared by its readers and writers through an `Arc`.
 *
 * A connection pins through a [`PinSlot`] of its own, one atomic the set reads when a
 * cleanup waits, so taking and letting go of a pin touches no lock and no memory another
 * reader writes: every statement pins, and readers on many threads would otherwise queue
 * on one lock (the throughput benchmark found point reads past four threads slower than
 * at four). The pins of [`pin`](SnapshotPins::pin) and [`pin_at`](SnapshotPins::pin_at),
 * for what outlives a statement (a background task), are counted under the lock.
 */
#[derive(Default)]
pub struct SnapshotPins {
    /** The current generation: what a new reader pins. Advanced by [`publish`](SnapshotPins::publish). */
    generation: AtomicU64,
    /**
     * How many cleanups wait in `state`: a slot that unpins while none waits takes no
     * lock. Changed only under the lock.
     */
    waiting: AtomicUsize,
    state: Mutex<PinState>,
}

#[derive(Default)]
struct PinState {
    /** How many [`SnapshotPin`]s pin each generation; only generations with readers are present. */
    pins: BTreeMap<u64, usize>,
    /** The [`PinSlot`]s of the set: each the generation it pins, or [`NO_PIN`]. */
    slots: Vec<Arc<AtomicU64>>,
    /**
     * Cleanups by the generation that replaced what they remove: each runs once no reader
     * pins a generation below its key.
     */
    retired: Vec<(u64, Cleanup)>,
}

impl PinState {
    /** The oldest generation a reader pins, of the counted pins and the slots. */
    fn oldest(&self) -> Option<u64> {
        let counted = self.pins.keys().next().copied();
        // SeqCst: ordered after the `waiting` store of `retire`, so a slot that unpins
        // concurrently is either seen unpinned here or sees the cleanup waiting.
        let slots = self
            .slots
            .iter()
            .map(|slot| slot.load(Ordering::SeqCst))
            .filter(|&g| g != NO_PIN)
            .min();
        counted.into_iter().chain(slots).min()
    }
}

impl std::fmt::Debug for SnapshotPins {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.state();
        let slots: Vec<u64> = state
            .slots
            .iter()
            .map(|slot| slot.load(Ordering::SeqCst))
            .filter(|&g| g != NO_PIN)
            .collect();
        f.debug_struct("SnapshotPins")
            .field("generation", &self.generation())
            .field("pins", &state.pins)
            .field("slots", &slots)
            .field("retired", &state.retired.len())
            .finish()
    }
}

impl SnapshotPins {
    /** A new set at generation 0 with no readers. */
    pub fn new() -> Arc<SnapshotPins> {
        Arc::default()
    }

    /**
     * The state, locked. Every change is one step, so a panic in another thread cannot
     * leave it half-done and a poisoned lock is taken over.
     */
    fn state(&self) -> MutexGuard<'_, PinState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /** The current generation. */
    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
    }

    /**
     * A slot for one reader (a connection's view of the database) to pin through without
     * the set's lock; it pins nothing yet.
     *
     * # Examples
     *
     * ```
     * use coordinator_snapshot::SnapshotPins;
     *
     * let pins = SnapshotPins::new();
     * let slot = pins.slot();
     * assert_eq!(slot.pin(), 0);
     * assert_eq!(pins.readers(), 1);
     * slot.unpin();
     * assert_eq!(pins.readers(), 0);
     * ```
     */
    pub fn slot(self: &Arc<Self>) -> PinSlot {
        let slot = Arc::new(AtomicU64::new(NO_PIN));
        self.state().slots.push(Arc::clone(&slot));
        PinSlot {
            pins: Arc::clone(self),
            slot,
        }
    }

    /**
     * Pin the current generation for a reader.
     *
     * # Returns
     *
     * The pin; the reader reads [`SnapshotPin::generation`] until it drops it.
     */
    pub fn pin(self: &Arc<Self>) -> SnapshotPin {
        let mut state = self.state();
        // Read under the lock: a `retire` that runs after a `publish` this read misses
        // takes the lock after this pin is counted, and finds it.
        let generation = self.generation();
        *state.pins.entry(generation).or_insert(0) += 1;
        SnapshotPin {
            pins: Arc::clone(self),
            generation,
        }
    }

    /**
     * Pin `generation`, an earlier one than the current maybe, for what goes on reading a
     * snapshot taken at it after its reader is done: a background task planned under a
     * connection's snapshot keeps what that snapshot reads until the task ends.
     *
     * The caller must hold a pin at or below `generation` (the connection's own): then no
     * cleanup that `generation` holds back has run yet, and from now on none does before
     * the new pin goes.
     *
     * # Panics
     *
     * In a debug build, when no pin at or below `generation` is held, or `generation` is
     * past the current one.
     *
     * # Examples
     *
     * ```
     * use coordinator_snapshot::SnapshotPins;
     *
     * let pins = SnapshotPins::new();
     * let reader = pins.pin(); // generation 0
     * pins.publish();
     * let task = pins.pin_at(reader.generation());
     * drop(reader);
     * assert_eq!((task.generation(), pins.readers()), (0, 1));
     * ```
     */
    pub fn pin_at(self: &Arc<Self>, generation: u64) -> SnapshotPin {
        let mut state = self.state();
        debug_assert!(
            generation <= self.generation(),
            "a pin of generation {generation} past the current one"
        );
        debug_assert!(
            state.oldest().is_some_and(|oldest| oldest <= generation),
            "a pin of generation {generation} without a pin at or below it"
        );
        *state.pins.entry(generation).or_insert(0) += 1;
        SnapshotPin {
            pins: Arc::clone(self),
            generation,
        }
    }

    /**
     * Publish the next generation: readers that pin from now on read it.
     *
     * # Returns
     *
     * The new generation, which [`retire`](SnapshotPins::retire) takes for what it
     * replaced.
     */
    pub fn publish(&self) -> u64 {
        self.generation.fetch_add(1, Ordering::SeqCst) + 1
    }

    /**
     * Run `cleanup` once no reader pins a generation older than `replaced_at`: the
     * generation whose publication made what `cleanup` removes unreachable. Runs it now
     * when no such reader exists.
     *
     * # Arguments
     *
     * * `replaced_at` - The generation that no longer contains what `cleanup` removes.
     * * `cleanup` - Removes it (deletes files, frees memory).
     */
    pub fn retire(&self, replaced_at: u64, cleanup: impl FnOnce() + Send + 'static) {
        let ready = {
            let mut state = self.state();
            state.retired.push((replaced_at, Box::new(cleanup)));
            // Announced before the slots are read (in `ready`): a slot that unpins
            // meanwhile either is seen unpinned or sees the cleanup waiting and runs it.
            self.waiting.store(state.retired.len(), Ordering::SeqCst);
            self.ready(&mut state)
        };
        ready.into_iter().for_each(|cleanup| cleanup());
    }

    /**
     * Run `cleanup` once every reader that pinned before this call has unpinned: publish
     * the next generation and [`retire`](SnapshotPins::retire) `cleanup` at it. Runs it
     * now when no reader pins.
     *
     * For a writer that has just committed the version that stops naming what `cleanup`
     * removes: a reader that pins from now on starts after that commit, and so never
     * reads what is removed. The caller must call it only after the commit, never
     * before, or a reader that pins in between would see the old version unprotected.
     *
     * # Examples
     *
     * ```
     * use std::sync::atomic::{AtomicBool, Ordering};
     * use std::sync::Arc;
     * use coordinator_snapshot::SnapshotPins;
     *
     * let pins = SnapshotPins::new();
     * let reader = pins.pin(); // a transaction that began before the commit
     * let removed = Arc::new(AtomicBool::new(false));
     * let flag = Arc::clone(&removed);
     * pins.retire_after_readers(move || flag.store(true, Ordering::SeqCst));
     * let later = pins.pin(); // began after it: does not hold the cleanup back
     * assert!(!removed.load(Ordering::SeqCst));
     * drop(reader);
     * assert!(removed.load(Ordering::SeqCst));
     * # drop(later);
     * ```
     */
    pub fn retire_after_readers(&self, cleanup: impl FnOnce() + Send + 'static) {
        let replaced_at = self.publish();
        self.retire(replaced_at, cleanup);
    }

    /** How many readers pin a generation now. */
    pub fn readers(&self) -> usize {
        let state = self.state();
        let slots = state
            .slots
            .iter()
            .filter(|slot| slot.load(Ordering::SeqCst) != NO_PIN)
            .count();
        state.pins.values().sum::<usize>() + slots
    }

    /**
     * Take the cleanups no reader blocks any more from `state`, the set's state, locked.
     */
    fn ready(&self, state: &mut PinState) -> Vec<Cleanup> {
        let oldest = state.oldest().unwrap_or(u64::MAX);
        let mut ready = Vec::new();
        let mut i = 0;
        while i < state.retired.len() {
            if state.retired[i].0 <= oldest {
                ready.push(state.retired.swap_remove(i).1);
            } else {
                i += 1;
            }
        }
        self.waiting.store(state.retired.len(), Ordering::SeqCst);
        ready
    }

    /** Let go of a counted pin of `generation`, and run the cleanups it held back. */
    fn unpin(&self, generation: u64) {
        let ready = {
            let mut state = self.state();
            if let Some(count) = state.pins.get_mut(&generation) {
                *count -= 1;
                if *count == 0 {
                    state.pins.remove(&generation);
                }
            }
            self.ready(&mut state)
        };
        ready.into_iter().for_each(|cleanup| cleanup());
    }

    /** Run the cleanups a slot that let go of its pin held back, if any waits. */
    fn slot_unpinned(&self) {
        // SeqCst, after the slot's store: see `retire`.
        if self.waiting.load(Ordering::SeqCst) == 0 {
            return;
        }
        let ready = self.ready(&mut self.state());
        ready.into_iter().for_each(|cleanup| cleanup());
    }
}

/**
 * One reader's place in a [`SnapshotPins`]: it pins one generation at a time, and pins and
 * unpins without the set's lock, writing an atomic of its own. Made by
 * [`SnapshotPins::slot`] once per connection and database, and dropped with it.
 *
 * A pin stores the current generation in the slot and reads the generation again; a
 * cleanup announces itself and then reads the slots (all `SeqCst`). So either the
 * cleanup sees the pin, or the pin sees the generation that replaced what the cleanup
 * removes and pins that one instead: no reader keeps a generation whose cleanup has run.
 * An unpin stores [`NO_PIN`] and then runs the cleanups that wait, if any does.
 *
 * # Examples
 *
 * ```
 * use std::sync::atomic::{AtomicBool, Ordering};
 * use std::sync::Arc;
 * use coordinator_snapshot::SnapshotPins;
 *
 * let pins = SnapshotPins::new();
 * let slot = pins.slot();
 * assert_eq!(slot.pin(), 0);
 * let removed = Arc::new(AtomicBool::new(false));
 * let flag = Arc::clone(&removed);
 * pins.retire_after_readers(move || flag.store(true, Ordering::SeqCst));
 * assert!(!removed.load(Ordering::SeqCst)); // the slot pins generation 0
 * slot.unpin();
 * assert!(removed.load(Ordering::SeqCst));
 * assert_eq!(slot.pin(), 1);
 * ```
 */
pub struct PinSlot {
    pins: Arc<SnapshotPins>,
    slot: Arc<AtomicU64>,
}

impl PinSlot {
    /**
     * Pin the current generation.
     *
     * # Returns
     *
     * The generation pinned.
     *
     * # Panics
     *
     * In a debug build, when the slot pins already.
     */
    pub fn pin(&self) -> u64 {
        debug_assert_eq!(
            self.slot.load(Ordering::Relaxed),
            NO_PIN,
            "a slot pins one generation at a time"
        );
        let mut generation = self.pins.generation();
        loop {
            self.slot.store(generation, Ordering::SeqCst);
            // A publication between the read and the store may have retired what
            // `generation` reads, with a `retire` that read the slots before the store:
            // pin the newer generation then. Its cleanups run only past it.
            let now = self.pins.generation();
            if now == generation {
                return generation;
            }
            generation = now;
        }
    }

    /** Let go of the pin, if one is held, and run the cleanups it held back. */
    pub fn unpin(&self) {
        if self.slot.swap(NO_PIN, Ordering::SeqCst) != NO_PIN {
            self.pins.slot_unpinned();
        }
    }

    /** The generation pinned, if any. */
    pub fn pinned(&self) -> Option<u64> {
        let generation = self.slot.load(Ordering::Relaxed);
        (generation != NO_PIN).then_some(generation)
    }

    /** The set the slot pins in. */
    pub fn pins(&self) -> &Arc<SnapshotPins> {
        &self.pins
    }
}

impl std::fmt::Debug for PinSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PinSlot")
            .field("pinned", &self.pinned())
            .finish()
    }
}

impl Drop for PinSlot {
    fn drop(&mut self) {
        self.unpin();
        self.pins
            .state()
            .slots
            .retain(|slot| !Arc::ptr_eq(slot, &self.slot));
    }
}

/** A reader's pin of one generation; released when dropped. */
#[derive(Debug)]
pub struct SnapshotPin {
    pins: Arc<SnapshotPins>,
    generation: u64,
}

impl SnapshotPin {
    /** The generation the reader reads. */
    pub fn generation(&self) -> u64 {
        self.generation
    }
}

impl Drop for SnapshotPin {
    fn drop(&mut self) {
        self.pins.unpin(self.generation);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /** A counter a cleanup bumps, and a cleanup that bumps it. */
    fn counter() -> (Arc<AtomicUsize>, impl Fn() -> Box<dyn FnOnce() + Send>) {
        let count = Arc::new(AtomicUsize::new(0));
        let c = Arc::clone(&count);
        (count, move || {
            let c = Arc::clone(&c);
            Box::new(move || {
                c.fetch_add(1, Ordering::SeqCst);
            })
        })
    }

    #[test]
    fn cleanup_runs_at_once_without_readers() {
        let pins = SnapshotPins::new();
        let (count, cleanup) = counter();
        let at = pins.publish();
        pins.retire(at, cleanup());
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn cleanup_waits_for_every_older_reader() {
        let pins = SnapshotPins::new();
        let (count, cleanup) = counter();
        let old1 = pins.pin();
        let old2 = pins.pin();
        let g1 = pins.publish();
        let mid = pins.pin(); // generation 1
        let g2 = pins.publish();
        let new = pins.pin(); // generation 2
        pins.retire(g2, cleanup()); // replaced by generation 2: blocked by readers of 0 and 1
        pins.retire(g1, cleanup()); // replaced by generation 1: blocked by readers of 0
        assert_eq!(pins.readers(), 4);
        drop(old1);
        assert_eq!(count.load(Ordering::SeqCst), 0);
        drop(old2);
        assert_eq!(
            count.load(Ordering::SeqCst),
            1,
            "the generation-1 replacement is free"
        );
        drop(new); // a reader of the new generation never blocks
        assert_eq!(count.load(Ordering::SeqCst), 1);
        drop(mid);
        assert_eq!(count.load(Ordering::SeqCst), 2);
        assert_eq!(pins.readers(), 0);
    }

    #[test]
    fn readers_of_the_current_generation_do_not_block_its_replacement_later() {
        let pins = SnapshotPins::new();
        let (count, cleanup) = counter();
        let reader = pins.pin();
        assert_eq!(reader.generation(), 0);
        pins.retire(0, cleanup()); // nothing older than generation 0
        assert_eq!(count.load(Ordering::SeqCst), 1);
        drop(reader);
    }

    #[test]
    fn a_cleanup_may_use_the_pins_again() {
        let pins = SnapshotPins::new();
        let reader = pins.pin();
        let at = pins.publish();
        let inner = Arc::clone(&pins);
        let (count, cleanup) = counter();
        let nested = cleanup();
        pins.retire(at, move || {
            let p = inner.pin(); // no deadlock: cleanups run outside the lock
            drop(p);
            inner.retire(0, nested);
        });
        drop(reader);
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_slot_pins_the_current_generation_and_holds_back_its_cleanups() {
        let pins = SnapshotPins::new();
        let (count, cleanup) = counter();
        let slot = pins.slot();
        assert_eq!(
            (slot.pinned(), pins.readers()),
            (None, 0),
            "a new slot pins nothing"
        );
        assert_eq!(slot.pin(), 0);
        assert_eq!((slot.pinned(), pins.readers()), (Some(0), 1));
        let at = pins.publish();
        pins.retire(at, cleanup());
        assert_eq!(
            count.load(Ordering::SeqCst),
            0,
            "the slot reads generation 0"
        );
        slot.unpin();
        assert_eq!(count.load(Ordering::SeqCst), 1);
        slot.unpin(); // pins nothing: a no-op
        assert_eq!(slot.pin(), 1);
        pins.retire(1, cleanup()); // nothing older than generation 1
        assert_eq!(count.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn a_slot_dropped_while_pinning_runs_the_cleanups_and_leaves_the_set() {
        let pins = SnapshotPins::new();
        let (count, cleanup) = counter();
        let slot = pins.slot();
        slot.pin();
        let at = pins.publish();
        pins.retire(at, cleanup());
        drop(slot);
        assert_eq!(count.load(Ordering::SeqCst), 1);
        assert!(
            pins.state().slots.is_empty(),
            "a dropped slot is no longer read"
        );
    }

    #[test]
    fn a_counted_pin_may_extend_a_slot_pin() {
        let pins = SnapshotPins::new();
        let (count, cleanup) = counter();
        let slot = pins.slot();
        let generation = slot.pin();
        pins.publish();
        // A background task planned under the slot's snapshot keeps it past the statement.
        let task = pins.pin_at(generation);
        slot.unpin();
        let at = pins.publish();
        pins.retire(at, cleanup());
        assert_eq!(
            count.load(Ordering::SeqCst),
            0,
            "the task reads generation 0"
        );
        drop(task);
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    /**
     * Readers pin through slots on many threads while a writer publishes and retires
     * each generation's object: no reader ever finds the object of the generation it pins
     * removed. A pin that stored a generation without reading it again would, once a
     * `retire` read the slots between its read and its store.
     */
    #[test]
    fn a_slot_never_keeps_a_generation_whose_cleanup_ran() {
        use std::sync::RwLock;
        use std::sync::atomic::AtomicBool;
        const PUBLICATIONS: usize = if cfg!(miri) { 200 } else { 20_000 };
        let pins = SnapshotPins::new();
        let objects = Arc::new(RwLock::new(vec![Arc::new(AtomicBool::new(true))]));
        let done = Arc::new(AtomicBool::new(false));
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let (pins, objects, done) =
                    (Arc::clone(&pins), Arc::clone(&objects), Arc::clone(&done));
                std::thread::spawn(move || {
                    let slot = pins.slot();
                    let mut reads = 0u64;
                    while !done.load(Ordering::SeqCst) {
                        let generation = slot.pin();
                        let object = Arc::clone(&objects.read().unwrap()[generation as usize]);
                        assert!(
                            object.load(Ordering::SeqCst),
                            "generation {generation} is pinned but removed"
                        );
                        std::hint::spin_loop();
                        assert!(
                            object.load(Ordering::SeqCst),
                            "generation {generation} was removed while pinned"
                        );
                        slot.unpin();
                        reads += 1;
                    }
                    reads
                })
            })
            .collect();
        for _ in 0..PUBLICATIONS {
            let old = Arc::clone(objects.read().unwrap().last().unwrap());
            objects
                .write()
                .unwrap()
                .push(Arc::new(AtomicBool::new(true)));
            let at = pins.publish();
            pins.retire(at, move || old.store(false, Ordering::SeqCst));
        }
        done.store(true, Ordering::SeqCst);
        let reads: u64 = readers.into_iter().map(|r| r.join().unwrap()).sum();
        assert!(reads > 0);
        let removed = objects
            .read()
            .unwrap()
            .iter()
            .filter(|o| !o.load(Ordering::SeqCst))
            .count();
        assert_eq!(
            removed, PUBLICATIONS,
            "every replaced generation is removed once its readers are gone"
        );
        assert_eq!(pins.readers(), 0);
    }

    #[test]
    fn pins_work_across_threads() {
        let pins = SnapshotPins::new();
        let (count, cleanup) = counter();
        let readers: Vec<_> = (0..8).map(|_| pins.pin()).collect();
        let at = pins.publish();
        pins.retire(at, cleanup());
        let handles: Vec<_> = readers
            .into_iter()
            .map(|r| std::thread::spawn(move || drop(r)))
            .collect();
        handles.into_iter().for_each(|h| h.join().unwrap());
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }
}
