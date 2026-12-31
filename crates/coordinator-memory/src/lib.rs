/*!
 * Explicit memory budgets for statements and the process. A statement tracker can have
 * a process tracker as its parent: every reservation charges both, atomically from the
 * caller's point of view, and every release returns the same bytes to both.
 */

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use coordinator_types::{Error, ErrorCode, Result, Value, value_bytes};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Query,
    Server,
}

#[derive(Debug)]
struct Budget {
    used: AtomicU64,
    peak: AtomicU64,
    spillable: AtomicU64,
    limit: AtomicU64,
    kind: Kind,
    tracked: bool,
    parent: Option<MemoryTracker>,
}

/** A shared explicit memory budget, optionally linked to a parent budget. */
#[derive(Debug, Clone)]
pub struct MemoryTracker(Arc<Budget>);

impl MemoryTracker {
    /** A tracked query budget of `limit` bytes; 0 is unlimited but still measured. */
    pub fn new(limit: u64) -> Self {
        Self::make(limit, Kind::Query, None, true)
    }

    /** A process-wide server budget of `limit` bytes; 0 is unlimited. */
    pub fn new_server(limit: u64) -> Self {
        Self::make(limit, Kind::Server, None, true)
    }

    /** A tracked query budget that also charges every reservation to `parent`. */
    pub fn with_parent(limit: u64, parent: &MemoryTracker) -> Self {
        Self::make(limit, Kind::Query, Some(parent.clone()), true)
    }

    fn make(limit: u64, kind: Kind, parent: Option<MemoryTracker>, tracked: bool) -> Self {
        Self(Arc::new(Budget {
            used: AtomicU64::new(0),
            peak: AtomicU64::new(0),
            spillable: AtomicU64::new(0),
            limit: AtomicU64::new(limit),
            kind,
            tracked,
            parent,
        }))
    }

    /** An untracked budget for standalone operators outside a running statement. */
    pub fn unlimited() -> Self {
        Self::make(0, Kind::Query, None, false)
    }

    /** The bytes currently charged to this tracker, excluding its parent. */
    pub fn used(&self) -> u64 {
        self.0.used.load(Ordering::Relaxed)
    }

    /** The highest byte count charged to this tracker so far. */
    pub fn peak(&self) -> u64 {
        self.0.peak.load(Ordering::Relaxed)
    }

    /** Bytes held by operators that can currently spill them to disk. */
    pub fn spillable(&self) -> u64 {
        self.0.spillable.load(Ordering::Relaxed)
    }

    /** This tracker's own limit, not its parent's. Zero is unlimited. */
    pub fn limit(&self) -> u64 {
        self.0.limit.load(Ordering::Acquire)
    }

    /**
     * Dynamically update this tracker's hard limit in bytes (`0` = unlimited).
     *
     * Existing reservations remain valid; subsequent reservations enforce the new
     * limit immediately without restarting the process.
     */
    pub fn set_limit(&self, limit: u64) {
        self.0.limit.store(limit, Ordering::Release);
    }

    /** Whether reservations update counters. */
    pub fn counts(&self) -> bool {
        self.0.tracked
    }

    fn add_spillable(&self, bytes: u64) {
        if self.counts() {
            self.0.spillable.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    fn release_spillable(&self, bytes: u64) {
        if self.counts() {
            self.0.spillable.fetch_sub(bytes, Ordering::Relaxed);
        }
    }

    /**
     * Reserve `bytes` here and in the parent, rolling back the local charge when the
     * parent refuses it.
     *
     * # Errors
     *
     * `QUERY_MEMORY_LIMIT_EXCEEDED` or `SERVER_MEMORY_LIMIT_EXCEEDED` according to the
     * budget that would be exceeded. No bytes remain charged to either budget on error.
     */
    pub fn reserve(&self, bytes: u64) -> Result<()> {
        if bytes == 0 || !self.counts() {
            return Ok(());
        }
        let now = self.reserve_own(bytes)?;
        if let Some(parent) = &self.0.parent
            && let Err(error) = parent.reserve(bytes)
        {
            self.release_own(bytes);
            return Err(error);
        }
        self.0.peak.fetch_max(now, Ordering::Relaxed);
        Ok(())
    }

    fn reserve_own(&self, bytes: u64) -> Result<u64> {
        let budget = &self.0;
        let limit = budget.limit.load(Ordering::Acquire);
        let prev = budget.used.fetch_add(bytes, Ordering::Relaxed);
        let overflow = prev.checked_add(bytes).is_none();
        let now = prev.saturating_add(bytes);
        if overflow || (limit != 0 && now > limit) {
            budget.used.fetch_sub(bytes, Ordering::Relaxed);
            let (code, message) = match budget.kind {
                Kind::Query => (
                    ErrorCode::QueryMemoryLimitExceeded,
                    format!(
                        "memory limit (for query) exceeded: would use {now} bytes, maximum: {limit} bytes"
                    ),
                ),
                Kind::Server => (
                    ErrorCode::ServerMemoryLimitExceeded,
                    format!(
                        "memory limit (for server) exceeded: would use {now} bytes, maximum: {limit} bytes"
                    ),
                ),
            };
            return Err(Error::new(code, message));
        }
        Ok(now)
    }

    fn reserve_ahead(&self, bytes: u64, ahead: u64) -> Result<u64> {
        if bytes == 0 || !self.counts() {
            return Ok(0);
        }
        let budget = &self.0;
        let limit = budget.limit.load(Ordering::Acquire);
        let (taken, now) = if ahead > 0
            && let Some(with_ahead) = bytes.checked_add(ahead)
            && budget
                .used
                .load(Ordering::Relaxed)
                .checked_add(with_ahead)
                .is_some_and(|candidate| candidate <= limit)
        {
            let prev = budget.used.fetch_add(with_ahead, Ordering::Relaxed);
            if let Some(now) = prev.checked_add(with_ahead)
                && now <= limit
            {
                (with_ahead, now)
            } else {
                budget.used.fetch_sub(with_ahead, Ordering::Relaxed);
                let now = self.reserve_own(bytes)?;
                (bytes, now)
            }
        } else {
            let now = self.reserve_own(bytes)?;
            (bytes, now)
        };
        if let Some(parent) = &budget.parent
            && let Err(error) = parent.reserve(taken)
        {
            self.release_own(taken);
            if taken > bytes {
                self.reserve(bytes)?;
                return Ok(bytes);
            }
            return Err(error);
        }
        budget.peak.fetch_max(now, Ordering::Relaxed);
        Ok(taken)
    }

    /** Release `bytes` here and in the parent. */
    pub fn release(&self, bytes: u64) {
        if bytes == 0 || !self.counts() {
            return;
        }
        self.release_own(bytes);
        if let Some(parent) = &self.0.parent {
            parent.release(bytes);
        }
    }

    fn release_own(&self, bytes: u64) {
        self.0.used.fetch_sub(bytes, Ordering::Relaxed);
    }
}

impl Default for MemoryTracker {
    fn default() -> Self {
        Self::unlimited()
    }
}

/** The largest batch a parallel worker may reserve before charging its exact size. */
pub const BATCH_BYTES: u64 = 4 << 20;

/** Bytes one operator holds against a statement tracker and its parent. */
#[derive(Debug)]
pub struct Reservation {
    tracker: MemoryTracker,
    bytes: u64,
    taken: u64,
    ahead: u64,
    spillable: bool,
}

impl Reservation {
    /** An empty reservation charged for every change immediately. */
    pub fn new(tracker: &MemoryTracker) -> Self {
        Self::make(tracker, 0, false)
    }

    /** An empty reservation that takes up to [`BATCH_BYTES`] ahead when available. */
    pub fn batched(tracker: &MemoryTracker) -> Self {
        Self::make(tracker, BATCH_BYTES, false)
    }

    /** An empty reservation whose live bytes can spill to disk. */
    pub fn spillable(tracker: &MemoryTracker) -> Self {
        Self::make(tracker, 0, true)
    }

    /** A batched reservation whose live bytes can spill to disk. */
    pub fn batched_spillable(tracker: &MemoryTracker) -> Self {
        Self::make(tracker, BATCH_BYTES, true)
    }

    fn make(tracker: &MemoryTracker, ahead: u64, spillable: bool) -> Self {
        Self {
            tracker: tracker.clone(),
            bytes: 0,
            taken: 0,
            ahead,
            spillable,
        }
    }

    /**
     * Hold `bytes` more.
     *
     * # Errors
     *
     * The query or server memory-limit error of the budget that cannot take `bytes`.
     */
    pub fn grow(&mut self, bytes: u64) -> Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        if !self.tracker.counts() {
            self.bytes = self.bytes.saturating_add(bytes);
            return Ok(());
        }
        let Some(held) = self.bytes.checked_add(bytes) else {
            // `self.tracker.used() >= self.taken >= self.bytes`, so reserving `bytes`
            // is guaranteed to fail cleanly with the tracker's memory-limit error code.
            self.tracker.reserve(bytes)?;
            unreachable!("overflowing reservation must be rejected by MemoryTracker::reserve");
        };
        if held > self.taken {
            self.taken += self.tracker.reserve_ahead(held - self.taken, self.ahead)?;
        }
        self.bytes = held;
        if self.spillable {
            self.tracker.add_spillable(bytes);
        }
        Ok(())
    }

    /** Hold `bytes` fewer, at most the current amount. */
    pub fn shrink(&mut self, bytes: u64) {
        let released = bytes.min(self.bytes);
        self.bytes -= released;
        if self.spillable {
            self.tracker.release_spillable(released);
        }
        if self.taken.saturating_sub(self.bytes) > self.ahead {
            self.settle();
        }
    }

    /** Release capacity taken ahead of the exact held size. */
    pub fn settle(&mut self) {
        self.tracker.release(self.taken.saturating_sub(self.bytes));
        self.taken = self.taken.min(self.bytes);
    }

    /** The exact bytes held by this reservation. */
    /** The hard limit of the memory tracker backing this reservation. */
    pub fn limit(&self) -> u64 {
        self.tracker.limit()
    }

    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /** Whether measuring operator sizes can affect a memory limit. */
    pub fn counts(&self) -> bool {
        self.tracker.counts()
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.spillable {
            self.tracker.release_spillable(self.bytes);
        }
        self.tracker.release(self.taken);
    }
}

/** The vector and heap bytes retained by one row of values. */
pub fn row_bytes(row: &[Value]) -> u64 {
    (size_of::<Vec<Value>>() + row.iter().map(value_bytes).sum::<usize>()) as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_parent_refusal_rolls_back_the_query_charge() {
        let server = MemoryTracker::new_server(100);
        let query = MemoryTracker::with_parent(1000, &server);
        query.reserve(60).unwrap();
        let error = query.reserve(60).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::ServerMemoryLimitExceeded);
        assert_eq!((query.used(), server.used()), (60, 60));
        query.release(60);
        assert_eq!((query.used(), server.used()), (0, 0));
    }

    #[test]
    fn a_query_refusal_never_charges_the_parent() {
        let server = MemoryTracker::new_server(1000);
        let query = MemoryTracker::with_parent(100, &server);
        let error = query.reserve(101).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::QueryMemoryLimitExceeded);
        assert_eq!((query.used(), server.used()), (0, 0));
    }

    #[test]
    fn unlimited_queries_are_tracked_but_standalone_ones_are_not() {
        let server = MemoryTracker::new_server(100);
        let query = MemoryTracker::with_parent(0, &server);
        query.reserve(100).unwrap();
        assert_eq!((query.used(), server.used()), (100, 100));
        query.release(100);
        assert_eq!((query.used(), server.used()), (0, 0));
        let unlimited = MemoryTracker::unlimited();
        let _ = unlimited.reserve(u64::MAX);
        assert_eq!(unlimited.used(), 0);
        let nested = MemoryTracker::with_parent(0, &unlimited);
        nested.reserve(1).unwrap();
        assert_eq!((nested.used(), unlimited.used()), (1, 0));
    }

    #[test]
    fn reservations_release_both_budgets() {
        let server = MemoryTracker::new_server(1000);
        let query = MemoryTracker::with_parent(1000, &server);
        let mut held = Reservation::new(&query);
        held.grow(100).unwrap();
        drop(held);
        assert_eq!((query.used(), server.used()), (0, 0));
    }

    #[test]
    fn spillable_reservations_track_live_bytes_only() {
        let memory = MemoryTracker::new(0);
        let mut held = Reservation::batched_spillable(&memory);
        held.grow(100).unwrap();
        assert_eq!((memory.used(), memory.spillable()), (100, 100));
        held.shrink(30);
        assert_eq!((memory.used(), memory.spillable()), (100, 70));
        held.settle();
        assert_eq!((memory.used(), memory.spillable()), (70, 70));
        drop(held);
        assert_eq!((memory.used(), memory.spillable()), (0, 0));
    }

    #[test]
    fn batched_reservation_falls_back_to_exact_bytes_when_parent_rejects_ahead_batch() {
        let server = MemoryTracker::new_server(1024);
        let query = MemoryTracker::with_parent(BATCH_BYTES * 4, &server);
        let mut held = Reservation::batched(&query);
        held.grow(512).unwrap();
        assert_eq!((query.used(), server.used(), held.bytes()), (512, 512, 512));
        assert_eq!(query.peak(), 512);
        drop(held);
        assert_eq!((query.used(), server.used()), (0, 0));
    }

    #[test]
    fn parent_refusal_does_not_inflate_query_peak() {
        let server = MemoryTracker::new_server(100);
        let query = MemoryTracker::with_parent(10_000, &server);
        query.reserve(40).unwrap();
        let err = query.reserve(5_000).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ServerMemoryLimitExceeded);
        assert_eq!(query.used(), 40);
        assert_eq!(query.peak(), 40);
        query.release(40);
    }

    #[test]
    fn reserve_ahead_and_grow_reject_u64_overflow_without_wrapping() {
        let query = MemoryTracker::new(u64::MAX);
        let mut held = Reservation::batched(&query);
        let initial = u64::MAX - 1024;
        held.grow(initial).unwrap();
        assert_eq!(query.used(), initial);
        let err = held.grow(2048).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::QueryMemoryLimitExceeded);
        assert_eq!(query.used(), initial);
        assert_eq!(held.bytes(), initial);
        drop(held);
        assert_eq!(query.used(), 0);
    }

    #[test]
    fn set_limit_updates_budget_dynamically_for_subsequent_reservations() {
        let server = MemoryTracker::new_server(100);
        server.reserve(80).unwrap();
        assert_eq!(
            server.reserve(30).unwrap_err().error_code(),
            ErrorCode::ServerMemoryLimitExceeded
        );

        // Raising the limit allows the previously rejected reservation immediately.
        server.set_limit(200);
        assert_eq!(server.limit(), 200);
        server.reserve(30).unwrap();
        assert_eq!(server.used(), 110);

        // Lowering below currently held bytes preserves existing reservations and blocks new ones.
        server.set_limit(50);
        assert_eq!(
            server.reserve(1).unwrap_err().error_code(),
            ErrorCode::ServerMemoryLimitExceeded
        );

        // Setting 0 disables the cap (unlimited).
        server.set_limit(0);
        server.reserve(500).unwrap();
        server.release(610);
        assert_eq!(server.used(), 0);
    }
}
