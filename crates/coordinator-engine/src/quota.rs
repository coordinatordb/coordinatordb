/*!
 * Per-user query concurrency limiting ([`UserConcurrencyTracker`]) and time-windowed
 * resource quota enforcement ([`QuotaTracker`]) for SQL RBAC Wave 2.
 *
 * # Ownership & Cycle Safety
 *
 * Both trackers are stored inside `FileStore::caches()` via [`UserConcurrencyTracker::of`]
 * and [`QuotaTracker::of`]. Neither holds a reference back to `FileStore`, `ServerContext`,
 * or `AccessStore`, guaranteeing zero `Arc` reference cycles.
 *
 * # Memory Bounding
 *
 * - [`UserConcurrencyTracker`] removes a user's map entry as soon as their active count
 *   returns to `0` on [`UserConcurrencyGuard::drop`].
 * - [`QuotaTracker`] caps tracked `(quota_name, quota_key, duration_secs)` buckets at
 *   [`MAX_QUOTA_BUCKETS`], evicting expired windows first and oldest-touched buckets if
 *   the cap is still reached.
 */

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use coordinator_catalog::access::{
    AccessSnapshot, QuotaInterval, QuotaIntervalMode, QuotaKeyType, QuotaLimits, QuotaRecord,
};
use coordinator_exec::QuotaLiveBudget;
use coordinator_files::FileStore;
use coordinator_system::SystemQuotaUsage;
use coordinator_types::{Error, ErrorCode, Result};

/** Maximum distinct `(quota_name, quota_key, duration_secs)` buckets kept in memory. */
const MAX_QUOTA_BUCKETS: usize = 16_384;

/** Return current UTC Unix timestamp in milliseconds. */
pub(crate) fn now_utc_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

// --- Per-User Concurrency Guard -----------------------------------------------

/**
 * Shared tracker enforcing `max_concurrent_queries` per authenticated username.
 *
 * Stored in `FileStore::caches()` so every connection against the same database shares
 * one concurrency table without any `Arc` cycle.
 */
#[derive(Default)]
pub(crate) struct UserConcurrencyTracker {
    active: Mutex<HashMap<String, u64>>,
}

impl UserConcurrencyTracker {
    /** Return the shared [`UserConcurrencyTracker`] attached to `files`. */
    pub(crate) fn of(files: &dyn FileStore) -> Arc<Self> {
        files.caches().get::<Self>()
    }

    /**
     * Attempt to acquire one execution slot for `user` under `limit`.
     *
     * # Returns
     *
     * - `Ok(None)` when `limit == 0` (unlimited).
     * - `Ok(Some(UserConcurrencyGuard))` when a slot was acquired; dropping the guard
     *   always releases the slot.
     *
     * # Errors
     *
     * - `TOO_MANY_CONCURRENT_QUERIES` (`6013`) - `user` already has `>= limit` active queries.
     */
    pub(crate) fn try_acquire(
        self: &Arc<Self>,
        user: &str,
        limit: u64,
    ) -> Result<Option<UserConcurrencyGuard>> {
        if limit == 0 {
            return Ok(None);
        }
        let mut guard = self.active.lock().unwrap_or_else(PoisonError::into_inner);
        let current = guard.get(user).copied().unwrap_or(0);
        if current >= limit {
            return Err(Error::new(
                ErrorCode::TooManyConcurrentQueries,
                format!("User '{user}' exceeded max_concurrent_queries limit ({limit})"),
            ));
        }
        guard.insert(user.to_owned(), current + 1);
        Ok(Some(UserConcurrencyGuard {
            tracker: Arc::clone(self),
            user: user.to_owned(),
        }))
    }
}

/** RAII guard releasing one per-user concurrency slot on completion, error, cancel, or drop. */
pub(crate) struct UserConcurrencyGuard {
    tracker: Arc<UserConcurrencyTracker>,
    user: String,
}

impl Drop for UserConcurrencyGuard {
    fn drop(&mut self) {
        let mut guard = self
            .tracker
            .active
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(count) = guard.get_mut(&self.user) {
            if *count <= 1 {
                guard.remove(&self.user);
            } else {
                *count -= 1;
            }
        }
    }
}

// --- Resource Quotas State Machine --------------------------------------------

/** Resource metric tracked and capped by a `QUOTA` interval. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QuotaMetric {
    Queries,
    Errors,
    ResultRows,
    ReadRows,
    ExecutionTimeMs,
}

impl QuotaMetric {
    /** Human-readable SQL metric name for error diagnostics. */
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Queries => "queries",
            Self::Errors => "errors",
            Self::ResultRows => "result_rows",
            Self::ReadRows => "read_rows",
            Self::ExecutionTimeMs => "execution_time",
        }
    }
}

/** Accumulated resource usage counters within one active quota window. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct QuotaCounters {
    pub queries: u64,
    pub errors: u64,
    pub result_rows: u64,
    pub read_rows: u64,
    pub execution_time_ms: u64,
}

/** Explicit lifecycle state of one `(quota, key, interval)` accounting window. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum QuotaIntervalState {
    /** Window is currently active: `start_ms <= now_ms < end_ms`. */
    Active {
        start_ms: i64,
        end_ms: i64,
        counters: QuotaCounters,
    },
    /** Window elapsed and will re-open with zeroed counters on the next access. */
    Expired { last_end_ms: i64 },
}

impl QuotaIntervalState {
    /** Transition `self` to an `Active` window covering `now_ms`, resetting counters if expired. */
    fn ensure_active(
        &mut self,
        duration_ms: i64,
        phase_offset_ms: i64,
        now_ms: i64,
    ) -> (&mut QuotaCounters, i64, i64) {
        let needs_rollover = match self {
            Self::Active {
                start_ms, end_ms, ..
            } => now_ms < *start_ms || now_ms >= *end_ms,
            Self::Expired { .. } => true,
        };
        if needs_rollover {
            if let Self::Active { end_ms, .. } = *self {
                *self = Self::Expired {
                    last_end_ms: end_ms,
                };
            }
            let (start_ms, end_ms) = compute_window_bounds(duration_ms, phase_offset_ms, now_ms);
            *self = Self::Active {
                start_ms,
                end_ms,
                counters: QuotaCounters::default(),
            };
        }
        match self {
            Self::Active {
                start_ms,
                end_ms,
                counters,
            } => (counters, *start_ms, *end_ms),
            Self::Expired { .. } => unreachable!("window was just activated"),
        }
    }

    /** Return whether this window is expired relative to `now_ms`. */
    fn is_expired(&self, now_ms: i64) -> bool {
        match self {
            Self::Active { end_ms, .. } => now_ms >= *end_ms,
            Self::Expired { .. } => true,
        }
    }
}

/** Explicit outcome of checking a quota window before or during query execution. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum QuotaCheckOutcome {
    Allowed,
    Exceeded {
        quota_name: String,
        quota_key: String,
        metric: QuotaMetric,
        used: u64,
        limit: u64,
        duration_secs: u64,
        retry_after_ms: u64,
    },
}

impl QuotaCheckOutcome {
    /** Convert an [`Self::Exceeded`] outcome into `ErrorCode::QuotaExceeded` (`6012`). */
    fn into_result(self) -> Result<()> {
        match self {
            Self::Allowed => Ok(()),
            Self::Exceeded {
                quota_name,
                quota_key,
                metric,
                used,
                limit,
                duration_secs,
                retry_after_ms,
            } => {
                let key_note = if quota_key.is_empty() {
                    String::new()
                } else {
                    format!(" (key '{quota_key}')")
                };
                let retry_secs = retry_after_ms.div_ceil(1000);
                Err(Error::new(
                    ErrorCode::QuotaExceeded,
                    format!(
                        "Quota '{quota_name}'{key_note} exceeded for {} ({used}/{limit} in {duration_secs}s interval; retry in {retry_secs}s)",
                        metric.as_str()
                    ),
                ))
            }
        }
    }
}

/** Composite lookup key identifying one quota interval bucket. */
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct QuotaBucketKey {
    quota_name: String,
    quota_generation: u64,
    quota_key: String,
    duration_secs: u64,
}

/** Stored state for one quota interval bucket. */
#[derive(Debug, Clone)]
struct QuotaBucketEntry {
    state: QuotaIntervalState,
    randomized: bool,
    phase_offset_ms: i64,
    last_touched_ms: i64,
}

struct QuotaTrackerInner {
    buckets: BTreeMap<QuotaBucketKey, QuotaBucketEntry>,
}

/**
 * Resolve the accounting bucket key for a [`QuotaKeyType`] given `(user, client_quota_key)`.
 *
 * - `None` -> `""` (one shared bucket across all matched subjects).
 * - `UserName` -> `user`.
 * - `ClientKey` -> `client_quota_key` if non-empty, otherwise fallback to `user`.
 */
pub(crate) fn resolve_quota_key(
    key_type: QuotaKeyType,
    user: &str,
    client_quota_key: &str,
) -> String {
    match key_type {
        QuotaKeyType::None => String::new(),
        QuotaKeyType::UserName => user.to_owned(),
        QuotaKeyType::ClientKey => {
            if client_quota_key.is_empty() {
                user.to_owned()
            } else {
                client_quota_key.to_owned()
            }
        }
    }
}

fn duration_secs_to_ms(duration_secs: u64) -> i64 {
    i64::try_from(duration_secs.saturating_mul(1000))
        .unwrap_or(i64::MAX)
        .max(1000)
}

fn compute_window_bounds(duration_ms: i64, phase_offset_ms: i64, now_ms: i64) -> (i64, i64) {
    let offset = phase_offset_ms.rem_euclid(duration_ms);
    let shifted = now_ms.saturating_sub(offset);
    let start_ms = shifted
        .div_euclid(duration_ms)
        .saturating_mul(duration_ms)
        .saturating_add(offset);
    let end_ms = start_ms.saturating_add(duration_ms);
    (start_ms, end_ms)
}

fn randomized_phase_offset_ms(
    salt: u64,
    quota_name: &str,
    quota_key: &str,
    duration_ms: i64,
) -> i64 {
    // FNV-1a mix with per-instance salt spreads interval boundaries smoothly across clients.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325 ^ salt;
    for byte in quota_name
        .bytes()
        .chain(std::iter::once(0xff))
        .chain(quota_key.bytes())
    {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    let dur_u64 = u64::try_from(duration_ms).unwrap_or(1000).max(1);
    i64::try_from(hash % dur_u64).unwrap_or(0)
}

static TRACKER_SALT_SEQ: AtomicU64 = AtomicU64::new(1);

/**
 * Shared resource quota tracker enforcing `QUOTA` intervals and backing
 * `system.quota_usage` / `SHOW QUOTA`.
 */
pub(crate) struct QuotaTracker {
    salt: u64,
    inner: Mutex<QuotaTrackerInner>,
}

impl Default for QuotaTracker {
    fn default() -> Self {
        let seq = TRACKER_SALT_SEQ.fetch_add(1, Ordering::Relaxed);
        let time_mix = u64::try_from(now_utc_ms()).unwrap_or(0);
        Self {
            salt: time_mix.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ seq,
            inner: Mutex::new(QuotaTrackerInner {
                buckets: BTreeMap::new(),
            }),
        }
    }
}

impl QuotaTracker {
    /** Return the shared [`QuotaTracker`] attached to `files`. */
    pub(crate) fn of(files: &dyn FileStore) -> Arc<Self> {
        files.caches().get::<Self>()
    }

    /**
     * Drop cached interval buckets belonging to `quota_name` (called when a quota is
     * dropped or its intervals/key type are altered).
     */
    pub(crate) fn invalidate_quota(&self, quota_name: &str) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner.buckets.retain(|key, _| key.quota_name != quota_name);
    }

    /**
     * Pre-check all matching `quotas` for a starting query, atomically increment their
     * `queries` counters if allowed, and return a [`QuotaStatementGuard`] plus an optional
     * [`QuotaLiveBudget`] for mid-query enforcement inside [`coordinator_exec::Runtime`].
     *
     * # Errors
     *
     * - `QUOTA_EXCEEDED` (`6012`) - any matching `MAX` interval is already exhausted or
     *   would exceed `max_queries`. No counters are modified when rejected.
     */
    pub(crate) fn begin_query(
        self: &Arc<Self>,
        quotas: &[QuotaRecord],
        user: &str,
        client_quota_key: &str,
        now_ms: i64,
    ) -> Result<Option<(QuotaStatementGuard, Option<Arc<QuotaLiveBudget>>)>> {
        if quotas.is_empty() {
            return Ok(None);
        }

        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let mut touched_keys: Vec<QuotaBucketKey> = Vec::new();
        let mut live_budget = QuotaLiveBudget::default();
        let mut has_live_budget = false;
        let started_at = Instant::now();

        // Phase 1: Ensure buckets are active and validate every limited interval BEFORE mutating.
        for quota in quotas {
            let quota_key = resolve_quota_key(quota.key_type, user, client_quota_key);
            for interval in &quota.intervals {
                let bkey = QuotaBucketKey {
                    quota_name: quota.name.clone(),
                    quota_generation: quota.generation,
                    quota_key: quota_key.clone(),
                    duration_secs: interval.duration_secs,
                };
                let (counters, end_ms) =
                    self.ensure_bucket_mut(&mut inner, &bkey, interval, now_ms);
                let retry_after_ms = u64::try_from(end_ms.saturating_sub(now_ms)).unwrap_or(0);

                if let QuotaIntervalMode::Limited(limits) = &interval.mode {
                    check_pre_query_limits(
                        &quota.name,
                        &quota_key,
                        interval.duration_secs,
                        counters,
                        limits,
                        retry_after_ms,
                    )
                    .into_result()?;

                    if let Some(lim) = limits.max_read_rows {
                        let rem = lim.saturating_sub(counters.read_rows);
                        if live_budget
                            .remaining_read_rows
                            .is_none_or(|existing| rem < existing)
                        {
                            live_budget.remaining_read_rows = Some(rem);
                            live_budget.read_rows_quota = Some(quota.name.clone());
                            has_live_budget = true;
                        }
                    }
                    if let Some(lim) = limits.max_result_rows {
                        let rem = lim.saturating_sub(counters.result_rows);
                        if live_budget
                            .remaining_result_rows
                            .is_none_or(|existing| rem < existing)
                        {
                            live_budget.remaining_result_rows = Some(rem);
                            live_budget.result_rows_quota = Some(quota.name.clone());
                            has_live_budget = true;
                        }
                    }
                    if let Some(lim) = limits.max_execution_time_ms {
                        let rem_ms = lim.saturating_sub(counters.execution_time_ms);
                        // Huge limits can exceed `Instant`'s representable range; treat an
                        // unrepresentable horizon as no finite mid-query deadline rather than
                        // panicking.
                        if let Some(deadline) =
                            started_at.checked_add(Duration::from_millis(rem_ms))
                            && live_budget
                                .execution_deadline
                                .is_none_or(|existing| deadline < existing)
                        {
                            live_budget.execution_deadline = Some(deadline);
                            live_budget.execution_time_quota = Some(quota.name.clone());
                            has_live_budget = true;
                        }
                    }
                }
                touched_keys.push(bkey);
            }
        }

        // Phase 2: All checks passed — atomically record `queries += 1` across active intervals.
        for bkey in &touched_keys {
            if let Some(entry) = inner.buckets.get_mut(bkey) {
                if let QuotaIntervalState::Active { counters, .. } = &mut entry.state {
                    counters.queries = counters.queries.saturating_add(1);
                }
                entry.last_touched_ms = now_ms;
            }
        }
        drop(inner);

        let guard = QuotaStatementGuard {
            tracker: Arc::clone(self),
            buckets: touched_keys,
            started_at,
            state: QuotaGuardState::Active,
        };
        let budget = has_live_budget.then(|| Arc::new(live_budget));
        Ok(Some((guard, budget)))
    }

    /**
     * Record a failed query whose error occurred before [`Self::begin_query`] (for example
     * a syntax error or early authorization failure).
     *
     * `QuotaExceeded` and `TooManyConcurrentQueries` are never charged to `errors`.
     */
    pub(crate) fn record_early_error(
        &self,
        quotas: &[QuotaRecord],
        user: &str,
        client_quota_key: &str,
        error_code: ErrorCode,
        now_ms: i64,
    ) {
        if quotas.is_empty()
            || matches!(
                error_code,
                ErrorCode::QuotaExceeded | ErrorCode::TooManyConcurrentQueries
            )
        {
            return;
        }
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        for quota in quotas {
            let quota_key = resolve_quota_key(quota.key_type, user, client_quota_key);
            for interval in &quota.intervals {
                let bkey = QuotaBucketKey {
                    quota_name: quota.name.clone(),
                    quota_generation: quota.generation,
                    quota_key: quota_key.clone(),
                    duration_secs: interval.duration_secs,
                };
                let (counters, _) = self.ensure_bucket_mut(&mut inner, &bkey, interval, now_ms);
                counters.errors = counters.errors.saturating_add(1);
            }
        }
    }

    /**
     * Apply post-query usage deltas (`read_rows`, `result_rows`, `execution_time_ms`, and
     * optional `errors`) to every bucket captured when the query started.
     */
    fn record_usage(
        &self,
        buckets: &[QuotaBucketKey],
        read_rows: u64,
        result_rows: u64,
        elapsed_ms: u64,
        error_code: Option<ErrorCode>,
        now_ms: i64,
    ) {
        let charge_error = error_code.is_some_and(|code| {
            !matches!(
                code,
                ErrorCode::QuotaExceeded | ErrorCode::TooManyConcurrentQueries
            )
        });
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        for bkey in buckets {
            if let Some(entry) = inner.buckets.get_mut(bkey) {
                let duration_ms = duration_secs_to_ms(bkey.duration_secs);
                let (counters, _, _) =
                    entry
                        .state
                        .ensure_active(duration_ms, entry.phase_offset_ms, now_ms);
                counters.read_rows = counters.read_rows.saturating_add(read_rows);
                counters.result_rows = counters.result_rows.saturating_add(result_rows);
                counters.execution_time_ms = counters.execution_time_ms.saturating_add(elapsed_ms);
                if charge_error {
                    counters.errors = counters.errors.saturating_add(1);
                }
                entry.last_touched_ms = now_ms;
            }
        }
    }

    /**
     * Snapshot live quota interval usage rows for `system.quota_usage` and `SHOW QUOTA`.
     *
     * - When `scoped_user` is `Some(user)`, returns all active windows for quotas applicable
     *   to `user` (and their granted roles) under `user`'s resolved quota key — synthesizing
     *   a fresh zeroed window when the user has not executed a query in the current interval yet.
     * - When `scoped_user` is `None`, returns every currently active tracked bucket belonging
     *   to a live quota definition in `snapshot`.
     */
    pub(crate) fn snapshot_usage(
        &self,
        snapshot: &AccessSnapshot,
        scoped_user: Option<&str>,
        client_quota_key: &str,
        now_ms: i64,
    ) -> Vec<SystemQuotaUsage> {
        let inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let mut rows = Vec::new();

        if let Some(user) = scoped_user {
            let granted_roles: Vec<String> = snapshot.all_granted_roles(user).into_iter().collect();
            for quota in snapshot.quotas.values() {
                if !quota.subjects.matches(user, &granted_roles) {
                    continue;
                }
                let quota_key = resolve_quota_key(quota.key_type, user, client_quota_key);
                for interval in &quota.intervals {
                    let bkey = QuotaBucketKey {
                        quota_name: quota.name.clone(),
                        quota_generation: quota.generation,
                        quota_key: quota_key.clone(),
                        duration_secs: interval.duration_secs,
                    };
                    rows.push(self.build_usage_row(&inner, &bkey, interval, now_ms));
                }
            }
            return rows;
        }

        for (bkey, entry) in &inner.buckets {
            let Some(quota) = snapshot.quotas.get(&bkey.quota_name) else {
                continue;
            };
            if quota.generation != bkey.quota_generation {
                continue;
            }
            let Some(interval) = quota
                .intervals
                .iter()
                .find(|iv| iv.duration_secs == bkey.duration_secs)
            else {
                continue;
            };
            if let QuotaIntervalState::Active {
                start_ms,
                end_ms,
                counters,
            } = &entry.state
                && now_ms >= *start_ms
                && now_ms < *end_ms
            {
                rows.push(format_usage_row(
                    &bkey.quota_name,
                    &bkey.quota_key,
                    *start_ms,
                    *end_ms,
                    interval,
                    counters,
                ));
            }
        }
        rows
    }

    /**
     * Snapshot `SHOW QUOTA [CURRENT]` strictly for the current authenticated session user
     * and their currently active roles (`ActiveRoleSet`).
     */
    pub(crate) fn snapshot_current_user_usage(
        &self,
        quotas: &[QuotaRecord],
        user: &str,
        client_quota_key: &str,
        now_ms: i64,
    ) -> Vec<SystemQuotaUsage> {
        let inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let mut rows = Vec::new();
        for quota in quotas {
            let quota_key = resolve_quota_key(quota.key_type, user, client_quota_key);
            for interval in &quota.intervals {
                let bkey = QuotaBucketKey {
                    quota_name: quota.name.clone(),
                    quota_generation: quota.generation,
                    quota_key: quota_key.clone(),
                    duration_secs: interval.duration_secs,
                };
                rows.push(self.build_usage_row(&inner, &bkey, interval, now_ms));
            }
        }
        rows
    }

    fn build_usage_row(
        &self,
        inner: &QuotaTrackerInner,
        bkey: &QuotaBucketKey,
        interval: &QuotaInterval,
        now_ms: i64,
    ) -> SystemQuotaUsage {
        if let Some(entry) = inner.buckets.get(bkey)
            && let QuotaIntervalState::Active {
                start_ms,
                end_ms,
                counters,
            } = &entry.state
            && now_ms >= *start_ms
            && now_ms < *end_ms
        {
            return format_usage_row(
                &bkey.quota_name,
                &bkey.quota_key,
                *start_ms,
                *end_ms,
                interval,
                counters,
            );
        }
        let duration_ms = duration_secs_to_ms(interval.duration_secs);
        let phase = if interval.randomized {
            randomized_phase_offset_ms(self.salt, &bkey.quota_name, &bkey.quota_key, duration_ms)
        } else {
            0
        };
        let (start_ms, end_ms) = compute_window_bounds(duration_ms, phase, now_ms);
        format_usage_row(
            &bkey.quota_name,
            &bkey.quota_key,
            start_ms,
            end_ms,
            interval,
            &QuotaCounters::default(),
        )
    }

    fn ensure_bucket_mut<'a>(
        &self,
        inner: &'a mut QuotaTrackerInner,
        bkey: &QuotaBucketKey,
        interval: &QuotaInterval,
        now_ms: i64,
    ) -> (&'a mut QuotaCounters, i64) {
        let duration_ms = duration_secs_to_ms(interval.duration_secs);
        if !inner.buckets.contains_key(bkey) {
            evict_if_full(inner, now_ms);
            let phase = if interval.randomized {
                randomized_phase_offset_ms(
                    self.salt,
                    &bkey.quota_name,
                    &bkey.quota_key,
                    duration_ms,
                )
            } else {
                0
            };
            let (start_ms, end_ms) = compute_window_bounds(duration_ms, phase, now_ms);
            inner.buckets.insert(
                bkey.clone(),
                QuotaBucketEntry {
                    state: QuotaIntervalState::Active {
                        start_ms,
                        end_ms,
                        counters: QuotaCounters::default(),
                    },
                    randomized: interval.randomized,
                    phase_offset_ms: phase,
                    last_touched_ms: now_ms,
                },
            );
        }
        let entry = inner.buckets.get_mut(bkey).expect("bucket just inserted");
        if entry.randomized != interval.randomized {
            entry.randomized = interval.randomized;
            entry.phase_offset_ms = if interval.randomized {
                randomized_phase_offset_ms(
                    self.salt,
                    &bkey.quota_name,
                    &bkey.quota_key,
                    duration_ms,
                )
            } else {
                0
            };
            entry.state = QuotaIntervalState::Expired {
                last_end_ms: now_ms,
            };
        }
        entry.last_touched_ms = now_ms;
        let (counters, _, end_ms) =
            entry
                .state
                .ensure_active(duration_ms, entry.phase_offset_ms, now_ms);
        (counters, end_ms)
    }
}

fn evict_if_full(inner: &mut QuotaTrackerInner, now_ms: i64) {
    if inner.buckets.len() < MAX_QUOTA_BUCKETS {
        return;
    }
    // Pass 1: drop expired windows first.
    inner
        .buckets
        .retain(|_, entry| !entry.state.is_expired(now_ms));
    // Pass 2: if still at capacity, evict the least-recently-touched entry.
    while inner.buckets.len() >= MAX_QUOTA_BUCKETS {
        let oldest = inner
            .buckets
            .iter()
            .min_by_key(|(_, entry)| entry.last_touched_ms)
            .map(|(k, _)| k.clone());
        let Some(oldest) = oldest else {
            break;
        };
        inner.buckets.remove(&oldest);
    }
}

fn check_pre_query_limits(
    quota_name: &str,
    quota_key: &str,
    duration_secs: u64,
    counters: &QuotaCounters,
    limits: &QuotaLimits,
    retry_after_ms: u64,
) -> QuotaCheckOutcome {
    if let Some(limit) = limits.max_queries
        && counters.queries.saturating_add(1) > limit
    {
        return QuotaCheckOutcome::Exceeded {
            quota_name: quota_name.to_owned(),
            quota_key: quota_key.to_owned(),
            metric: QuotaMetric::Queries,
            used: counters.queries,
            limit,
            duration_secs,
            retry_after_ms,
        };
    }
    if let Some(limit) = limits.max_errors {
        let exceeded = if limit == 0 {
            counters.errors > 0
        } else {
            counters.errors >= limit
        };
        if exceeded {
            return QuotaCheckOutcome::Exceeded {
                quota_name: quota_name.to_owned(),
                quota_key: quota_key.to_owned(),
                metric: QuotaMetric::Errors,
                used: counters.errors,
                limit,
                duration_secs,
                retry_after_ms,
            };
        }
    }
    if let Some(limit) = limits.max_read_rows
        && counters.read_rows > limit
    {
        return QuotaCheckOutcome::Exceeded {
            quota_name: quota_name.to_owned(),
            quota_key: quota_key.to_owned(),
            metric: QuotaMetric::ReadRows,
            used: counters.read_rows,
            limit,
            duration_secs,
            retry_after_ms,
        };
    }
    if let Some(limit) = limits.max_result_rows
        && counters.result_rows > limit
    {
        return QuotaCheckOutcome::Exceeded {
            quota_name: quota_name.to_owned(),
            quota_key: quota_key.to_owned(),
            metric: QuotaMetric::ResultRows,
            used: counters.result_rows,
            limit,
            duration_secs,
            retry_after_ms,
        };
    }
    if let Some(limit) = limits.max_execution_time_ms {
        let exceeded = if limit == 0 {
            counters.execution_time_ms > 0
        } else {
            counters.execution_time_ms >= limit
        };
        if exceeded {
            return QuotaCheckOutcome::Exceeded {
                quota_name: quota_name.to_owned(),
                quota_key: quota_key.to_owned(),
                metric: QuotaMetric::ExecutionTimeMs,
                used: counters.execution_time_ms,
                limit,
                duration_secs,
                retry_after_ms,
            };
        }
    }
    QuotaCheckOutcome::Allowed
}

fn format_usage_row(
    quota_name: &str,
    quota_key: &str,
    start_ms: i64,
    end_ms: i64,
    interval: &QuotaInterval,
    counters: &QuotaCounters,
) -> SystemQuotaUsage {
    let limits = match &interval.mode {
        QuotaIntervalMode::Limited(l) => Some(l),
        QuotaIntervalMode::NoLimits | QuotaIntervalMode::TrackingOnly => None,
    };
    SystemQuotaUsage {
        quota_name: quota_name.to_owned(),
        quota_key: quota_key.to_owned(),
        start_time_ms: start_ms,
        end_time_ms: end_ms,
        duration_seconds: interval.duration_secs,
        queries: counters.queries,
        max_queries: limits.and_then(|l| l.max_queries),
        errors: counters.errors,
        max_errors: limits.and_then(|l| l.max_errors),
        result_rows: counters.result_rows,
        max_result_rows: limits.and_then(|l| l.max_result_rows),
        read_rows: counters.read_rows,
        max_read_rows: limits.and_then(|l| l.max_read_rows),
        execution_time_ms: counters.execution_time_ms,
        max_execution_time_ms: limits.and_then(|l| l.max_execution_time_ms),
    }
}

/** Explicit lifecycle state of one [`QuotaStatementGuard`]. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QuotaGuardState {
    /** Statement is running; final deltas have not been charged yet. */
    Active,
    /** Final deltas were recorded via [`QuotaStatementGuard::finish`]. */
    Recorded,
}

/**
 * RAII quota accounting guard for a single running statement (collected or streamed).
 *
 * Calling [`Self::finish`] records exact `read_rows`, `result_rows`, `execution_time_ms`,
 * and any error status. If the guard is dropped early (for example when a streaming cursor
 * is cancelled or dropped before EOF), `Drop` still charges elapsed execution time.
 */
pub(crate) struct QuotaStatementGuard {
    tracker: Arc<QuotaTracker>,
    buckets: Vec<QuotaBucketKey>,
    started_at: Instant,
    state: QuotaGuardState,
}

impl QuotaStatementGuard {
    /** Record final statement resource usage and transition to [`QuotaGuardState::Recorded`]. */
    pub(crate) fn finish(
        &mut self,
        read_rows: u64,
        result_rows: u64,
        error_code: Option<ErrorCode>,
    ) {
        if self.state != QuotaGuardState::Active {
            return;
        }
        self.state = QuotaGuardState::Recorded;
        let elapsed_ms = self
            .started_at
            .elapsed()
            .as_millis()
            .min(u128::from(u64::MAX)) as u64;
        self.tracker.record_usage(
            &self.buckets,
            read_rows,
            result_rows,
            elapsed_ms,
            error_code,
            now_utc_ms(),
        );
    }
}

impl Drop for QuotaStatementGuard {
    fn drop(&mut self) {
        if self.state == QuotaGuardState::Active {
            self.state = QuotaGuardState::Recorded;
            let elapsed_ms = self
                .started_at
                .elapsed()
                .as_millis()
                .min(u128::from(u64::MAX)) as u64;
            self.tracker
                .record_usage(&self.buckets, 0, 0, elapsed_ms, None, now_utc_ms());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_catalog::access::SubjectFilter;

    #[test]
    fn begin_query_does_not_panic_on_huge_execution_time_limit() {
        let tracker = Arc::new(QuotaTracker::default());
        let quota = QuotaRecord {
            name: "huge_exec_time".to_owned(),
            key_type: QuotaKeyType::UserName,
            intervals: vec![QuotaInterval {
                duration_secs: 3600,
                randomized: false,
                mode: QuotaIntervalMode::Limited(QuotaLimits {
                    max_execution_time_ms: Some(u64::MAX),
                    ..QuotaLimits::default()
                }),
            }],
            subjects: SubjectFilter::default(),
            generation: 1,
        };
        let (mut guard, budget) = tracker
            .begin_query(&[quota], "alice", "", 1_700_000_000_000)
            .expect("huge execution_time limit must not panic or error")
            .expect("matching quota returns guard");
        // Depending on the platform `Instant` epoch, `checked_add(Duration::from_millis(u64::MAX))`
        // either overflows to `None` (no deadline) or succeeds cleanly without panicking.
        if let Some(budget) = budget {
            assert!(budget.execution_deadline.is_some());
        }
        guard.finish(0, 0, None);
    }
}
