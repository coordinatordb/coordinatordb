/*!
 * Refreshable materialized view state registry (`MvRefreshRegistry`) and periodic
 * background scheduler (`MaterializedViewScheduler`).
 *
 * State lives in `FileStore::caches()` (holding no `Arc<FileStore>` or `Arc<AtomicCatalog>`)
 * so the scheduler can hold `Weak` references and shut down deterministically on `Drop`
 * without `Arc` cycles. Replicas and fenced nodes skip background refreshes via
 * `ReplicationHookSlot::pause_background_maintenance()`.
 */

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use coordinator_catalog::{AtomicCatalog, Catalog, MaterializedViewDef, MaterializedViewKind};
use coordinator_files::FileStore;
use coordinator_plan::QueryPlanner;
use coordinator_replication::ReplicationHookSlot;
use coordinator_sql::{RefreshInterval, RefreshMode, RefreshSchedule, RefreshTrigger};
use coordinator_storage::EngineRegistry;
use coordinator_system::{MvRefreshSource, SystemMvRefresh};
use coordinator_types::{DatabaseId, IntervalKind};

use crate::engine::SqlEngine;
use crate::scheduler::{ScheduledHandle, schedule_periodic};

/** Polling cadence for due scheduled materialized views. */
const SCHEDULER_POLL_INTERVAL: Duration = Duration::from_millis(250);

/** Return current Unix epoch time in milliseconds. */
pub(crate) fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/** Convert a parsed [`RefreshInterval`] into a positive duration in milliseconds. */
pub(crate) fn refresh_interval_ms(interval: &RefreshInterval) -> u64 {
    let unit_ms: u64 = match interval.unit {
        IntervalKind::Nanosecond => 1,
        IntervalKind::Microsecond => 1,
        IntervalKind::Millisecond => 1,
        IntervalKind::Second => 1_000,
        IntervalKind::Minute => 60_000,
        IntervalKind::Hour => 3_600_000,
        IntervalKind::Day => 86_400_000,
        IntervalKind::Week => 7 * 86_400_000,
        IntervalKind::Month => 30 * 86_400_000,
        IntervalKind::Quarter => 90 * 86_400_000,
        IntervalKind::Year => 365 * 86_400_000,
    };
    if matches!(
        interval.unit,
        IntervalKind::Nanosecond | IntervalKind::Microsecond
    ) {
        let nanos = interval
            .unit
            .fixed_nanoseconds()
            .unwrap_or(1)
            .unsigned_abs()
            .saturating_mul(interval.value);
        (nanos / 1_000_000).max(1)
    } else {
        interval.value.saturating_mul(unit_ms).max(1)
    }
}

/** Compute the next scheduled execution timestamp (epoch ms) for a periodic MV. */
pub(crate) fn compute_next_due_ms(
    schedule: &RefreshSchedule,
    now_ms: i64,
    prev_due_ms: Option<i64>,
) -> i64 {
    let period = i64::try_from(refresh_interval_ms(&schedule.interval))
        .unwrap_or(i64::MAX)
        .max(1);
    let offset = schedule
        .offset
        .as_ref()
        .map(|o| i64::try_from(refresh_interval_ms(o)).unwrap_or(i64::MAX))
        .unwrap_or(0)
        .rem_euclid(period);
    match schedule.trigger {
        RefreshTrigger::After => now_ms.saturating_add(period),
        RefreshTrigger::Every => {
            if let Some(prev) = prev_due_ms {
                // A manual refresh that runs ahead of the next scheduled tick keeps the
                // upcoming aligned tick intact instead of skipping it.
                if prev > now_ms {
                    return prev;
                }
                let mut next = prev.saturating_add(period);
                if next <= now_ms {
                    let missed = (now_ms.saturating_sub(next)) / period + 1;
                    next = next.saturating_add(missed.saturating_mul(period));
                }
                next
            } else {
                // First schedule: align to `k * period + offset` strictly after `now_ms`.
                let base = now_ms.saturating_sub(offset);
                let aligned = base
                    .div_euclid(period)
                    .saturating_add(1)
                    .saturating_mul(period);
                let candidate = aligned.saturating_add(offset);
                if candidate <= now_ms {
                    now_ms.saturating_add(period)
                } else {
                    candidate
                }
            }
        }
    }
}

#[derive(Debug, Clone, Default)]
struct MvRuntimeEntry {
    paused: bool,
    in_flight: bool,
    last_refresh_time: Option<i64>,
    last_refresh_duration_ms: u64,
    last_success_time: Option<i64>,
    next_due_ms: Option<i64>,
    refresh_count: u64,
    retry_count: u64,
    written_rows: u64,
    last_exception: String,
}

/**
 * Process-local per-database registry tracking materialized view refresh schedules,
 * pause flags, execution history, and in-flight guards. Stored in `FileStore::caches()`.
 */
#[derive(Default)]
pub(crate) struct MvRefreshRegistry {
    entries: Mutex<HashMap<u128, MvRuntimeEntry>>,
    global_paused: AtomicBool,
}

impl MvRefreshRegistry {
    /** Obtain the shared registry cached on `files`. */
    pub(crate) fn of(files: &dyn FileStore) -> Arc<Self> {
        files.caches().get::<Self>()
    }

    /** Register a newly created or replaced MV with its initial next-due time. */
    pub(crate) fn register_mv(&self, mv: &MaterializedViewDef, now_ms: i64) {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        let next_due_ms = mv
            .refresh_schedule()
            .map(|s| compute_next_due_ms(s, now_ms, None));
        let entry = entries.entry(mv.uuid).or_default();
        entry.next_due_ms = next_due_ms;
    }

    /** Ensure a committed MV is present in the registry without resetting existing schedule state. */
    pub(crate) fn ensure_registered(&self, mv: &MaterializedViewDef, now_ms: i64) {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = entries.entry(mv.uuid).or_default();
        match mv.refresh_schedule() {
            Some(sched) if entry.next_due_ms.is_none() => {
                entry.next_due_ms = Some(compute_next_due_ms(sched, now_ms, None));
            }
            None => {
                entry.next_due_ms = None;
            }
            Some(_) => {}
        }
    }

    /** Remove runtime state when a materialized view is dropped. */
    pub(crate) fn unregister_mv(&self, view_uuid: u128) {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&view_uuid);
    }

    /** Pause scheduled refreshes globally (`None`) or for one MV (`Some(uuid)`). */
    pub(crate) fn pause(&self, view_uuid: Option<u128>) {
        match view_uuid {
            None => self.global_paused.store(true, Ordering::Release),
            Some(uuid) => {
                let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
                entries.entry(uuid).or_default().paused = true;
            }
        }
    }

    /** Resume scheduled refreshes globally (`None`) or for one MV (`Some(uuid)`). */
    pub(crate) fn resume(&self, view_uuid: Option<u128>, schedule: Option<&RefreshSchedule>) {
        let now_ms = now_epoch_ms();
        match view_uuid {
            None => self.global_paused.store(false, Ordering::Release),
            Some(uuid) => {
                let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
                let entry = entries.entry(uuid).or_default();
                entry.paused = false;
                if let Some(sched) = schedule {
                    entry.next_due_ms = Some(compute_next_due_ms(sched, now_ms, None));
                }
            }
        }
    }

    /** Whether global refresh scheduling is paused (`SYSTEM PAUSE REFRESH`). */
    pub(crate) fn is_globally_paused(&self) -> bool {
        self.global_paused.load(Ordering::Acquire)
    }

    /** Initialize `next_due_ms` if absent and report whether `mv` is currently due without claiming. */
    pub(crate) fn is_due_or_init(
        &self,
        mv: &MaterializedViewDef,
        schedule: &RefreshSchedule,
        now_ms: i64,
    ) -> bool {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = entries.entry(mv.uuid).or_default();
        if entry.paused || entry.in_flight {
            return false;
        }
        let due = match entry.next_due_ms {
            Some(due) => due,
            None => {
                entry.next_due_ms = Some(compute_next_due_ms(schedule, now_ms, None));
                return false;
            }
        };
        now_ms >= due
    }

    /** Check whether a scheduled MV is due and atomically claim its in-flight guard. */
    pub(crate) fn try_claim_due(
        &self,
        mv: &MaterializedViewDef,
        schedule: &RefreshSchedule,
        now_ms: i64,
    ) -> bool {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = entries.entry(mv.uuid).or_default();
        if entry.paused || entry.in_flight {
            return false;
        }
        let due = match entry.next_due_ms {
            Some(due) => due,
            None => {
                let next = compute_next_due_ms(schedule, now_ms, None);
                entry.next_due_ms = Some(next);
                return false;
            }
        };
        if now_ms < due {
            return false;
        }
        entry.in_flight = true;
        true
    }

    /** Mark a manual refresh as in-flight (returns `false` if another refresh is already running). */
    pub(crate) fn try_begin_manual(&self, view_uuid: u128) -> bool {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = entries.entry(view_uuid).or_default();
        if entry.in_flight {
            return false;
        }
        entry.in_flight = true;
        true
    }

    /** Release `in_flight` on panic unwind without recording a normal completion. */
    pub(crate) fn abort_in_flight(&self, view_uuid: u128, reason: &str) {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(entry) = entries.get_mut(&view_uuid)
            && entry.in_flight
        {
            entry.in_flight = false;
            entry.retry_count = entry.retry_count.saturating_add(1);
            entry.last_exception = reason.to_string();
        }
    }

    /** Create an RAII guard that releases `in_flight` if a refresh unwinds before completing. */
    pub(crate) fn claim_guard(self: &Arc<Self>, view_uuid: u128) -> MvClaimGuard {
        MvClaimGuard {
            reg: Arc::clone(self),
            uuid: view_uuid,
            finished: false,
        }
    }

    /** Record the completion of a manual or scheduled refresh. */
    pub(crate) fn finish_refresh(
        &self,
        view_uuid: u128,
        schedule: Option<&RefreshSchedule>,
        duration_ms: u64,
        written_rows: u64,
        error: Option<&str>,
    ) {
        let now_ms = now_epoch_ms();
        let now_sec = now_ms / 1_000;
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        // Do not resurrect runtime state if the view was dropped/replaced while refreshing.
        let Some(entry) = entries.get_mut(&view_uuid) else {
            return;
        };
        entry.in_flight = false;
        entry.last_refresh_time = Some(now_sec);
        entry.last_refresh_duration_ms = duration_ms;
        entry.refresh_count = entry.refresh_count.saturating_add(1);
        if let Some(err) = error {
            entry.retry_count = entry.retry_count.saturating_add(1);
            entry.last_exception = err.to_string();
        } else {
            entry.last_success_time = Some(now_sec);
            entry.retry_count = 0;
            entry.written_rows = written_rows;
            entry.last_exception.clear();
        }
        entry.next_due_ms = schedule.map(|s| compute_next_due_ms(s, now_ms, entry.next_due_ms));
    }

    /** Capture refresh counts and status buckets across `catalog` without allocating row strings. */
    pub(crate) fn metrics_snapshot(
        &self,
        catalog: &dyn Catalog,
    ) -> crate::metrics::MvRefreshMetricsSnapshot {
        let Ok(mvs) = catalog.materialized_views() else {
            return crate::metrics::MvRefreshMetricsSnapshot::default();
        };
        let global_paused = self.is_globally_paused();
        let entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        let mut snap = crate::metrics::MvRefreshMetricsSnapshot::default();
        for mv in mvs {
            let has_schedule = matches!(
                &mv.kind,
                MaterializedViewKind::Refreshable { schedule: Some(_) }
            );
            let runtime = entries.get(&mv.uuid);
            if let Some(r) = runtime {
                snap.refreshes_total = snap.refreshes_total.saturating_add(r.refresh_count);
                snap.retries_total = snap.retries_total.saturating_add(r.retry_count);
                if r.in_flight {
                    snap.running += 1;
                } else if r.paused || (has_schedule && global_paused) {
                    snap.paused += 1;
                } else if !r.last_exception.is_empty() {
                    snap.failed += 1;
                } else if has_schedule {
                    snap.scheduled += 1;
                } else {
                    snap.idle += 1;
                }
            } else if has_schedule {
                if global_paused {
                    snap.paused += 1;
                } else {
                    snap.scheduled += 1;
                }
            } else {
                snap.idle += 1;
            }
        }
        snap
    }
}

/** RAII guard releasing `MvRefreshRegistry`'s `in_flight` flag if a refresh unwinds unexpectedly. */
pub(crate) struct MvClaimGuard {
    reg: Arc<MvRefreshRegistry>,
    uuid: u128,
    finished: bool,
}

impl MvClaimGuard {
    /** Mark the refresh as normally finalized so dropping this guard is a no-op. */
    pub(crate) fn disarm(&mut self) {
        self.finished = true;
    }
}

impl Drop for MvClaimGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.reg
                .abort_in_flight(self.uuid, "Materialized view refresh aborted unexpectedly");
        }
    }
}

/**
 * Snapshot refreshable MV status counts directly from `catalog` when no
 * [`MvRefreshRegistry`] has been initialized in `FileStore::caches()` yet.
 */
pub(crate) fn metrics_snapshot_without_registry(
    catalog: &dyn Catalog,
) -> crate::metrics::MvRefreshMetricsSnapshot {
    let Ok(mvs) = catalog.materialized_views() else {
        return crate::metrics::MvRefreshMetricsSnapshot::default();
    };
    let mut snap = crate::metrics::MvRefreshMetricsSnapshot::default();
    for mv in mvs {
        if matches!(
            &mv.kind,
            MaterializedViewKind::Refreshable { schedule: Some(_) }
        ) {
            snap.scheduled += 1;
        } else {
            snap.idle += 1;
        }
    }
    snap
}

impl MvRefreshSource for MvRefreshRegistry {
    fn snapshot(&self, catalog: &dyn Catalog) -> Vec<SystemMvRefresh> {
        let Ok(mvs) = catalog.materialized_views() else {
            return Vec::new();
        };
        let global_paused = self.is_globally_paused();
        let entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        let mut out = Vec::with_capacity(mvs.len());
        for mv in mvs {
            let db_name = catalog
                .database_name(mv.db)
                .unwrap_or("default")
                .to_string();
            let runtime = entries.get(&mv.uuid);
            let (mode, period_ms, has_schedule) = match &mv.kind {
                MaterializedViewKind::Incremental { .. } => ("Incremental", 0, false),
                MaterializedViewKind::Refreshable { schedule: Some(s) } => (
                    match s.mode {
                        RefreshMode::Replace => "Replace",
                        RefreshMode::Append => "Append",
                    },
                    refresh_interval_ms(&s.interval),
                    true,
                ),
                MaterializedViewKind::Refreshable { schedule: None } => ("Replace", 0, false),
            };
            let status = if let Some(r) = runtime {
                if r.in_flight {
                    "Running"
                } else if r.paused || (has_schedule && global_paused) {
                    "Paused"
                } else if !r.last_exception.is_empty() {
                    "Failed"
                } else if has_schedule {
                    "Scheduled"
                } else {
                    "Idle"
                }
            } else if has_schedule {
                if global_paused { "Paused" } else { "Scheduled" }
            } else {
                "Idle"
            };
            out.push(SystemMvRefresh {
                database: db_name,
                view: mv.name.clone(),
                uuid: mv.uuid,
                status: status.to_string(),
                mode: mode.to_string(),
                refresh_period_ms: period_ms,
                last_refresh_time: runtime.and_then(|r| r.last_refresh_time),
                last_refresh_duration_ms: runtime.map_or(0, |r| r.last_refresh_duration_ms),
                last_success_time: runtime.and_then(|r| r.last_success_time),
                next_refresh_time: runtime.and_then(|r| r.next_due_ms).map(|ms| ms / 1_000),
                refresh_count: runtime.map_or(0, |r| r.refresh_count),
                retry_count: runtime.map_or(0, |r| r.retry_count),
                written_rows: runtime.map_or(0, |r| r.written_rows),
                exception: runtime
                    .map(|r| r.last_exception.clone())
                    .unwrap_or_default(),
            });
        }
        out.sort_by(|a, b| (&a.database, &a.view).cmp(&(&b.database, &b.view)));
        out
    }
}

/**
 * Periodic background driver for `REFRESH EVERY / AFTER` materialized views.
 *
 * Uses `Weak` references to catalog/files/registry and explicit owner reference counting
 * (identical to [`SystemLogService`](crate::system_logs::SystemLogService)) so closing the
 * database stops the periodic task deterministically without `Arc` cycles.
 */
pub(crate) struct MaterializedViewScheduler {
    catalog: Weak<AtomicCatalog>,
    files: Weak<dyn FileStore>,
    registry: Weak<EngineRegistry>,
    planner: QueryPlanner,
    spill_root: Option<PathBuf>,
    handle: Mutex<Option<ScheduledHandle>>,
    owners: AtomicUsize,
}

impl MaterializedViewScheduler {
    /** Create a scheduler for one database instance without starting the timer yet. */
    pub(crate) fn new(
        catalog: &Arc<AtomicCatalog>,
        files: &Arc<dyn FileStore>,
        registry: &Arc<EngineRegistry>,
        planner: QueryPlanner,
        spill_root: Option<PathBuf>,
    ) -> Arc<Self> {
        Arc::new(Self {
            catalog: Arc::downgrade(catalog),
            files: Arc::downgrade(files),
            registry: Arc::downgrade(registry),
            planner,
            spill_root,
            handle: Mutex::new(None),
            owners: AtomicUsize::new(1),
        })
    }

    /** Clone an owning reference (for `ServerContext` and derived sessions). */
    pub(crate) fn clone_owner(self: &Arc<Self>) -> Arc<Self> {
        self.owners.fetch_add(1, Ordering::Relaxed);
        Arc::clone(self)
    }

    /** Release one owning reference; stops the background scheduler when the last owner drops. */
    pub(crate) fn release_owner(self: &Arc<Self>) {
        if self.owners.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.stop_scheduler();
        }
    }

    /** Start the periodic background polling task once. */
    pub(crate) fn ensure_scheduler_started(self: &Arc<Self>) {
        let mut guard = self.handle.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.is_some() {
            return;
        }
        let weak = Arc::downgrade(self);
        *guard = Some(schedule_periodic(
            "mv-refresh",
            SCHEDULER_POLL_INTERVAL,
            move || {
                if let Some(scheduler) = weak.upgrade() {
                    scheduler.tick();
                }
            },
        ));
    }

    /** Cancel future ticks and wait for any in-flight tick to finish cleanly. */
    pub(crate) fn stop_scheduler(&self) {
        let handle = self
            .handle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(handle) = handle {
            handle.stop();
        }
    }

    fn tick(&self) {
        let (Some(catalog), Some(files), Some(registry)) = (
            self.catalog.upgrade(),
            self.files.upgrade(),
            self.registry.upgrade(),
        ) else {
            return;
        };
        if ReplicationHookSlot::of(&*files).pause_background_maintenance() {
            return;
        }
        let refresh_reg = MvRefreshRegistry::of(&*files);
        if refresh_reg.is_globally_paused() {
            return;
        }
        let snap = catalog.snapshot(DatabaseId::DEFAULT, &Default::default());
        let Ok(mvs) = snap.materialized_views() else {
            return;
        };
        let now_ms = now_epoch_ms();
        let candidates: Vec<(DatabaseId, String, u128, RefreshSchedule)> = mvs
            .into_iter()
            .filter_map(|mv| {
                let sched = mv.refresh_schedule()?.clone();
                // Peek due MVs before opening an internal session; claim one at a time below so
                // a failure or panic on one MV never leaves other MVs stuck `in_flight`.
                Some((mv.db, mv.name.clone(), mv.uuid, sched))
            })
            .collect();
        if candidates.is_empty() {
            return;
        }
        let mut due_mvs = Vec::new();
        for (db, name, uuid, sched) in candidates {
            let Some(mv) = snap.materialized_view_in(db, &name).ok().flatten() else {
                continue;
            };
            if refresh_reg.is_due_or_init(mv, &sched, now_ms) {
                due_mvs.push((db, name, uuid, sched));
            }
        }
        if due_mvs.is_empty() {
            return;
        }
        let Ok(mut engine) =
            SqlEngine::open_internal(catalog, files, registry, self.planner.clone())
        else {
            return;
        };
        if let Some(root) = &self.spill_root {
            engine.rt.set_spill_root(root);
        }
        // Scheduled refreshes originate on a writable primary (replicas exited above via
        // `pause_background_maintenance`); keep replication guards active so writes replicate.
        engine.bypass_replication_guards = false;
        for (db, name, uuid, _sched) in due_mvs {
            if ReplicationHookSlot::of(engine.session.files()).pause_background_maintenance()
                || refresh_reg.is_globally_paused()
            {
                break;
            }
            engine.session.pin_snapshot();
            engine.refresh_snapshot();
            let Some(live_mv) = engine
                .snapshot
                .materialized_view_in(db, &name)
                .ok()
                .flatten()
                .cloned()
            else {
                engine.session.unpin_snapshot();
                continue;
            };
            let Some(live_sched) = live_mv.refresh_schedule().cloned() else {
                engine.session.unpin_snapshot();
                continue;
            };
            // Re-verify the live UUID so a dropped or `CREATE OR REPLACE`d MV is never
            // resurrected in the registry or refreshed under a stale UUID claim.
            if live_mv.uuid != uuid
                || !refresh_reg.try_claim_due(&live_mv, &live_sched, now_epoch_ms())
            {
                engine.session.unpin_snapshot();
                continue;
            }
            let mut guard = refresh_reg.claim_guard(uuid);
            let started = std::time::Instant::now();
            match engine.refresh_materialized_view_claimed(db, &name, true, true) {
                Ok(written_rows) => {
                    let elapsed = started.elapsed().as_millis() as u64;
                    refresh_reg.finish_refresh(
                        uuid,
                        Some(&live_sched),
                        elapsed,
                        written_rows,
                        None,
                    );
                }
                Err(err) => {
                    let elapsed = started.elapsed().as_millis() as u64;
                    refresh_reg.finish_refresh(
                        uuid,
                        Some(&live_sched),
                        elapsed,
                        0,
                        Some(err.message()),
                    );
                }
            }
            guard.disarm();
            engine.session.abort_statement();
            engine.session.end_statement();
            engine.session.unpin_snapshot();
            let _ = engine.catalog.collect_dropped();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn every_schedule(secs: u64, offset_secs: Option<u64>) -> RefreshSchedule {
        RefreshSchedule {
            trigger: RefreshTrigger::Every,
            interval: RefreshInterval {
                value: secs,
                unit: IntervalKind::Second,
            },
            offset: offset_secs.map(|value| RefreshInterval {
                value,
                unit: IntervalKind::Second,
            }),
            mode: RefreshMode::Replace,
        }
    }

    #[test]
    fn compute_next_due_normalizes_offset_larger_than_period() {
        let sched = every_schedule(10, Some(25));
        // 25s mod 10s == 5s -> ticks at 5s, 15s, 25s, ...
        assert_eq!(compute_next_due_ms(&sched, 12_000, None), 15_000);
        assert_eq!(compute_next_due_ms(&sched, 2_000, None), 5_000);
        assert_eq!(compute_next_due_ms(&sched, 5_000, None), 15_000);
    }

    #[test]
    fn compute_next_due_handles_negative_and_extreme_timestamps() {
        let sched = every_schedule(10, Some(3));
        assert_eq!(compute_next_due_ms(&sched, -8_000, None), -7_000);
        assert_eq!(compute_next_due_ms(&sched, -7_000, None), 3_000);
        let saturated = compute_next_due_ms(&sched, i64::MAX / 2, Some(i64::MIN / 2));
        assert!(saturated > i64::MAX / 2);
    }

    #[test]
    fn finish_refresh_does_not_resurrect_unregistered_mv() {
        let reg = MvRefreshRegistry::default();
        let uuid = 42u128;
        let sched = every_schedule(10, None);
        assert!(reg.try_begin_manual(uuid));
        reg.unregister_mv(uuid);
        reg.finish_refresh(uuid, Some(&sched), 5, 100, None);
        let entries = reg.entries.lock().unwrap_or_else(PoisonError::into_inner);
        assert!(!entries.contains_key(&uuid));
    }
}
