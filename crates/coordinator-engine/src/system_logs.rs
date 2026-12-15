/*!
 * Persistent system log tables backed by real `MergeColumns` tables in the `system`
 * database with automatic `TTL` retention and buffered periodic flushing on the shared
 * background scheduler ([`crate::scheduler`]).
 *
 * Currently manages `system.client_history`:
 *
 * - Interactive commands are appended to an in-memory buffer ([`ClientHistoryBuffer`])
 *   shared through `FileStore::caches()` (holding no `FileStore` reference so there is
 *   no `Arc` cycle).
 * - A periodic task on the shared maintenance pool flushes buffered rows in batches into
 *   the real `MergeColumns` table `system.client_history` (`ORDER BY (user_name, entry_id)`,
 *   `TTL recorded_at + INTERVAL N DAY DELETE`), and schedules standard `MergeColumns`
 *   background merges and TTL expiration.
 * - `SYSTEM FLUSH LOGS`, reads of `system.client_history`, interactive client disconnects,
 *   and clean database shutdown trigger an immediate flush so committed entries are never
 *   lost and always visible right away.
 */

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use coordinator_catalog::{AtomicCatalog, Catalog};
use coordinator_files::FileStore;
use coordinator_plan::QueryPlanner;
use coordinator_sql::quote_string;
use coordinator_storage::EngineRegistry;
use coordinator_types::{DatabaseId, Error, ErrorCode, Result, Row, Value};

use crate::Engine;
use crate::engine::SqlEngine;
use crate::scheduler::{ScheduledHandle, schedule_periodic};

/** Name of the persistent client history table inside the `system` database. */
pub const CLIENT_HISTORY_TABLE: &str = "client_history";

/** Default maximum history entries recalled per user on interactive client startup. */
pub const DEFAULT_MAX_CLIENT_HISTORY_ENTRIES: usize = 10_000;

/** Default periodic background flush interval in milliseconds (7.5 seconds). */
pub const DEFAULT_CLIENT_HISTORY_FLUSH_INTERVAL_MS: u64 = 7_500;

/** Default batch threshold that triggers an early background flush. */
pub const DEFAULT_CLIENT_HISTORY_FLUSH_BATCH_SIZE: usize = 256;

/** Default `MergeColumns` TTL retention window for `system.client_history` in days. */
pub const DEFAULT_CLIENT_HISTORY_TTL_DAYS: u32 = 30;

/** Minimum allowed background flush interval in milliseconds. */
pub const MIN_CLIENT_HISTORY_FLUSH_INTERVAL_MS: u64 = 100;

/**
 * Configuration for the persistent `system.client_history` `MergeColumns` log table.
 *
 * # Examples
 *
 * ```
 * use coordinator_engine::ClientHistoryConfig;
 *
 * let config = ClientHistoryConfig::default();
 * assert!(config.enabled);
 * assert_eq!(config.ttl_days, 30);
 * ```
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientHistoryConfig {
    /** Enable persistent recording into `system.client_history`. */
    pub enabled: bool,
    /** Background flush interval in milliseconds (at least 100 ms). */
    pub flush_interval_ms: u64,
    /** Trigger an early background flush once this many entries are buffered. */
    pub flush_batch_size: usize,
    /** `MergeColumns` TTL retention window in days (`0` disables automatic TTL deletion). */
    pub ttl_days: u32,
    /** Maximum number of entries recalled per user when a client connects. */
    pub max_entries_per_user: usize,
}

impl Default for ClientHistoryConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            flush_interval_ms: DEFAULT_CLIENT_HISTORY_FLUSH_INTERVAL_MS,
            flush_batch_size: DEFAULT_CLIENT_HISTORY_FLUSH_BATCH_SIZE,
            ttl_days: DEFAULT_CLIENT_HISTORY_TTL_DAYS,
            max_entries_per_user: DEFAULT_MAX_CLIENT_HISTORY_ENTRIES,
        }
    }
}

impl ClientHistoryConfig {
    /** Validate bounds on flush interval, batch size, and per-user recall limit. */
    pub fn validate(&self) -> Result<()> {
        if self.flush_interval_ms < MIN_CLIENT_HISTORY_FLUSH_INTERVAL_MS {
            return Err(Error::new(
                ErrorCode::ConfigurationError,
                format!(
                    "client_history flush_interval_ms must be at least {MIN_CLIENT_HISTORY_FLUSH_INTERVAL_MS}, not {}",
                    self.flush_interval_ms
                ),
            ));
        }
        if self.flush_batch_size == 0 {
            return Err(Error::new(
                ErrorCode::ConfigurationError,
                "client_history flush_batch_size must be positive",
            ));
        }
        if self.max_entries_per_user == 0 {
            return Err(Error::new(
                ErrorCode::ConfigurationError,
                "client_history max_entries_per_user must be positive",
            ));
        }
        Ok(())
    }
}

/** One buffered history row waiting to be flushed into `system.client_history`. */
#[derive(Clone, Debug)]
struct HistoryRow {
    entry_id: u64,
    user: String,
    database: String,
    recorded_at: u64,
    command: String,
}

#[derive(Default)]
struct BufferState {
    seeded: bool,
    next_entry_id: u64,
    pending: Vec<HistoryRow>,
    in_flight: Vec<HistoryRow>,
    last_by_user: HashMap<String, String>,
}

/**
 * Per-database shared buffer for `system.client_history` stored in `FileStore::caches()`.
 *
 * Holds only plain row buffers and synchronization primitives (never a `FileStore` or
 * `AtomicCatalog` reference) so closing a database always releases its OS lock.
 */
#[derive(Default)]
pub(crate) struct ClientHistoryBuffer {
    state: Mutex<BufferState>,
    has_pending: AtomicBool,
    flush_lock: Mutex<()>,
}

impl ClientHistoryBuffer {
    fn lock_state(&self) -> std::sync::MutexGuard<'_, BufferState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn update_pending_flag(&self, state: &BufferState) {
        self.has_pending.store(
            !state.pending.is_empty() || !state.in_flight.is_empty(),
            Ordering::Release,
        );
    }
}

/**
 * Per-database coordinator for buffered system log tables (`system.client_history`).
 *
 * Holds only `Weak` references back to `AtomicCatalog`, `FileStore`, and `EngineRegistry`
 * so the service cannot form an `Arc` cycle with database ownership.
 */
pub(crate) struct SystemLogService {
    config: ClientHistoryConfig,
    buffer: Arc<ClientHistoryBuffer>,
    catalog: Weak<AtomicCatalog>,
    files: Weak<dyn FileStore>,
    registry: Weak<EngineRegistry>,
    planner: QueryPlanner,
    handle: Mutex<Option<ScheduledHandle>>,
    /**
     * Explicit count of owning database/context handles (excluding temporary `Weak::upgrade`
     * references held by background flush ticks) so shutdown fires deterministically when the
     * last owner drops even if a background flush tick is concurrently in flight.
     */
    owners: std::sync::atomic::AtomicUsize,
}

impl SystemLogService {
    /** Create the log service for a database without starting a timer thread yet. */
    pub(crate) fn new(
        config: ClientHistoryConfig,
        catalog: &Arc<AtomicCatalog>,
        files: &Arc<dyn FileStore>,
        registry: &Arc<EngineRegistry>,
        planner: QueryPlanner,
    ) -> Arc<Self> {
        let buffer = files.caches().get::<ClientHistoryBuffer>();
        Arc::new(Self {
            config,
            buffer,
            catalog: Arc::downgrade(catalog),
            files: Arc::downgrade(files),
            registry: Arc::downgrade(registry),
            planner,
            handle: Mutex::new(None),
            owners: std::sync::atomic::AtomicUsize::new(1),
        })
    }

    /** Clone an owning reference to this service (used by `ServerContext` and derived sessions). */
    pub(crate) fn clone_owner(self: &Arc<Self>) -> Arc<Self> {
        self.owners.fetch_add(1, Ordering::Relaxed);
        Arc::clone(self)
    }

    /**
     * Release one owning reference; when it is the last owner, stop the scheduler (waiting
     * for any in-flight flush tick to complete) and flush remaining buffered rows.
     */
    pub(crate) fn release_owner(
        self: &Arc<Self>,
        catalog: &Arc<AtomicCatalog>,
        files: &Arc<dyn FileStore>,
        registry: &Arc<EngineRegistry>,
    ) {
        if self.owners.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.shutdown_with_components(catalog, files, registry);
        }
    }

    /** Fast lock-free check used on the query hot path to avoid work when nothing is buffered. */
    pub(crate) fn has_pending(&self) -> bool {
        self.buffer.has_pending.load(Ordering::Acquire)
    }

    /** Start the periodic background flusher on the shared maintenance pool once. */
    pub(crate) fn ensure_scheduler_started(self: &Arc<Self>) {
        if !self.config.enabled {
            return;
        }
        let mut guard = self.handle.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.is_some() {
            return;
        }
        let weak = Arc::downgrade(self);
        let interval = Duration::from_millis(self.config.flush_interval_ms);
        *guard = Some(schedule_periodic(
            "system-logs-flush",
            interval,
            move || {
                if let Some(service) = weak.upgrade() {
                    let _ = service.flush_background();
                }
            },
        ));
    }

    /** Stop the periodic background flusher and wait for any running flush tick to finish. */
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

    /**
     * Ensure `system.client_history` exists as a persistent `MergeColumns` table with its
     * configured `TTL` policy, and start the periodic background flusher.
     *
     * # Errors
     *
     * Propagates catalog or storage errors from creating the table.
     */
    pub(crate) fn ensure_tables(self: &Arc<Self>, engine: &mut SqlEngine) -> Result<()> {
        if !self.config.enabled {
            return Ok(());
        }
        ensure_client_history_table(engine, &self.config)?;
        self.ensure_scheduler_started();
        Ok(())
    }

    /**
     * Discard buffered `system.client_history` rows cleanly before `TRUNCATE` or `DROP`.
     *
     * Acquires `flush_lock` first so any in-flight background flush completes before the
     * DDL executes, preventing stale buffered rows from reappearing afterward.
     */
    pub(crate) fn clear_client_history_buffer(&self) {
        let _flush_guard = self
            .buffer
            .flush_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut state = self.buffer.lock_state();
        state.pending.clear();
        state.in_flight.clear();
        state.last_by_user.clear();
        self.buffer.update_pending_flag(&state);
    }

    /**
     * Append `commands` to the in-memory buffer for `user` and trigger an early background
     * flush if the batch threshold is reached.
     *
     * # Returns
     *
     * Number of newly buffered entries (empty strings and consecutive duplicates are skipped).
     */
    pub(crate) fn append_client_history(
        self: &Arc<Self>,
        engine: &SqlEngine,
        user: &str,
        database: &str,
        recorded_at: u64,
        commands: &[&str],
    ) -> Result<usize> {
        if !self.config.enabled || commands.is_empty() {
            return Ok(0);
        }
        self.seed_next_id_if_needed(engine)?;

        let (added, should_trigger) = {
            let mut state = self.buffer.lock_state();
            let mut last = state.last_by_user.get(user).cloned();
            let mut added = 0usize;
            for &raw_command in commands {
                let redacted = coordinator_sql::redact_sql_secrets(raw_command);
                let command: &str = redacted.as_ref();
                if command.is_empty() || last.as_deref() == Some(command) {
                    continue;
                }
                let entry_id = state.next_entry_id;
                state.next_entry_id = state.next_entry_id.saturating_add(1);
                state.pending.push(HistoryRow {
                    entry_id,
                    user: user.to_owned(),
                    database: database.to_owned(),
                    recorded_at,
                    command: command.to_owned(),
                });
                last = Some(command.to_owned());
                added += 1;
            }
            if added > 0 {
                if let Some(last) = last {
                    state.last_by_user.insert(user.to_owned(), last);
                }
                self.buffer.update_pending_flag(&state);
            }
            (added, state.pending.len() >= self.config.flush_batch_size)
        };

        if added > 0 {
            self.ensure_scheduler_started();
            if should_trigger {
                let guard = self.handle.lock().unwrap_or_else(PoisonError::into_inner);
                if let Some(handle) = guard.as_ref() {
                    handle.trigger_now();
                }
            }
        }
        Ok(added)
    }

    /**
     * Load up to `limit` newest commands for `user` from `system.client_history` merged
     * with any in-flight or buffered entries, oldest first.
     */
    pub(crate) fn load_client_history(
        &self,
        engine: &SqlEngine,
        user: &str,
        limit: usize,
    ) -> Result<Vec<String>> {
        if !self.config.enabled || limit == 0 {
            return Ok(Vec::new());
        }
        let take = limit.min(self.config.max_entries_per_user);
        let mut merged: BTreeMap<u64, String> = BTreeMap::new();

        // Snapshot buffered + in-flight rows first, then read committed table rows so
        // an entry flushed concurrently between the two reads is never missed.
        let buffered: Vec<(u64, String)> = {
            let state = self.buffer.lock_state();
            state
                .in_flight
                .iter()
                .chain(state.pending.iter())
                .filter(|row| row.user == user)
                .map(|row| (row.entry_id, row.command.clone()))
                .collect()
        };

        let mut internal = SqlEngine::open_internal(
            Arc::clone(&engine.catalog),
            Arc::clone(engine.session.shared_files()),
            Arc::clone(&engine.registry),
            engine.planner.clone(),
        )?;
        if internal
            .snapshot
            .table_in(DatabaseId::SYSTEM, CLIENT_HISTORY_TABLE)?
            .is_some()
        {
            let sql = format!(
                "SELECT entry_id, command FROM system.{CLIENT_HISTORY_TABLE} \
                 WHERE user_name = {} ORDER BY entry_id DESC LIMIT {take}",
                quote_string(user.as_bytes())
            );
            let result = internal.query(&sql)?;
            for row in result.rows {
                if let [Value::UInt64(id), Value::String(cmd)] = row.as_slice() {
                    merged.insert(*id, String::from_utf8_lossy(cmd.as_ref()).into_owned());
                }
            }
        }
        for (id, cmd) in buffered {
            merged.insert(id, cmd);
        }

        let skip = merged.len().saturating_sub(take);
        let commands: Vec<String> = merged.into_values().skip(skip).collect();
        if let Some(newest) = commands.last() {
            let mut state = self.buffer.lock_state();
            state
                .last_by_user
                .entry(user.to_owned())
                .or_insert_with(|| newest.clone());
        }
        Ok(commands)
    }

    /**
     * Flush all buffered entries into `system.client_history` using an existing live
     * catalog/file/registry set, optionally ensuring the table exists even when empty.
     */
    pub(crate) fn flush_with_components(
        &self,
        catalog: &Arc<AtomicCatalog>,
        files: &Arc<dyn FileStore>,
        registry: &Arc<EngineRegistry>,
        ensure_empty_table: bool,
    ) -> Result<()> {
        if !self.config.enabled {
            return Ok(());
        }
        let _flush_guard = self
            .buffer
            .flush_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);

        let batch = {
            let mut state = self.buffer.lock_state();
            if state.pending.is_empty() {
                Vec::new()
            } else {
                let pending = std::mem::take(&mut state.pending);
                state.in_flight.extend(pending.iter().cloned());
                self.buffer.update_pending_flag(&state);
                pending
            }
        };

        if batch.is_empty() && !ensure_empty_table {
            return Ok(());
        }

        let write_result = (|| -> Result<()> {
            let mut internal = SqlEngine::open_internal(
                Arc::clone(catalog),
                Arc::clone(files),
                Arc::clone(registry),
                self.planner.clone(),
            )?;
            ensure_client_history_table(&mut internal, &self.config)?;
            if !batch.is_empty() {
                append_rows_to_table(&mut internal, &batch)?;
            }
            Ok(())
        })();

        let mut state = self.buffer.lock_state();
        match write_result {
            Ok(()) => {
                state.in_flight.clear();
                self.buffer.update_pending_flag(&state);
                Ok(())
            }
            Err(error) => {
                // Put unpersisted rows back in front of any newer entries so nothing is lost.
                let mut restored = std::mem::take(&mut state.in_flight);
                restored.append(&mut state.pending);
                state.pending = restored;
                self.buffer.update_pending_flag(&state);
                Err(error)
            }
        }
    }

    /** Periodic background flush invoked by the shared scheduler. */
    fn flush_background(&self) -> Result<()> {
        if !self.has_pending() {
            return Ok(());
        }
        let (Some(catalog), Some(files), Some(registry)) = (
            self.catalog.upgrade(),
            self.files.upgrade(),
            self.registry.upgrade(),
        ) else {
            return Ok(());
        };
        self.flush_with_components(&catalog, &files, &registry, false)
    }

    /** Stop the background timer and synchronously flush any remaining buffered rows. */
    pub(crate) fn shutdown_with_components(
        &self,
        catalog: &Arc<AtomicCatalog>,
        files: &Arc<dyn FileStore>,
        registry: &Arc<EngineRegistry>,
    ) {
        self.stop_scheduler();
        if self.has_pending() {
            let _ = self.flush_with_components(catalog, files, registry, false);
        }
    }

    /** Initialize `next_entry_id` from `max(entry_id)` of an existing table once per DB open. */
    fn seed_next_id_if_needed(&self, engine: &SqlEngine) -> Result<()> {
        if self.buffer.lock_state().seeded {
            return Ok(());
        }
        let mut internal = SqlEngine::open_internal(
            Arc::clone(&engine.catalog),
            Arc::clone(engine.session.shared_files()),
            Arc::clone(&engine.registry),
            engine.planner.clone(),
        )?;
        let max_id = if internal
            .snapshot
            .table_in(DatabaseId::SYSTEM, CLIENT_HISTORY_TABLE)?
            .is_some()
        {
            let result = internal.query(&format!(
                "SELECT max(entry_id) FROM system.{CLIENT_HISTORY_TABLE}"
            ))?;
            match result.rows.first().and_then(|row| row.first()) {
                Some(Value::UInt64(max)) => *max,
                _ => 0,
            }
        } else {
            0
        };
        let mut state = self.buffer.lock_state();
        if !state.seeded {
            state.next_entry_id = state.next_entry_id.max(max_id.saturating_add(1)).max(1);
            state.seeded = true;
        }
        Ok(())
    }
}

/** Build the canonical `CREATE TABLE IF NOT EXISTS system.client_history ...` DDL. */
fn create_table_sql(ttl_days: u32) -> String {
    if ttl_days > 0 {
        format!(
            "CREATE TABLE IF NOT EXISTS system.{CLIENT_HISTORY_TABLE} (\
             entry_id UInt64, \
             user_name String, \
             database_name String, \
             recorded_at DateTime, \
             command String\
             ) ENGINE = MergeColumns ORDER BY (user_name, entry_id) \
             TTL recorded_at + INTERVAL {ttl_days} DAY DELETE"
        )
    } else {
        format!(
            "CREATE TABLE IF NOT EXISTS system.{CLIENT_HISTORY_TABLE} (\
             entry_id UInt64, \
             user_name String, \
             database_name String, \
             recorded_at DateTime, \
             command String\
             ) ENGINE = MergeColumns ORDER BY (user_name, entry_id)"
        )
    }
}

/** Create `system.client_history` if it does not yet exist in `DatabaseId::SYSTEM`. */
fn ensure_client_history_table(engine: &mut SqlEngine, config: &ClientHistoryConfig) -> Result<()> {
    engine.refresh_snapshot();
    if engine
        .snapshot
        .table_in(DatabaseId::SYSTEM, CLIENT_HISTORY_TABLE)?
        .is_some()
    {
        return Ok(());
    }
    engine.execute(&create_table_sql(config.ttl_days))?;
    engine.refresh_snapshot();
    Ok(())
}

/** Append `rows` directly into `system.client_history` via `StorageSession` and schedule maintenance. */
fn append_rows_to_table(engine: &mut SqlEngine, rows: &[HistoryRow]) -> Result<()> {
    engine.session.end_statement();
    engine.session.pin_snapshot();
    engine.refresh_snapshot();
    let table_id = {
        let Some(def) = engine
            .snapshot
            .table_in(DatabaseId::SYSTEM, CLIENT_HISTORY_TABLE)?
        else {
            return Err(Error::new(
                ErrorCode::UnknownTable,
                format!("Unknown table system.{CLIENT_HISTORY_TABLE}"),
            ));
        };
        let table = engine
            .session
            .writable(&engine.snapshot, DatabaseId::SYSTEM, def)?;
        let read_ctx = engine.session.read();
        for entry in rows {
            let mut row: Row = Vec::with_capacity(def.columns.len());
            for column in &def.columns {
                let value = match column.name.as_str() {
                    "entry_id" => Value::UInt64(entry.entry_id),
                    "user_name" => Value::string(&entry.user),
                    "database_name" => Value::string(&entry.database),
                    "recorded_at" => Value::UInt64(entry.recorded_at),
                    "command" => Value::string(&entry.command),
                    _ => Value::Null,
                };
                row.push(value);
            }
            if let Err(error) = table.append(read_ctx, row) {
                engine.session.abort_statement();
                engine.session.end_statement();
                return Err(error);
            }
        }
        def.storage.table_id
    };
    let finish = engine.session.finish_statement();
    engine.session.end_statement();
    finish?;
    // Schedule MergeColumns merges and TTL expiration for the newly published part.
    engine.plan_tables(Some(table_id));
    Ok(())
}
