/*!
 * Online backup/restore job state machines ([`BackupState`], [`BackupJobPhase`],
 * [`RestorePhase`]) and process-local per-database [`BackupRegistry`] stored inside
 * `FileStore::caches()` (holding no `Arc<FileStore>` or `Arc<AtomicCatalog>` so no
 * reference cycles can form).
 */

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use coordinator_files::{
    DEFAULT_BACKUP_HISTORY_LIMIT, DEFAULT_BACKUP_MAX_CONCURRENT_JOBS, FileStore,
};
use coordinator_system::{BackupSource, SystemBackup};
use coordinator_types::{Error, ErrorCode, Result};

/** Return current Unix timestamp in milliseconds for `DateTime64(3)` columns. */
pub(crate) fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

/** High-level operation kind recorded in `system.backups.operation`. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackupOperation {
    Backup,
    Restore,
}

impl BackupOperation {
    /** Canonical uppercase SQL operation label exposed in `system.backups`. */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Backup => "BACKUP",
            Self::Restore => "RESTORE",
        }
    }
}

/**
 * Explicit public lifecycle state machine for an online backup or restore job.
 *
 * Allowed transitions:
 * - `Queued` -> `Running` | `Cancelling` | `Cancelled` | `Failed`
 * - `Running` -> `Cancelling` | `Completed` | `Failed`
 * - `Cancelling` -> `Cancelled` | `Completed` | `Failed`
 * - `Completed` | `Cancelled` | `Failed` are terminal.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackupState {
    Queued,
    Running,
    Cancelling,
    Completed,
    Cancelled,
    Failed,
}

impl BackupState {
    /** Canonical lowercase status string exposed in `system.backups.status` and SQL results. */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Cancelling => "cancelling",
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
            Self::Failed => "failed",
        }
    }

    /** Whether this state is terminal (no further transitions allowed). */
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Cancelled | Self::Failed)
    }

    /** Validate whether transitioning from `self` to `next` is permitted by the state machine. */
    pub const fn can_transition(self, next: Self) -> bool {
        match self {
            Self::Queued => matches!(
                next,
                Self::Running | Self::Cancelling | Self::Cancelled | Self::Failed
            ),
            Self::Running => matches!(next, Self::Cancelling | Self::Completed | Self::Failed),
            Self::Cancelling => matches!(next, Self::Cancelled | Self::Completed | Self::Failed),
            Self::Completed | Self::Cancelled | Self::Failed => false,
        }
    }
}

/** Explicit internal execution phase of an online `BACKUP` job. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackupJobPhase {
    Validating,
    FlushingAsyncInserts,
    PinningSnapshot {
        snapshot_lsn: u64,
    },
    PlanningIncremental,
    CopyingTables {
        tables_done: usize,
        tables_total: usize,
    },
    FinalizingManifest,
    CleaningUp,
    Terminal(BackupState),
}

/** Explicit internal execution phase of an online `RESTORE` job. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestorePhase {
    Validating,
    LoadingManifest,
    ResolvingIncrementalChain {
        chain_depth: usize,
    },
    ApplyingCatalogDdl,
    RestoringTables {
        tables_done: usize,
        tables_total: usize,
    },
    RestoringSequences,
    VerifyingAndFinalizing,
    RollingBack,
    Terminal(BackupState),
}

/** Mutable non-atomic fields of one live [`BackupJobHandle`]. */
#[derive(Debug)]
struct JobMutableState {
    status: BackupState,
    finished_at_ms: Option<i64>,
    error_code: u16,
    error_message: String,
}

/** Registration tracking mode for one [`BackupJobHandle`]. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JobRegistrationMode {
    /** Registered in [`BackupRegistry`] active map and archived to history on finish. */
    Tracked,
    /** Ephemeral coordinator-local shard sub-job sharing its parent cluster job's cancel flag. */
    ClusterShardChild,
}

/** Live handle tracking one active online backup or restore job. */
#[derive(Debug)]
pub struct BackupJobHandle {
    id: String,
    operation: BackupOperation,
    target_scope: String,
    destination: String,
    base_backup: Option<String>,
    user_name: String,
    is_cluster: bool,
    registration_mode: JobRegistrationMode,
    started_at_ms: i64,
    cancel_flag: Arc<AtomicBool>,
    files_total: AtomicU64,
    files_copied: AtomicU64,
    files_reused: AtomicU64,
    bytes_total: AtomicU64,
    bytes_written: AtomicU64,
    reused_bytes: AtomicU64,
    pinned_bytes: AtomicU64,
    state: Mutex<JobMutableState>,
}

impl BackupJobHandle {
    /** Create an ephemeral shard child handle linked to an active cluster job's `cancel_flag`. */
    pub(crate) fn new_cluster_shard_child(
        id: String,
        operation: BackupOperation,
        target_scope: String,
        destination: String,
        base_backup: Option<String>,
        user_name: String,
        cancel_flag: Arc<AtomicBool>,
    ) -> Arc<Self> {
        Arc::new(Self {
            id,
            operation,
            target_scope,
            destination,
            base_backup,
            user_name,
            is_cluster: false,
            registration_mode: JobRegistrationMode::ClusterShardChild,
            started_at_ms: now_unix_ms(),
            cancel_flag,
            files_total: AtomicU64::new(0),
            files_copied: AtomicU64::new(0),
            files_reused: AtomicU64::new(0),
            bytes_total: AtomicU64::new(0),
            bytes_written: AtomicU64::new(0),
            reused_bytes: AtomicU64::new(0),
            pinned_bytes: AtomicU64::new(0),
            state: Mutex::new(JobMutableState {
                status: BackupState::Queued,
                finished_at_ms: None,
                error_code: 0,
                error_message: String::new(),
            }),
        })
    }

    /** Whether this handle tracks a coordinator-level distributed cluster job. */
    pub const fn is_cluster(&self) -> bool {
        self.is_cluster
    }
    /** Unique job identifier. */
    pub fn id(&self) -> &str {
        &self.id
    }

    /** Operation kind (`BACKUP` or `RESTORE`). */
    pub const fn operation(&self) -> BackupOperation {
        self.operation
    }

    /** Redacted destination description. */
    pub fn destination(&self) -> &str {
        &self.destination
    }

    /** Authenticated user that started the job. */
    pub fn user_name(&self) -> &str {
        &self.user_name
    }

    /** Wall-clock start timestamp in milliseconds since Unix epoch. */
    pub const fn started_at_ms(&self) -> i64 {
        self.started_at_ms
    }

    /** Shared cooperative cancellation flag polled by streaming copy/restore workers. */
    pub fn cancel_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.cancel_flag)
    }

    /** Whether cancellation has been requested for this job. */
    pub fn is_cancelled(&self) -> bool {
        self.cancel_flag.load(Ordering::Acquire)
    }

    /** Current explicit [`BackupState`]. */
    pub fn status(&self) -> BackupState {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .status
    }

    /** Attempt to transition to `next`, returning `true` if the transition succeeded. */
    pub fn transition(&self, next: BackupState) -> bool {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.status == next {
            return true;
        }
        if !guard.status.can_transition(next) {
            return false;
        }
        guard.status = next;
        if next.is_terminal() && guard.finished_at_ms.is_none() {
            guard.finished_at_ms = Some(now_unix_ms());
        }
        true
    }

    /** Request cooperative cancellation (`Queued`/`Running` -> `Cancelling`). */
    pub fn request_cancel(&self) -> BackupState {
        self.cancel_flag.store(true, Ordering::Release);
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.status.can_transition(BackupState::Cancelling) {
            guard.status = BackupState::Cancelling;
        }
        guard.status
    }

    /** Record planned file and byte totals once snapshot/manifest inspection finishes. */
    pub fn set_totals(&self, files_total: u64, bytes_total: u64) {
        self.files_total.store(files_total, Ordering::Relaxed);
        self.bytes_total.store(bytes_total, Ordering::Relaxed);
    }

    /** Increment the copied file counter by `count`. */
    pub fn add_files_copied(&self, count: u64) {
        self.files_copied.fetch_add(count, Ordering::Relaxed);
    }

    /** Increment the reused file counter and accounted reused bytes for progress reporting. */
    pub fn add_files_reused(&self, count: u64, bytes: u64) {
        self.files_reused.fetch_add(count, Ordering::Relaxed);
        self.reused_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    /** Increment the physically written/transferred byte counter. */
    pub fn add_bytes_written(&self, bytes: u64) {
        self.bytes_written.fetch_add(bytes, Ordering::Relaxed);
    }

    /** Set the live pinned snapshot byte total. */
    pub fn set_pinned_bytes(&self, bytes: u64) {
        self.pinned_bytes.store(bytes, Ordering::Relaxed);
    }

    /** Subtract `bytes` from `pinned_bytes` after releasing one table's snapshot pin. */
    pub fn sub_pinned_bytes(&self, bytes: u64) {
        let mut current = self.pinned_bytes.load(Ordering::Relaxed);
        loop {
            let next = current.saturating_sub(bytes);
            match self.pinned_bytes.compare_exchange_weak(
                current,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => current = actual,
            }
        }
    }

    /** Current copied file count. */
    pub fn files_copied(&self) -> u64 {
        self.files_copied.load(Ordering::Relaxed)
    }

    /** Current reused file count. */
    pub fn files_reused(&self) -> u64 {
        self.files_reused.load(Ordering::Relaxed)
    }

    /** Current physically written/transferred byte count. */
    pub fn bytes_written(&self) -> u64 {
        self.bytes_written.load(Ordering::Relaxed)
    }

    /** Current total planned file count. */
    pub fn files_total(&self) -> u64 {
        self.files_total.load(Ordering::Relaxed)
    }

    /** Current total planned byte count. */
    pub fn bytes_total(&self) -> u64 {
        self.bytes_total.load(Ordering::Relaxed)
    }

    /** Current pinned bytes held across remaining tables. */
    pub fn pinned_bytes(&self) -> u64 {
        self.pinned_bytes.load(Ordering::Relaxed)
    }

    /** Render an immutable [`SystemBackup`] row snapshot for `system.backups`. */
    pub fn snapshot(&self) -> SystemBackup {
        let guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let files_total = self.files_total.load(Ordering::Relaxed);
        let files_copied = self.files_copied.load(Ordering::Relaxed);
        let files_reused = self.files_reused.load(Ordering::Relaxed);
        let bytes_total = self.bytes_total.load(Ordering::Relaxed);
        let bytes_written = self.bytes_written.load(Ordering::Relaxed);
        let reused_bytes = self.reused_bytes.load(Ordering::Relaxed);
        let pinned_bytes = self.pinned_bytes.load(Ordering::Relaxed);

        let progress_pct = if guard.status == BackupState::Completed {
            100.0
        } else if bytes_total > 0 {
            let done = bytes_written.saturating_add(reused_bytes).min(bytes_total);
            ((done as f64 / bytes_total as f64) * 100.0).clamp(0.0, 100.0)
        } else if files_total > 0 {
            let done = files_copied.saturating_add(files_reused).min(files_total);
            ((done as f64 / files_total as f64) * 100.0).clamp(0.0, 100.0)
        } else {
            0.0
        };

        SystemBackup {
            id: self.id.clone(),
            operation: self.operation.as_str().to_owned(),
            status: guard.status.as_str().to_owned(),
            target_scope: self.target_scope.clone(),
            destination: self.destination.clone(),
            started_at_ms: self.started_at_ms,
            finished_at_ms: guard.finished_at_ms,
            files_total,
            files_copied,
            files_reused,
            bytes_total,
            bytes_written,
            pinned_bytes,
            progress_pct,
            base_backup: self.base_backup.clone(),
            error_code: guard.error_code,
            error_message: guard.error_message.clone(),
            user_name: self.user_name.clone(),
            is_cluster: self.is_cluster,
        }
    }
}

/** Parameters required to register a new backup/restore job in [`BackupRegistry`]. */
#[derive(Debug, Clone)]
pub struct BackupJobRegistration {
    pub id: String,
    pub operation: BackupOperation,
    pub target_scope: String,
    pub destination: String,
    pub base_backup: Option<String>,
    pub user_name: String,
    pub is_cluster: bool,
}

#[derive(Default)]
struct RegistryInner {
    active: HashMap<String, Arc<BackupJobHandle>>,
    history: VecDeque<SystemBackup>,
}

/**
 * Per-database registry of active and recently finished online backup/restore jobs,
 * stored in `FileStore::caches()` and exposed through `system.backups`.
 */
pub struct BackupRegistry {
    max_concurrent_jobs: AtomicUsize,
    history_limit: AtomicUsize,
    inner: Mutex<RegistryInner>,
}

impl Default for BackupRegistry {
    fn default() -> Self {
        Self {
            max_concurrent_jobs: AtomicUsize::new(DEFAULT_BACKUP_MAX_CONCURRENT_JOBS),
            history_limit: AtomicUsize::new(DEFAULT_BACKUP_HISTORY_LIMIT),
            inner: Mutex::new(RegistryInner::default()),
        }
    }
}

impl BackupRegistry {
    /** Fetch or initialize the shared [`BackupRegistry`] cached on `files`. */
    pub fn of(files: &dyn FileStore) -> Arc<Self> {
        files.caches().get::<Self>()
    }

    /** Update concurrency and history limits from `<backups>` configuration. */
    pub fn configure(&self, max_concurrent_jobs: usize, history_limit: usize) {
        self.max_concurrent_jobs
            .store(max_concurrent_jobs.max(1), Ordering::Relaxed);
        self.history_limit.store(history_limit, Ordering::Relaxed);
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        while inner.history.len() > history_limit {
            inner.history.pop_front();
        }
    }

    /**
     * Reserve an active job slot in [`BackupState::Queued`].
     *
     * # Errors
     *
     * - `TOO_MANY_BACKUPS` if `max_concurrent_jobs` active jobs are already running.
     * - `BACKUP_ALREADY_EXISTS` if `reg.id` duplicates an active or retained historical job.
     */
    pub fn register_job(&self, reg: BackupJobRegistration) -> Result<Arc<BackupJobHandle>> {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let max_jobs = self.max_concurrent_jobs.load(Ordering::Relaxed).max(1);
        if inner.active.len() >= max_jobs {
            return Err(Error::new(
                ErrorCode::TooManyBackups,
                format!(
                    "Too many concurrent backup/restore jobs ({max_jobs} maximum); wait for an active job to finish or cancel one with KILL BACKUP"
                ),
            ));
        }
        if inner.active.contains_key(&reg.id) || inner.history.iter().any(|h| h.id == reg.id) {
            return Err(Error::new(
                ErrorCode::BackupAlreadyExists,
                format!("Backup or restore job with id '{}' already exists", reg.id),
            ));
        }

        let handle = Arc::new(BackupJobHandle {
            id: reg.id.clone(),
            operation: reg.operation,
            target_scope: reg.target_scope,
            destination: reg.destination,
            base_backup: reg.base_backup,
            user_name: reg.user_name,
            is_cluster: reg.is_cluster,
            registration_mode: JobRegistrationMode::Tracked,
            started_at_ms: now_unix_ms(),
            cancel_flag: Arc::new(AtomicBool::new(false)),
            files_total: AtomicU64::new(0),
            files_copied: AtomicU64::new(0),
            files_reused: AtomicU64::new(0),
            bytes_total: AtomicU64::new(0),
            bytes_written: AtomicU64::new(0),
            reused_bytes: AtomicU64::new(0),
            pinned_bytes: AtomicU64::new(0),
            state: Mutex::new(JobMutableState {
                status: BackupState::Queued,
                finished_at_ms: None,
                error_code: 0,
                error_message: String::new(),
            }),
        });
        inner.active.insert(reg.id, Arc::clone(&handle));
        Ok(handle)
    }

    /**
     * Move a finished job out of `active` into bounded `history` with its final state and
     * optional error metadata.
     */
    pub fn finish_job(
        &self,
        handle: &BackupJobHandle,
        final_state: BackupState,
        error: Option<&Error>,
    ) {
        debug_assert!(final_state.is_terminal());
        handle.set_pinned_bytes(0);
        {
            let mut guard = handle.state.lock().unwrap_or_else(PoisonError::into_inner);
            if !guard.status.is_terminal() {
                guard.status = final_state;
                guard.finished_at_ms = Some(now_unix_ms());
                if let Some(err) = error {
                    guard.error_code = err.error_code().number();
                    guard.error_message =
                        coordinator_sql::redact_sql_secrets(err.message()).into_owned();
                }
            }
        }
        if handle.registration_mode == JobRegistrationMode::ClusterShardChild {
            return;
        }
        let record = handle.snapshot();
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if inner.active.remove(&handle.id).is_some() {
            let limit = self.history_limit.load(Ordering::Relaxed);
            if limit > 0 {
                while inner.history.len() >= limit {
                    inner.history.pop_front();
                }
                inner.history.push_back(record);
            }
        }
    }

    /**
     * Cancel an active job by `id`, verifying ownership when `!can_kill_any`.
     *
     * # Returns
     *
     * The resulting status label (`"cancelling"` or `"cancelled"`).
     *
     * # Errors
     *
     * - `ACCESS_DENIED` if the job belongs to another user and `!can_kill_any`.
     * - `BACKUP_NOT_FOUND` if no matching active (or cancelled) job exists.
     */
    pub fn cancel_job(
        &self,
        id: &str,
        caller_user: &str,
        can_kill_any: bool,
    ) -> Result<&'static str> {
        let inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(handle) = inner.active.get(id) {
            if !can_kill_any && handle.user_name != caller_user {
                return Err(Error::new(
                    ErrorCode::AccessDenied,
                    format!(
                        "Access denied: user '{caller_user}' cannot cancel backup job '{id}' owned by '{}'",
                        handle.user_name
                    ),
                ));
            }
            let next = handle.request_cancel();
            return Ok(next.as_str());
        }
        if let Some(hist) = inner.history.iter().rev().find(|h| h.id == id) {
            if !can_kill_any && hist.user_name != caller_user {
                return Err(Error::new(
                    ErrorCode::AccessDenied,
                    format!(
                        "Access denied: user '{caller_user}' cannot cancel backup job '{id}' owned by '{}'",
                        hist.user_name
                    ),
                ));
            }
            if hist.status == BackupState::Cancelled.as_str() {
                return Ok(BackupState::Cancelled.as_str());
            }
        }
        Err(Error::new(
            ErrorCode::BackupNotFound,
            format!("Active backup or restore job '{id}' not found"),
        ))
    }

    /**
     * Cancel a local active job unconditionally (used by cluster `REQUEST_KILL_BACKUP`
     * RPCs where coordinator-side RBAC already passed).
     *
     * Returns `true` if a live job was found and signalled, `false` otherwise.
     */
    pub fn cancel_local_unconditional(&self, id: &str) -> bool {
        let inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(handle) = inner.active.get(id) {
            handle.request_cancel();
            true
        } else {
            false
        }
    }

    /** Look up a currently active job handle by `id`. */
    pub fn get_active(&self, id: &str) -> Option<Arc<BackupJobHandle>> {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .active
            .get(id)
            .cloned()
    }
}

impl BackupSource for BackupRegistry {
    fn snapshot(&self) -> Vec<SystemBackup> {
        let inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let mut out = Vec::with_capacity(inner.active.len() + inner.history.len());
        for job in inner.active.values() {
            out.push(job.snapshot());
        }
        out.extend(inner.history.iter().cloned());
        out.sort_by(|a, b| {
            b.started_at_ms
                .cmp(&a.started_at_ms)
                .then_with(|| a.id.cmp(&b.id))
        });
        out
    }
}

/**
 * RAII guard owned by coordinator-level distributed cluster backup/restore jobs (Phase 6)
 * to keep `system.backups` (`is_cluster = true`) and `KILL BACKUP` synchronized cleanly.
 */
pub struct ClusterBackupHandle {
    registry: Arc<BackupRegistry>,
    job: Arc<BackupJobHandle>,
    finished: AtomicBool,
}

impl ClusterBackupHandle {
    /** Create a cluster handle wrapping an already-registered job. */
    pub fn new(registry: Arc<BackupRegistry>, job: Arc<BackupJobHandle>) -> Self {
        job.transition(BackupState::Running);
        Self {
            registry,
            job,
            finished: AtomicBool::new(false),
        }
    }

    /** Access the underlying [`BackupJobHandle`] for live progress updates and cancellation. */
    pub fn job(&self) -> &Arc<BackupJobHandle> {
        &self.job
    }

    /** Mark the cluster job completed and archive it in `system.backups` history. */
    pub fn complete(&self) {
        if !self.finished.swap(true, Ordering::AcqRel) {
            self.registry
                .finish_job(&self.job, BackupState::Completed, None);
        }
    }

    /** Mark the cluster job failed or cancelled and archive it in `system.backups` history. */
    pub fn fail(&self, error: &Error) {
        if !self.finished.swap(true, Ordering::AcqRel) {
            let state = if error.error_code() == ErrorCode::BackupWasCancelled {
                BackupState::Cancelled
            } else {
                BackupState::Failed
            };
            self.registry.finish_job(&self.job, state, Some(error));
        }
    }
}

impl Drop for ClusterBackupHandle {
    fn drop(&mut self) {
        if !self.finished.swap(true, Ordering::AcqRel) {
            let err = Error::new(
                ErrorCode::BackupWasCancelled,
                "cluster backup job dropped before completion",
            );
            self.registry
                .finish_job(&self.job, BackupState::Cancelled, Some(&err));
        }
    }
}
