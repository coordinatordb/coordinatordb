/*!
 * Background maintenance: the process's maintenance pool, and each database's tasks on it
 * (see [`coordinator_storage::maintenance`] for the two steps of a task).
 *
 * # Who does what
 *
 * * **Plan**, on a connection: after a statement that wrote a table, the connection asks the
 *   table for its next steps ([`StorageTable::plan_maintenance`]) and hands each task to its
 *   database's [`DbMaintenance`]. The first connection of the process to open a database plans
 *   for every table, so a database opened again merges what it holds without waiting for a
 *   write.
 * * **Run**, on a thread of the [pool](Pool): the task does the work and publishes the result
 *   itself, under a short lock of the table, with no lock of the database held. It checks its
 *   cancel flag between units of work. A task that ended well names the steps that follow
 *   ([`MaintenanceTask::next`]), so maintenance chains on without a statement, for an in-memory
 *   database as for one on disk. A task that says so waits first
 *   ([`MaintenanceTask::delay`]): a cleanup of replaced parts.
 *
 * # Stopping
 *
 * `SYSTEM STOP MERGES [t]` cancels the stoppable tasks of the table (of every table of the
 * connection's databases without one) and plans no more of them until `SYSTEM START MERGES`;
 * the state is the process's, kept while the database is open.
 * `OPTIMIZE TABLE` of a stopped table fails with `MERGES_STOPPED`. `OPTIMIZE TABLE` and
 * `DROP TABLE` cancel the table's stoppable tasks and wait for the running ones to stop. A
 * cleanup goes on through all of these: replaced parts go whether merges run or not. When the
 * last connection of the process lets go of a database, every task is cancelled and it waits
 * for the running ones to stop: then nothing holds the database, and its lock goes.
 *
 * Errors of a task are dropped: the statements have succeeded, and a step that failed is
 * planned again by the table's next statement. A test watches the steps through the engines'
 * observers.
 *
 * [`StorageTable::plan_maintenance`]: coordinator_storage::StorageTable::plan_maintenance
 */

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::time::{Duration, Instant};

use coordinator_catalog::Catalog;
use coordinator_files::FileStore;
use coordinator_storage::{MaintenanceBudget, MaintenanceTask, Ran, StorageSession};
use coordinator_types::{Error, ErrorCode, Result};

use crate::engine::SqlEngine;
use crate::metrics::MaintenanceMetricsSnapshot;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PoolConfig {
    threads: usize,
    entries: usize,
}

impl PoolConfig {
    fn new(threads: usize, tasks_per_thread: usize) -> Result<Self> {
        threads
            .checked_mul(tasks_per_thread)
            .filter(|_| threads > 0 && tasks_per_thread > 0)
            .map(|entries| Self { threads, entries })
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::ConfigurationError,
                    "background_threads and background_tasks_per_thread must be positive and their product must fit this platform",
                )
            })
    }

    fn require_compatible(self, requested: Self) -> Result<()> {
        if self == requested {
            return Ok(());
        }
        Err(Error::new(
            ErrorCode::ConfigurationError,
            format!(
                "background pool is already configured with {} threads and {} task entries, not {} and {}",
                self.threads, self.entries, requested.threads, requested.entries
            ),
        ))
    }
}

static POOL: OnceLock<Pool> = OnceLock::new();

/** Configure the process-wide pool before its first use; repeated identical calls are valid. */
pub(crate) fn configure_pool(threads: usize, tasks_per_thread: usize) -> Result<()> {
    let requested = PoolConfig::new(threads, tasks_per_thread)?;
    if POOL.get().is_none() {
        let _ = POOL.set(Pool::new(requested));
    }
    pool().config.require_compatible(requested)
}

// ---- The pool ----------------------------------------------------------------------

/**
 * The process's maintenance pool, started with its first job and kept for the life of
 * the process, running the tasks of every database.
 */
struct Pool {
    config: PoolConfig,
    state: Mutex<PoolState>,
    /** Wakes a thread for a job queued now, or one whose time came. */
    work: Condvar,
    /**
     * The tasks queued or running, of every database, those still waiting out a delay left out:
     * the budget's `scheduled`.
     */
    scheduled: AtomicUsize,
    /** Pool worker threads currently executing a job. */
    active: AtomicUsize,
    /** Cumulative maintenance tasks that completed with `Ran::Done`. */
    tasks_completed: AtomicU64,
    /** Cumulative maintenance tasks that failed or panicked. */
    tasks_failed: AtomicU64,
    /** Cumulative maintenance tasks rescheduled with `Ran::Retry`. */
    tasks_retried: AtomicU64,
    /** Set once the threads are started ([`Pool::start`]). */
    started: OnceLock<()>,
}

/** The jobs of the pool. */
#[derive(Default)]
struct PoolState {
    /** The jobs to do now, oldest first. */
    now: VecDeque<Job>,
    /** The jobs to do later (a task that waits first), soonest first. */
    later: BinaryHeap<Reverse<Delayed>>,
    /** The number the next delayed job takes, which orders jobs due at the same instant. */
    next_delayed: u64,
}

/** One job executed by the shared process maintenance pool. */
enum Job {
    /** Table maintenance task `id` of database `db`. */
    Maintenance { db: Arc<DbMaintenance>, id: u64 },
    /** Periodic scheduled task from [`crate::scheduler`]. */
    Scheduled {
        task: Arc<crate::scheduler::ScheduledTask>,
        generation: u64,
        immediate: bool,
    },
    /** One-shot background closure reusing existing pool worker threads. */
    OneShot {
        #[allow(dead_code)]
        name: &'static str,
        job: Box<dyn FnOnce() + Send + 'static>,
    },
}

/** A job due at `due`. */
struct Delayed {
    due: Instant,
    sequence: u64,
    job: Job,
}

impl PartialEq for Delayed {
    fn eq(&self, other: &Self) -> bool {
        (self.due, self.sequence) == (other.due, other.sequence)
    }
}

impl Eq for Delayed {}

impl PartialOrd for Delayed {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Delayed {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.due, self.sequence).cmp(&(other.due, other.sequence))
    }
}

/** The process's pool; its threads start with its first job ([`Pool::start`]). */
fn pool() -> &'static Pool {
    POOL.get_or_init(|| {
        let defaults = crate::EngineConfig::default();
        Pool::new(
            PoolConfig::new(
                defaults.background_threads,
                defaults.background_tasks_per_thread,
            )
            .expect("the built-in pool defaults are valid"),
        )
    })
}

impl Pool {
    fn new(config: PoolConfig) -> Self {
        Self {
            config,
            state: Mutex::new(PoolState::default()),
            work: Condvar::new(),
            scheduled: AtomicUsize::new(0),
            active: AtomicUsize::new(0),
            tasks_completed: AtomicU64::new(0),
            tasks_failed: AtomicU64::new(0),
            tasks_retried: AtomicU64::new(0),
            started: OnceLock::new(),
        }
    }

    /**
     * Start the threads, once. A plan reads the pool's budget for every table a statement
     * wrote, of any engine; the threads wait for the first task instead, so a process
     * whose tables plan none starts none.
     */
    fn start(&'static self) {
        self.started.get_or_init(|| {
            for n in 0..self.config.threads {
                // A thread that cannot be started leaves the others to do the work; with none
                // at all, tasks wait in the queue and are discarded when their database closes.
                let _ = std::thread::Builder::new()
                    .name(format!("coordinator-maintenance-{n}"))
                    .spawn(move || self.serve());
            }
        });
    }

    /** The jobs, locked. Each change is one step, so a poisoned lock is taken over. */
    fn state(&self) -> MutexGuard<'_, PoolState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /** How busy the pool is, for a task planned now. */
    fn budget(&self) -> MaintenanceBudget {
        MaintenanceBudget {
            entries: self.config.entries,
            scheduled: self.scheduled.load(Ordering::Relaxed),
        }
    }

    /** Queue `job` to be done now. */
    fn push(&'static self, job: Job) {
        self.start();
        self.state().now.push_back(job);
        self.work.notify_one();
    }

    /** Queue `job` to be done once `delay` has passed. */
    fn push_later(&'static self, job: Job, delay: Duration) {
        self.start();
        let mut state = self.state();
        let sequence = state.next_delayed;
        state.next_delayed += 1;
        state.later.push(Reverse(Delayed {
            due: Instant::now() + delay,
            sequence,
            job,
        }));
        drop(state);
        // The new job may be due before the one a waiting thread sleeps until.
        self.work.notify_one();
    }

    /**
     * A thread's loop: take the next job due and do it. A panic of a job is caught here
     * too, so no thread of the pool is lost to one.
     */
    fn serve(&self) {
        struct ActiveGuard<'a>(&'a AtomicUsize);
        impl Drop for ActiveGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::Relaxed);
            }
        }
        loop {
            let job = self.next_job();
            self.active.fetch_add(1, Ordering::Relaxed);
            let _active = ActiveGuard(&self.active);
            match job {
                Job::Maintenance { db, id } => {
                    let _ = catch_unwind(AssertUnwindSafe(|| db.work(id)));
                }
                Job::Scheduled {
                    task,
                    generation,
                    immediate,
                } => {
                    let _ = catch_unwind(AssertUnwindSafe(|| {
                        crate::scheduler::run_scheduled(task, generation, immediate)
                    }));
                }
                Job::OneShot { job, .. } => {
                    let _ = catch_unwind(AssertUnwindSafe(job));
                }
            }
        }
    }

    /** The next job due, waiting until there is one. */
    fn next_job(&self) -> Job {
        let mut state = self.state();
        loop {
            let now = Instant::now();
            while state
                .later
                .peek()
                .is_some_and(|Reverse(delayed)| delayed.due <= now)
            {
                let Some(Reverse(delayed)) = state.later.pop() else {
                    break;
                };
                state.now.push_back(delayed.job);
            }
            if let Some(job) = state.now.pop_front() {
                return job;
            }
            state = match state.later.peek().map(|Reverse(delayed)| delayed.due) {
                Some(due) => {
                    self.work
                        .wait_timeout(state, due - now)
                        .unwrap_or_else(PoisonError::into_inner)
                        .0
                }
                None => self
                    .work
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner),
            };
        }
    }
}

/** Queue one periodic scheduled task for immediate execution on the maintenance pool. */
pub(crate) fn push_scheduled_now(task: Arc<crate::scheduler::ScheduledTask>, generation: u64) {
    pool().push(Job::Scheduled {
        task,
        generation,
        immediate: true,
    });
}

/** Queue one periodic scheduled task to run after `delay` on the maintenance pool. */
pub(crate) fn push_scheduled_later(
    task: Arc<crate::scheduler::ScheduledTask>,
    delay: Duration,
    generation: u64,
) {
    pool().push_later(
        Job::Scheduled {
            task,
            generation,
            immediate: false,
        },
        delay,
    );
}

/** Queue a one-shot background closure on the shared process maintenance pool without spawning a new OS thread. */
pub(crate) fn spawn_background_job(name: &'static str, job: impl FnOnce() + Send + 'static) {
    pool().push(Job::OneShot {
        name,
        job: Box::new(job),
    });
}

/**
 * Snapshot background maintenance pool workers, queue depth, task outcomes, and database
 * maintenance slots without initializing the pool or any missing database cache slot.
 */
pub(crate) fn maintenance_metrics(files: &dyn FileStore) -> MaintenanceMetricsSnapshot {
    let mut snap = if let Some(p) = POOL.get() {
        let (queued_now, queued_delayed) = {
            let state = p.state();
            (state.now.len(), state.later.len())
        };
        MaintenanceMetricsSnapshot {
            threads: p.config.threads,
            capacity: p.config.entries,
            active: p.active.load(Ordering::Relaxed),
            queued_now,
            queued_delayed,
            tasks_completed: p.tasks_completed.load(Ordering::Relaxed),
            tasks_failed: p.tasks_failed.load(Ordering::Relaxed),
            tasks_retried: p.tasks_retried.load(Ordering::Relaxed),
            ..MaintenanceMetricsSnapshot::default()
        }
    } else {
        let defaults = crate::EngineConfig::default();
        MaintenanceMetricsSnapshot {
            threads: defaults.background_threads,
            capacity: defaults
                .background_threads
                .saturating_mul(defaults.background_tasks_per_thread),
            ..MaintenanceMetricsSnapshot::default()
        }
    };

    if let Some(db) = files.caches().try_get::<DbMaintenance>() {
        let state = db.state();
        for slot in state.tasks.values() {
            if slot.running {
                snap.db_active_tasks += 1;
            } else if slot.delayed {
                snap.db_delayed_tasks += 1;
            }
        }
        snap.db_stopped_tables = state.stopped.tables.len();
        snap.db_all_stopped = state.stopped.all;
    }
    snap
}

// ---- One database's tasks ----------------------------------------------------------

/**
 * The background maintenance of one database: its tasks, the tables whose maintenance is
 * stopped, and the connections that use it. One per database in the process
 * (`files.caches().get::<DbMaintenance>()`), so every connection to the database shares
 * it, and it goes with the database's caches.
 */
#[derive(Default)]
pub(crate) struct DbMaintenance {
    state: Mutex<DbState>,
    files: Option<Weak<dyn coordinator_files::FileStore>>,
    /** Wakes the waits for running tasks to stop ([`DbMaintenance::cancel`], [`DbMaintenance::leave`]). */
    idle: Condvar,
}

/** What [`DbMaintenance`] keeps. */
#[derive(Default)]
struct DbState {
    /** The user connections that have the database open ([`MaintenanceUser`]). */
    users: usize,
    /** The id the next task takes. */
    next_id: u64,
    /** The tasks, by id. */
    tasks: HashMap<u64, Slot>,
    stopped: Stopped,
}

/** One task of the database. */
struct Slot {
    table_id: u128,
    /** A thread of the pool is working on it; `task` is empty meanwhile. */
    running: bool,
    cancel: coordinator_storage::Cancel,
    task: Option<Box<dyn MaintenanceTask>>,
    /** It waits out a delay first ([`MaintenanceTask::delay`]): the budget does not count it. */
    delayed: bool,
    /** What [`MaintenanceTask::stoppable`] said. */
    stoppable: bool,
}

/**
 * The tables whose maintenance is stopped: every table but those in `tables` when `all`,
 * else those in `tables`.
 */
#[derive(Default)]
struct Stopped {
    all: bool,
    tables: HashSet<u128>,
}

impl Stopped {
    /** Whether the maintenance of table `table_id` is stopped. */
    fn has(&self, table_id: u128) -> bool {
        self.all != self.tables.contains(&table_id)
    }

    /** Stop (`stop`) or start the maintenance of table `table_id`, or of every table when `None`. */
    fn set(&mut self, table_id: Option<u128>, stop: bool) {
        match table_id {
            Some(id) if self.has(id) != stop => {
                if !self.tables.remove(&id) {
                    self.tables.insert(id);
                }
            }
            Some(_) => {}
            None => {
                self.all = stop;
                self.tables.clear();
            }
        }
    }
}

impl DbMaintenance {
    /** The state, locked. Each change is one step, so a poisoned lock is taken over. */
    fn state(&self) -> MutexGuard<'_, DbState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /**
     * Count a user connection that opened the database.
     *
     * # Returns
     *
     * Whether it is the only one: it then plans for every table.
     */
    fn join(&self) -> bool {
        let mut state = self.state();
        state.users += 1;
        state.users == 1
    }

    /**
     * Uncount a user connection that let go of the database. The last one cancels every
     * task, discards those that wait, and waits for the running ones to stop, so nothing
     * holds the database afterwards.
     */
    fn leave(&self) {
        let mut state = self.state();
        state.users -= 1;
        if state.users > 0 {
            return;
        }
        let waiting = take_waiting(&mut state, |_| true);
        while state.tasks.values().any(|slot| slot.running) {
            state = self
                .idle
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
        drop(state);
        discard_all(waiting);
    }

    /** Whether the maintenance of table `table_id` is stopped (`SYSTEM STOP MERGES`). */
    pub(crate) fn stopped(&self, table_id: u128) -> bool {
        self.state().stopped.has(table_id)
    }

    /**
     * Cancel the stoppable tasks of table `table_id` (of every table when `None`): those
     * waiting are discarded, the running ones are told to stop and waited for. A running
     * task waits for no connection (a merge gives up its wait for the table's DML lock at its
     * cancel), so the wait ends even while the caller holds a lock. `stop` also stops the
     * table's maintenance until [`DbMaintenance::start`].
     */
    pub(crate) fn cancel(&self, table_id: Option<u128>, stop: bool) {
        let mut state = self.state();
        if stop {
            state.stopped.set(table_id, true);
        }
        let of_table =
            |slot: &Slot| slot.stoppable && table_id.is_none_or(|id| slot.table_id == id);
        let waiting = take_waiting(&mut state, of_table);
        while state
            .tasks
            .values()
            .any(|slot| of_table(slot) && slot.running)
        {
            state = self
                .idle
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
        drop(state);
        discard_all(waiting);
    }

    /** Let the maintenance of table `table_id` (of every table when `None`) run again. */
    pub(crate) fn start(&self, table_id: Option<u128>) {
        self.state().stopped.set(table_id, false);
    }

    /**
     * Take a task planned for table `table_id` of the database: queue it on the pool, or
     * discard it when no user has the database open, or it is stoppable and its table's
     * maintenance is stopped.
     */
    fn submit(self: &Arc<Self>, table_id: u128, task: Box<dyn MaintenanceTask>) {
        let mut state = self.state();
        if state.users == 0 || (task.stoppable() && state.stopped.has(table_id)) {
            drop(state);
            discard_all(vec![task]);
            return;
        }
        self.queue(&mut state, table_id, task);
    }

    /** Give `task` a slot and a place on the pool, now or after its delay. */
    fn queue(
        self: &Arc<Self>,
        state: &mut DbState,
        table_id: u128,
        task: Box<dyn MaintenanceTask>,
    ) {
        let id = state.next_id;
        state.next_id += 1;
        let delay = task.delay();
        let delayed = !delay.is_zero();
        let stoppable = task.stoppable();
        let pool = pool();
        // Counted before the slot can be seen: a cancel that takes the queued slot uncounts
        // it, and must never take the count below zero.
        if !delayed {
            pool.scheduled.fetch_add(1, Ordering::Relaxed);
        }
        let cancel = coordinator_storage::Cancel::default();
        state.tasks.insert(
            id,
            Slot {
                table_id,
                running: false,
                cancel,
                task: Some(task),
                delayed,
                stoppable,
            },
        );
        let job = Job::Maintenance {
            db: Arc::clone(self),
            id,
        };
        if delayed {
            pool.push_later(job, delay);
        } else {
            pool.push(job);
        }
    }

    /**
     * Do the pool's job: run task `id`, unless a cancel took it first. One that ended well
     * names what follows ([`MaintenanceTask::next`]); any other is discarded, while its slot
     * still shows it running, so a wait for it to stop ends only once its files are gone.
     */
    fn work(self: &Arc<Self>, id: u64) {
        let mut state = self.state();
        let no_users = state.users == 0;
        let Some(slot) = state.tasks.get_mut(&id) else {
            return;
        };
        let Some(mut task) = slot.task.take() else {
            return;
        };
        if slot.cancel.is_cancelled() || no_users {
            let delayed = slot.delayed;
            state.tasks.remove(&id);
            self.idle.notify_all();
            drop(state);
            if !delayed {
                pool().scheduled.fetch_sub(1, Ordering::Relaxed);
            }
            discard_all(vec![task]);
            return;
        }
        slot.running = true;
        let (cancel, delayed) = (slot.cancel.clone(), slot.delayed);
        drop(state);
        let recovery = self.files.as_ref().and_then(Weak::upgrade).map(|files| {
            let journal = files.caches().get::<coordinator_files::RecoveryJournal>();
            let group = journal.begin();
            let io = Arc::new(coordinator_files::QueryIo::default());
            io.set_recovery_group(group);
            (files, journal, group, io)
        });
        let _recovery_scope = recovery.as_ref().map(|(_, _, _, io)| io.enter());
        let mut ran = catch_unwind(AssertUnwindSafe(|| task.run(&cancel)));
        if let Some((files, journal, group, io)) = &recovery {
            if matches!(ran, Ok(Ok(Ran::Done))) {
                if io.recovery_dirty()
                    && let Err(error) = journal.commit(files.as_ref(), *group, io.recovery_sync())
                {
                    journal.abort(*group);
                    ran = Ok(Err(error));
                }
            } else {
                // Failed, cancelled, panicked, or retried maintenance must never publish
                // partial file operations into the PITR recovery journal.
                journal.abort(*group);
            }
        }
        drop(_recovery_scope);
        let pool = pool();
        if !delayed {
            pool.scheduled.fetch_sub(1, Ordering::Relaxed);
        }
        if matches!(ran, Ok(Ok(Ran::Retry))) {
            pool.tasks_retried.fetch_add(1, Ordering::Relaxed);
            self.retry(id, task);
            return;
        }
        let next = if matches!(ran, Ok(Ok(Ran::Done))) {
            pool.tasks_completed.fetch_add(1, Ordering::Relaxed);
            catch_unwind(AssertUnwindSafe(|| task.next(pool.budget()))).unwrap_or_default()
        } else {
            pool.tasks_failed.fetch_add(1, Ordering::Relaxed);
            discard_all(vec![task]);
            Vec::new()
        };
        self.finish(id, next);
    }

    /** Keep a memory-limited task and retry it after the pool has had time to release memory. */
    fn retry(self: &Arc<Self>, id: u64, task: Box<dyn MaintenanceTask>) {
        let mut state = self.state();
        let no_users = state.users == 0;
        let Some(slot) = state.tasks.get_mut(&id) else {
            self.idle.notify_all();
            drop(state);
            discard_all(vec![task]);
            return;
        };
        if slot.cancel.is_cancelled() || no_users {
            state.tasks.remove(&id);
            self.idle.notify_all();
            drop(state);
            discard_all(vec![task]);
            return;
        }
        slot.running = false;
        slot.task = Some(task);
        slot.delayed = true;
        self.idle.notify_all();
        drop(state);
        pool().push_later(
            Job::Maintenance {
                db: Arc::clone(self),
                id,
            },
            Duration::from_millis(100),
        );
    }

    /**
     * End task `id`: forget its slot and queue the tasks that follow it, in one step, so a
     * cancel that comes either finds them queued or, having told this one to stop, keeps them
     * from being queued at all.
     */
    fn finish(self: &Arc<Self>, id: u64, next: Vec<Box<dyn MaintenanceTask>>) {
        let mut state = self.state();
        let Some(slot) = state.tasks.remove(&id) else {
            drop(state);
            discard_all(next);
            return;
        };
        let mut dropped = Vec::new();
        for task in next {
            let stopped = task.stoppable()
                && (slot.cancel.is_cancelled() || state.stopped.has(slot.table_id));
            if stopped || state.users == 0 {
                dropped.push(task);
            } else {
                self.queue(&mut state, slot.table_id, task);
            }
        }
        drop(state);
        self.idle.notify_all();
        discard_all(dropped);
    }
}

/**
 * Take the tasks of `state` that `pick` picks out of it when they wait, and tell the running
 * ones to stop.
 *
 * # Returns
 *
 * The waiting tasks, for the caller to discard once it let go of the state.
 */
fn take_waiting(
    state: &mut DbState,
    pick: impl Fn(&Slot) -> bool,
) -> Vec<Box<dyn MaintenanceTask>> {
    let mut waiting = Vec::new();
    let mut queued = 0;
    state.tasks.retain(|_, slot| {
        if !pick(slot) {
            return true;
        }
        slot.cancel.cancel();
        if slot.running {
            return true;
        }
        queued += usize::from(!slot.delayed);
        waiting.extend(slot.task.take());
        false
    });
    // A queued task leaves the pool's count here; its job finds no slot and does nothing.
    pool().scheduled.fetch_sub(queued, Ordering::Relaxed);
    waiting
}

/** Discard `tasks`; a panic of one does not keep the others. */
fn discard_all(tasks: Vec<Box<dyn MaintenanceTask>>) {
    for task in tasks {
        let _ = catch_unwind(AssertUnwindSafe(|| task.discard()));
    }
}

// ---- The connection's side ---------------------------------------------------------

/**
 * A connection's hold on server maintenance. The last connection to leave stops the server's
 * tasks (see [`DbMaintenance::leave`]).
 */
pub(crate) struct MaintenanceUser {
    db: Arc<DbMaintenance>,
}

impl Drop for MaintenanceUser {
    fn drop(&mut self) {
        self.db.leave();
    }
}

/** The maintenance of the database `session` reaches. */
pub(crate) fn maintenance_of(session: &StorageSession) -> Arc<DbMaintenance> {
    session.files().caches().get_with(|| DbMaintenance {
        files: Some(Arc::downgrade(session.shared_files())),
        ..DbMaintenance::default()
    })
}

/** `MERGES_STOPPED` `merges of table <name> are stopped (SYSTEM STOP MERGES)`. */
pub(crate) fn merges_stopped(table: &str) -> Error {
    Error::new(
        ErrorCode::MergesStopped,
        format!("merges of table {table} are stopped (SYSTEM STOP MERGES)"),
    )
}

impl SqlEngine {
    pub(crate) fn join_maintenance(&mut self) {
        let db = maintenance_of(&self.session);
        let first = db.join();
        self.maintenance.push(MaintenanceUser { db });
        if first {
            self.session.pin_snapshot();
            self.plan_tables(None);
            self.session.end_statement();
            self.session.unpin_snapshot();
        }
    }
    pub(crate) fn plan_tables(&mut self, table_id: Option<u128>) {
        let ids = table_id.map_or_else(
            || {
                self.snapshot
                    .tables()
                    .unwrap_or_default()
                    .iter()
                    .map(|table| table.storage.table_id)
                    .collect()
            },
            |id| vec![id],
        );
        self.session.end_statement();
        for id in ids {
            let _ = self.plan_table(id);
        }
        self.session.end_statement();
    }
    pub(crate) fn settle_maintenance(&mut self) {
        let queued = self.session.take_maintenance();
        if queued.is_empty() {
            return;
        }
        self.session.end_statement();
        self.refresh_snapshot();
        for id in queued {
            let _ = self.plan_table(id);
        }
        self.session.end_statement();
    }
    fn plan_table(&mut self, table_id: u128) -> Result<()> {
        let Some(def) = self.snapshot.table_by_uuid(table_id).cloned() else {
            return Ok(());
        };
        let db = self
            .snapshot
            .database_of_table(table_id)
            .unwrap_or(coordinator_types::DatabaseId::TEMPORARY);
        self.install_stored_mutations(db, &def)?;
        let table = self.session.table(&self.snapshot, db, &def)?;
        let maintenance = maintenance_of(&self.session);
        for task in table.plan_maintenance(self.session.read(), pool().budget())? {
            maintenance.submit(table_id, task);
        }
        Ok(())
    }
}

/**
 * Cancel the background tasks of the table `table_id` of the database `session` reaches,
 * before a statement replaces what they read (`OPTIMIZE TABLE`, `DROP TABLE`), and wait for
 * the running ones to stop ([`DbMaintenance::cancel`]: the wait ends even while the caller
 * holds a lock).
 */
pub(crate) fn cancel_table_maintenance(session: &StorageSession, table_id: u128) {
    maintenance_of(session).cancel(Some(table_id), false);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pool_keeps_its_configured_worker_and_task_capacities() {
        let pool = Pool::new(PoolConfig {
            threads: 3,
            entries: 12,
        });
        assert_eq!(pool.config.threads, 3);
        assert_eq!(pool.budget().entries, 12);
        assert_eq!(pool.budget().scheduled, 0);
    }

    #[test]
    fn identical_reconfiguration_is_valid_and_a_different_pool_is_refused() {
        let current = PoolConfig::new(3, 4).unwrap();
        current.require_compatible(current).unwrap();
        let error = current
            .require_compatible(PoolConfig::new(2, 4).unwrap())
            .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::ConfigurationError);
    }

    #[test]
    fn invalid_pool_arithmetic_is_refused_without_touching_the_process_pool() {
        for (threads, tasks_per_thread) in [(0, 2), (2, 0), (usize::MAX, 2)] {
            let error = configure_pool(threads, tasks_per_thread).unwrap_err();
            assert_eq!(error.error_code(), ErrorCode::ConfigurationError);
        }
    }
}
