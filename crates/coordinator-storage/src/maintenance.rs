/*!
 * Background maintenance of a table: what an engine does apart from the statements (merge
 * parts, rewrite sparse blocks, remove replaced parts), in two steps.
 *
 * 1. **Plan** ([`StorageTable::plan_maintenance`](crate::StorageTable::plan_maintenance)): on a
 *    connection, after a statement that wrote the table and when the database is opened, the
 *    engine chooses its next steps and returns each as a [`MaintenanceTask`] that holds
 *    everything it reads: immutable files, shared versions. Nothing is written yet.
 * 2. **Run** ([`MaintenanceTask::run`]): on a thread of the process's maintenance pool, the
 *    task does the work and publishes the result itself, under whatever short lock of the
 *    table it needs. It checks its [`Cancel`] between units of work (granules), so a cancel
 *    stops it soon. A task that ends well may name the steps that follow
 *    ([`MaintenanceTask::next`]), so maintenance chains on without a statement.
 *
 * A task that does not end well is [discarded](MaintenanceTask::discard): it removes what it
 * wrote. Rows and their order of visibility never change through maintenance.
 */

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/**
 * The cancel flag of one maintenance task, shared by the task and the scheduler that runs
 * it. Cloning shares the flag.
 *
 * # Examples
 *
 * ```
 * use coordinator_storage::Cancel;
 *
 * let cancel = Cancel::default();
 * let seen = cancel.clone();
 * assert!(!seen.is_cancelled());
 * cancel.cancel();
 * assert!(seen.is_cancelled());
 * ```
 */
#[derive(Debug, Clone, Default)]
pub struct Cancel(Arc<AtomicBool>);

impl Cancel {
    /** Ask the task to stop: it stops at its next check. */
    pub fn cancel(&self) {
        self.0.store(true, Ordering::Relaxed);
    }

    /** Whether the task was asked to stop. */
    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

/** How [`MaintenanceTask::run`] ended without an error. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ran {
    /** The work is done and published. */
    Done,
    /** The task saw its [`Cancel`] and stopped: it is discarded. */
    Cancelled,
    /** The process memory budget is full: keep the task and retry it after a delay. */
    Retry,
}

/**
 * How busy the process's maintenance pool is when a task is planned: the engine sizes the
 * step by it, as the engine sizes a merge by the free entries of its background pool
 * (`getMaxSourcePartsBytesForMerge`), so a busy pool takes smaller merges that finish
 * sooner.
 *
 * # Examples
 *
 * ```
 * use coordinator_storage::MaintenanceBudget;
 *
 * let budget = MaintenanceBudget { entries: 32, scheduled: 30 };
 * assert_eq!(budget.free(), 2);
 * ```
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MaintenanceBudget {
    /** The tasks the pool holds at most, running and queued. */
    pub entries: usize,
    /** The tasks it holds now, of every database of the process. */
    pub scheduled: usize,
}

impl MaintenanceBudget {
    /** The entries the pool has free. */
    pub fn free(&self) -> usize {
        self.entries.saturating_sub(self.scheduled)
    }

    /**
     * The budget of an idle pool, in which every step takes its largest size: what a
     * caller outside the pool (a test) plans with.
     */
    pub fn idle() -> MaintenanceBudget {
        MaintenanceBudget {
            entries: 1,
            scheduled: 0,
        }
    }
}

/**
 * One step of a table's maintenance, planned on a connection and run on a thread of the
 * maintenance pool (see the [module documentation](self)). It owns everything it reads and
 * writes: a task never reaches a connection or a page store.
 *
 * Dropping a task without [`discard`](MaintenanceTask::discard) leaves what it wrote for the
 * engine to find at the next open; the scheduler discards every task that does not end well.
 */
pub trait MaintenanceTask: Send {
    /**
     * Do the step and publish its result. Checks `cancel` between units of work.
     *
     * # Returns
     *
     * [`Ran::Done`], or [`Ran::Cancelled`] when `cancel` was set.
     *
     * # Errors
     *
     * The engine's read and write errors; the scheduler then discards the task.
     */
    fn run(&mut self, cancel: &Cancel) -> coordinator_types::Result<Ran>;

    /**
     * Remove what the task wrote and has not published, and let go of what it holds. Errors
     * are dropped: what is left, the engine removes at the next open.
     */
    fn discard(self: Box<Self>);

    /**
     * The steps that follow a task that ended with [`Ran::Done`], the task let go of first;
     * `budget` says how busy the pool is. The default is none.
     */
    fn next(self: Box<Self>, budget: MaintenanceBudget) -> Vec<Box<dyn MaintenanceTask>> {
        let _ = budget;
        Vec::new()
    }

    /** How long after it is handed over the task runs. The default is at once. */
    fn delay(&self) -> Duration {
        Duration::ZERO
    }

    /**
     * Whether `SYSTEM STOP MERGES`, `OPTIMIZE TABLE`, and `DROP TABLE` stop the task. A task
     * that says no goes on (a cleanup of replaced parts), and is only let go of with the
     * database. The default is yes.
     */
    fn stoppable(&self) -> bool {
        true
    }
}
