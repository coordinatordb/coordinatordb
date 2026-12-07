/*!
 * Unified periodic background scheduler running on the process maintenance pool.
 *
 * Subsystems such as buffered system log flushers (`system.client_history`) and server
 * session reapers register repeating tasks through [`schedule_periodic`] without spawning
 * dedicated idle threads. Dropping the returned [`ScheduledHandle`] cancels the task,
 * waits for any in-flight tick to finish, and immediately drops the closure so captured
 * resources are released without waiting for the next timer interval.
 */

use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::ThreadId;
use std::time::Duration;

use crate::background;

/** Minimum interval accepted by [`schedule_periodic`] to prevent busy-spin timers. */
const MIN_INTERVAL: Duration = Duration::from_millis(10);

/** Shared state for one scheduled periodic task. */
pub(crate) struct ScheduledTask {
    name: &'static str,
    interval: Duration,
    state: Mutex<TaskState>,
    callback: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
    done: Condvar,
}

#[derive(Default)]
struct TaskState {
    cancelled: bool,
    running_thread: Option<ThreadId>,
    queued_now: bool,
    generation: u64,
}

/**
 * RAII handle to a periodic background task scheduled on the shared maintenance pool.
 *
 * Calling [`ScheduledHandle::stop`] or dropping the handle cancels future ticks, waits
 * for any currently executing tick to finish, and releases the task closure immediately.
 *
 * # Examples
 *
 * ```no_run
 * use std::time::Duration;
 * use coordinator_engine::schedule_periodic;
 *
 * let handle = schedule_periodic("example-cleanup", Duration::from_secs(60), || {
 *     // periodic maintenance work
 * });
 * handle.trigger_now();
 * drop(handle);
 * ```
 */
pub struct ScheduledHandle {
    task: Arc<ScheduledTask>,
}

impl ScheduledHandle {
    /** Return the diagnostic name of this scheduled task. */
    pub fn name(&self) -> &'static str {
        self.task.name
    }

    /**
     * Request an immediate tick on the background pool, coalescing repeated triggers.
     *
     * Does nothing once the handle has been stopped.
     */
    pub fn trigger_now(&self) {
        let mut state = self
            .task
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if state.cancelled || state.queued_now {
            return;
        }
        state.queued_now = true;
        if state.running_thread.is_none() {
            state.generation = state.generation.wrapping_add(1);
            let generation = state.generation;
            drop(state);
            background::push_scheduled_now(Arc::clone(&self.task), generation);
        }
    }

    /**
     * Cancel future executions, wait for any in-flight tick to finish, and drop the
     * closure immediately. Safe to call more than once and safe to call from inside the
     * running callback itself (avoids self-deadlock by deferring callback drop to the
     * running tick's cleanup guard).
     */
    pub fn stop(&self) {
        let current = std::thread::current().id();
        let mut state = self
            .task
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let on_running_thread = state.running_thread == Some(current);
        state.cancelled = true;
        state.queued_now = false;
        state.generation = state.generation.wrapping_add(1);
        if on_running_thread {
            return;
        }
        while state.running_thread.is_some() {
            state = self
                .task
                .done
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
        drop(state);
        // Drop the callback right away so any captured handles are freed even while
        // an obsolete timer entry still sits in the delayed queue.
        let _ = self
            .task
            .callback
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
    }
}

impl Drop for ScheduledHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

/**
 * Schedule `callback` to run repeatedly every `interval` on the shared background pool.
 *
 * The first tick runs after `interval`; call [`ScheduledHandle::trigger_now`] to run one
 * sooner. Panics inside `callback` are caught by the worker pool and do not kill worker
 * threads.
 *
 * # Parameters
 *
 * * `name` - short diagnostic name identifying the task.
 * * `interval` - delay between the end of one tick and the start of the next (clamped to
 *   at least 10 ms).
 * * `callback` - work executed on each tick.
 *
 * # Returns
 *
 * An RAII [`ScheduledHandle`] that keeps the periodic schedule active until stopped or
 * dropped.
 */
pub fn schedule_periodic<F>(name: &'static str, interval: Duration, callback: F) -> ScheduledHandle
where
    F: Fn() + Send + Sync + 'static,
{
    let interval = interval.max(MIN_INTERVAL);
    let task = Arc::new(ScheduledTask {
        name,
        interval,
        state: Mutex::new(TaskState::default()),
        callback: Mutex::new(Some(Box::new(callback))),
        done: Condvar::new(),
    });
    background::push_scheduled_later(Arc::clone(&task), interval, 0);
    ScheduledHandle { task }
}

/** Execute one dequeued scheduled job and re-arm its next timer if still active. */
pub(crate) fn run_scheduled(task: Arc<ScheduledTask>, expected_gen: u64, immediate: bool) {
    {
        let mut state = task.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.cancelled {
            return;
        }
        if !immediate && expected_gen != state.generation {
            return;
        }
        if immediate {
            state.queued_now = false;
        }
        if state.running_thread.is_some() {
            if immediate {
                state.queued_now = true;
            }
            return;
        }
        state.running_thread = Some(std::thread::current().id());
    }

    // Run under a panic guard so `running_thread` is always cleared and `stop()` never hangs.
    // Declared BEFORE `cb_guard` so `cb_guard` drops first, allowing this guard to release
    // the callback if `stop()` was invoked from inside the callback thread.
    struct RunningGuard<'a>(&'a Arc<ScheduledTask>);
    impl Drop for RunningGuard<'_> {
        fn drop(&mut self) {
            let mut state = self.0.state.lock().unwrap_or_else(PoisonError::into_inner);
            state.running_thread = None;
            self.0.done.notify_all();
            if state.cancelled {
                drop(state);
                let _ = self
                    .0
                    .callback
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take();
                return;
            }
            state.generation = state.generation.wrapping_add(1);
            let generation = state.generation;
            if state.queued_now {
                state.queued_now = false;
                drop(state);
                background::push_scheduled_now(Arc::clone(self.0), generation);
            } else {
                let interval = self.0.interval;
                drop(state);
                background::push_scheduled_later(Arc::clone(self.0), interval, generation);
            }
        }
    }

    let _guard = RunningGuard(&task);
    let cb_guard = task.callback.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(callback) = cb_guard.as_ref() {
        callback();
    }
}
