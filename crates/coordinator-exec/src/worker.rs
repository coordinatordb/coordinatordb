use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, mpsc};
use std::time::Duration;

/** A process-wide bounded set of reusable query workers. */
pub(crate) struct WorkerPool {
    queue: Mutex<VecDeque<Job>>,
    ready: Condvar,
    active: AtomicUsize,
    reserved: AtomicUsize,
}

/** Dedicated pool slots for producers that may block until their consumer drains a port. */
pub(crate) struct WorkerSlots(pub(crate) usize);

impl Drop for WorkerSlots {
    fn drop(&mut self) {
        WorkerPool::global()
            .reserved
            .fetch_sub(self.0, Ordering::Release);
    }
}

struct Job {
    work: Box<dyn FnOnce() + Send + 'static>,
    /** Safe to run inline while another worker waits for a nested result. */
    cooperative: bool,
}

impl WorkerPool {
    fn global() -> &'static Arc<WorkerPool> {
        static POOL: OnceLock<Arc<WorkerPool>> = OnceLock::new();
        POOL.get_or_init(|| {
            let workers = std::thread::available_parallelism().map_or(1, usize::from);
            let pool = Arc::new(WorkerPool {
                queue: Mutex::new(VecDeque::new()),
                ready: Condvar::new(),
                active: AtomicUsize::new(0),
                reserved: AtomicUsize::new(0),
            });
            for id in 0..workers {
                let worker = Arc::clone(&pool);
                if std::thread::Builder::new()
                    .name(format!("query-pool-{id}"))
                    .spawn(move || worker.run())
                    .is_ok()
                {
                    pool.active.fetch_add(1, Ordering::Release);
                }
            }
            pool
        })
    }

    fn run(&self) {
        loop {
            let job = {
                let mut queue = self.queue.lock().unwrap_or_else(|p| p.into_inner());
                loop {
                    if let Some(job) = queue.pop_front() {
                        break job;
                    }
                    queue = self.ready.wait(queue).unwrap_or_else(|p| p.into_inner());
                }
            };
            Self::execute(job);
        }
    }

    fn execute(job: Job) {
        let _ = catch_unwind(AssertUnwindSafe(job.work));
    }

    fn take_cooperative_job(&self) -> Option<Job> {
        let mut queue = self.queue.lock().unwrap_or_else(|p| p.into_inner());
        let position = queue.iter().position(|job| job.cooperative)?;
        queue.remove(position)
    }

    /**
     * Receive one result. Any waiting thread, including the statement thread, executes queued
     * cooperative jobs inline: they finish without waiting for a bounded output port, so inline
     * execution cannot deadlock the pool even when every worker is busy with a producer that
     * waits for this consumer. Scan and join jobs with blocking exchanges remain on their own
     * workers.
     */
    pub(crate) fn receive<T>(receiver: &mpsc::Receiver<T>) -> Result<T, mpsc::RecvError> {
        loop {
            match receiver.try_recv() {
                Ok(value) => return Ok(value),
                Err(mpsc::TryRecvError::Disconnected) => return Err(mpsc::RecvError),
                Err(mpsc::TryRecvError::Empty) => {}
            }
            if let Some(job) = Self::global().take_cooperative_job() {
                Self::execute(job);
                continue;
            }
            match receiver.recv_timeout(Duration::from_millis(1)) {
                Ok(value) => return Ok(value),
                Err(mpsc::RecvTimeoutError::Disconnected) => return Err(mpsc::RecvError),
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
        }
    }

    pub(crate) fn capacity() -> usize {
        Self::global().active.load(Ordering::Acquire)
    }

    /** Reserve only idle producer capacity. A nested scan can execute inline when none is free. */
    pub(crate) fn reserve(requested: usize) -> Option<WorkerSlots> {
        let pool = Self::global();
        let capacity = Self::capacity();
        let previous = pool
            .reserved
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                let count = requested.min(capacity - used);
                (count > 0).then_some(used + count)
            })
            .ok()?;
        Some(WorkerSlots(requested.min(capacity - previous)))
    }

    pub(crate) fn available() -> bool {
        Self::capacity() > 0
    }

    /** Queue work that may wait for input, output, or another query task. */
    pub(crate) fn spawn(job: impl FnOnce() + Send + 'static) {
        Self::enqueue(false, job);
    }

    /** Queue computational work that never waits for a bounded port or another task. */
    pub(crate) fn spawn_cooperative(job: impl FnOnce() + Send + 'static) {
        Self::enqueue(true, job);
    }

    /** Publish a scan's lanes together so the first waking worker can start
     * without competing with the caller as it enqueues the remaining lanes. */
    pub(crate) fn spawn_lanes(cooperative: bool, lanes: Vec<impl FnOnce() + Send + 'static>) {
        if lanes.is_empty() {
            return;
        }
        let pool = Self::global();
        let workers = pool.active.load(Ordering::Acquire);
        let count = lanes.len();
        let jobs = lanes.into_iter().map(|lane| Job {
            work: Box::new(lane),
            cooperative,
        });
        if workers == 0 {
            jobs.for_each(Self::execute);
            return;
        }
        pool.queue
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .extend(jobs);
        if count >= workers.saturating_sub(1).max(2) {
            pool.ready.notify_all();
        } else {
            for _ in 0..count {
                pool.ready.notify_one();
            }
        }
    }

    fn enqueue(cooperative: bool, job: impl FnOnce() + Send + 'static) {
        let pool = Self::global();
        if pool.active.load(Ordering::Acquire) == 0 {
            let _ = catch_unwind(AssertUnwindSafe(job));
            return;
        }
        pool.queue
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push_back(Job {
                work: Box::new(job),
                cooperative,
            });
        pool.ready.notify_one();
    }
}
