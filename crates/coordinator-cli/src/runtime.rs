/*!
 * Process-wide async I/O runtime ([`ServerRuntime`]) and shared bounded SQL execution
 * worker pool ([`QueryWorkerPool`]) powering Native TCP, HTTP, and inter-shard cluster I/O.
 *
 * Separating network I/O from blocking SQL execution keeps idle client sockets and
 * multi-shard fan-out on a small fixed number of Tokio reactor threads (`io_threads`),
 * while bounding OS thread count under arbitrary client and shard concurrency via one
 * shared worker pool (`query_workers`).
 */

use crate::CliResult;
use coordinator::{Connection, Error, ErrorCode, ServerContext};
use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread;
use tokio::runtime::{Builder, Handle, Runtime};

/** Point-in-time thread, busy-worker, and queue-depth snapshot for one SQL worker lane. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct WorkerLaneSnapshot {
    pub threads: usize,
    pub active: usize,
    pub queued: usize,
}

/** Point-in-time snapshot of both main and internal SQL execution worker lanes. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct WorkerPoolSnapshot {
    pub main: WorkerLaneSnapshot,
    pub internal: WorkerLaneSnapshot,
}

/** RAII guard keeping a worker lane's `active` counter balanced even across panics. */
struct ActiveWorkerGuard<'a>(&'a AtomicUsize);

impl<'a> ActiveWorkerGuard<'a> {
    #[inline]
    fn enter(counter: &'a AtomicUsize) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        Self(counter)
    }
}

impl Drop for ActiveWorkerGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

type StatefulJob = Box<dyn FnOnce() + Send + 'static>;
type StatelessJob = Box<dyn FnOnce(Result<&mut Connection, Error>) + Send + 'static>;

enum PoolJob {
    /** Runs a self-contained blocking task (e.g. a moved-in stateful Native TCP session). */
    Stateful(StatefulJob),
    /** Runs a stateless HTTP request using the worker thread's lazily cached [`Connection`]. */
    Stateless(StatelessJob),
}

struct PoolQueue {
    idle: Vec<usize>,
    assigned: Vec<Option<PoolJob>>,
    pending: VecDeque<PoolJob>,
    closed: bool,
}

struct PoolJobs {
    queue: Mutex<PoolQueue>,
    ready: Vec<Condvar>,
    active: AtomicUsize,
    queued: AtomicUsize,
}

impl PoolJobs {
    fn new(count: usize) -> Self {
        Self {
            queue: Mutex::new(PoolQueue {
                idle: Vec::with_capacity(count),
                assigned: (0..count).map(|_| None).collect(),
                pending: VecDeque::new(),
                closed: false,
            }),
            ready: (0..count).map(|_| Condvar::new()).collect(),
            active: AtomicUsize::new(0),
            queued: AtomicUsize::new(0),
        }
    }

    fn take(&self, id: usize) -> Option<PoolJob> {
        let mut queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(job) = queue.pending.pop_front() {
            self.queued.fetch_sub(1, Ordering::Relaxed);
            return Some(job);
        }
        if queue.closed {
            return None;
        }
        queue.idle.push(id);
        let mut queue = self.ready[id]
            .wait_while(queue, |q| !q.closed && q.assigned[id].is_none())
            .unwrap_or_else(PoisonError::into_inner);
        queue.assigned[id].take()
    }

    fn send(&self, job: PoolJob) -> Result<(), Error> {
        let mut queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
        if queue.closed {
            return Err(Error::new(
                ErrorCode::IoError,
                "server query workers have stopped",
            ));
        }
        // LIFO idle dispatch keeps hot worker caches warm; bursts queue FIFO for fairness.
        if let Some(id) = queue.idle.pop() {
            queue.assigned[id] = Some(job);
            self.ready[id].notify_one();
        } else {
            queue.pending.push_back(job);
            self.queued.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    fn close(&self) {
        self.queue
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .closed = true;
        for ready in &self.ready {
            ready.notify_one();
        }
    }
}

/**
 * Shared bounded pool of OS worker threads executing blocking SQL statements for both
 * Native TCP stateful sessions and stateless HTTP requests.
 */
pub(crate) struct QueryWorkerPool {
    jobs: Arc<PoolJobs>,
    threads: Vec<thread::JoinHandle<()>>,
    /** Dedicated worker lane for incoming inter-shard (`local_only`) and replication RPCs so
     * distributed coordinator queries on `jobs` can never deadlock waiting for peer sub-queries. */
    internal_jobs: Arc<PoolJobs>,
    internal_threads: Vec<thread::JoinHandle<()>>,
    worker_count: usize,
    internal_worker_count: usize,
}

impl QueryWorkerPool {
    /**
     * Start a shared worker pool with `worker_count` OS threads (when `0`, selects an
     * automatic bounded size based on available CPU parallelism).
     *
     * # Errors
     *
     * Returns `IO_ERROR` if OS worker threads cannot be spawned.
     */
    pub(crate) fn start(
        context: &Arc<ServerContext>,
        configured_workers: usize,
    ) -> CliResult<Arc<Self>> {
        let count = resolve_query_workers(configured_workers);
        let jobs = Arc::new(PoolJobs::new(count));
        let ready = Arc::new((Mutex::new(0usize), Condvar::new()));
        let mut threads = Vec::with_capacity(count);
        for id in 0..count {
            let context = Arc::clone(context);
            let work = Arc::clone(&jobs);
            let ready_tx = Arc::clone(&ready);
            let worker = thread::Builder::new()
                .name(format!("cdb-query-{id}"))
                .spawn(move || {
                    struct ReadyGuard(Arc<(Mutex<usize>, Condvar)>);
                    impl Drop for ReadyGuard {
                        fn drop(&mut self) {
                            let mut done = self.0.0.lock().unwrap_or_else(PoisonError::into_inner);
                            *done += 1;
                            self.0.1.notify_one();
                        }
                    }
                    // Pre-open each worker's reusable stateless connection on thread startup so
                    // cold HTTP requests & concurrent bursts skip connection setup on the hot path.
                    // The guard ensures `QueryWorkerPool::start` cannot deadlock if startup panics.
                    let ready_guard = ReadyGuard(ready_tx);
                    let mut stateless_conn: Option<Connection> =
                        Connection::open_with_context(&context).ok();
                    drop(ready_guard);
                    while let Some(job) = work.take(id) {
                        let _active = ActiveWorkerGuard::enter(&work.active);
                        match job {
                            PoolJob::Stateful(task) => {
                                let _ = catch_unwind(AssertUnwindSafe(task));
                            }
                            PoolJob::Stateless(task) => {
                                if stateless_conn.is_none() {
                                    match Connection::open_with_context(&context) {
                                        Ok(conn) => stateless_conn = Some(conn),
                                        Err(error) => {
                                            let _ =
                                                catch_unwind(AssertUnwindSafe(|| task(Err(error))));
                                            continue;
                                        }
                                    }
                                }
                                if let Some(conn) = stateless_conn.as_mut()
                                    && catch_unwind(AssertUnwindSafe(|| task(Ok(conn)))).is_err()
                                {
                                    // Drop potentially inconsistent connection state after panic.
                                    stateless_conn = None;
                                }
                            }
                        }
                    }
                });
            match worker {
                Ok(handle) => threads.push(handle),
                Err(error) => {
                    jobs.close();
                    for handle in threads {
                        let _ = handle.join();
                    }
                    return Err(
                        Error::from(error).with_context("Cannot start shared query worker thread")
                    );
                }
            }
        }
        {
            let mut done = ready.0.lock().unwrap_or_else(PoisonError::into_inner);
            while *done < threads.len() {
                done = ready.1.wait(done).unwrap_or_else(PoisonError::into_inner);
            }
        }
        let internal_count = count.clamp(4, 32);
        let internal_jobs = Arc::new(PoolJobs::new(internal_count));
        let mut internal_threads = Vec::with_capacity(internal_count);
        for id in 0..internal_count {
            let work = Arc::clone(&internal_jobs);
            let worker = thread::Builder::new()
                .name(format!("cdb-internal-{id}"))
                .spawn(move || {
                    while let Some(job) = work.take(id) {
                        let _active = ActiveWorkerGuard::enter(&work.active);
                        if let PoolJob::Stateful(task) = job {
                            let _ = catch_unwind(AssertUnwindSafe(task));
                        }
                    }
                });
            match worker {
                Ok(handle) => internal_threads.push(handle),
                Err(error) => {
                    jobs.close();
                    internal_jobs.close();
                    for handle in threads {
                        let _ = handle.join();
                    }
                    for handle in internal_threads {
                        let _ = handle.join();
                    }
                    return Err(Error::from(error)
                        .with_context("Cannot start internal cluster worker thread"));
                }
            }
        }
        Ok(Arc::new(Self {
            jobs,
            threads,
            internal_jobs,
            internal_threads,
            worker_count: count,
            internal_worker_count: internal_count,
        }))
    }

    /** Number of OS worker threads in this pool. */
    pub(crate) fn worker_count(&self) -> usize {
        self.worker_count
    }

    /** Lock-free point-in-time snapshot of worker counts, active tasks, and queued depth. */
    pub(crate) fn snapshot(&self) -> WorkerPoolSnapshot {
        WorkerPoolSnapshot {
            main: WorkerLaneSnapshot {
                threads: self.worker_count,
                active: self.jobs.active.load(Ordering::Relaxed),
                queued: self.jobs.queued.load(Ordering::Relaxed),
            },
            internal: WorkerLaneSnapshot {
                threads: self.internal_worker_count,
                active: self.internal_jobs.active.load(Ordering::Relaxed),
                queued: self.internal_jobs.queued.load(Ordering::Relaxed),
            },
        }
    }

    /** Enqueue a fire-and-forget stateful task (streaming jobs manage their own channels). */
    pub(crate) fn spawn_stateful(&self, task: impl FnOnce() + Send + 'static) -> Result<(), Error> {
        self.jobs.send(PoolJob::Stateful(Box::new(task)))
    }

    /** Enqueue an incoming inter-shard (`local_only`) or replication RPC on the dedicated internal lane. */
    pub(crate) fn spawn_internal_stateful(
        &self,
        task: impl FnOnce() + Send + 'static,
    ) -> Result<(), Error> {
        self.internal_jobs.send(PoolJob::Stateful(Box::new(task)))
    }

    /**
     * Enqueue a stateless HTTP request to run on a worker thread's reusable [`Connection`].
     */
    pub(crate) fn spawn_stateless(
        &self,
        task: impl FnOnce(Result<&mut Connection, Error>) + Send + 'static,
    ) -> Result<(), Error> {
        self.jobs.send(PoolJob::Stateless(Box::new(task)))
    }
}

impl Drop for QueryWorkerPool {
    fn drop(&mut self) {
        self.jobs.close();
        self.internal_jobs.close();
        let current = thread::current().id();
        for worker in self
            .threads
            .drain(..)
            .chain(self.internal_threads.drain(..))
        {
            if worker.thread().id() != current {
                let _ = worker.join();
            }
        }
    }
}

/**
 * Process-wide async I/O runtime paired with the shared [`QueryWorkerPool`].
 *
 * Dropping [`ServerRuntime`] shuts down the Tokio I/O runtime first (cancelling idle
 * tasks), then joins the shared SQL worker pool cleanly.
 */
pub(crate) struct ServerRuntime {
    io: Option<Runtime>,
    io_threads: usize,
    workers: Arc<QueryWorkerPool>,
}

impl ServerRuntime {
    /**
     * Initialize the unified multi-threaded Tokio I/O runtime and shared SQL worker pool.
     *
     * # Errors
     *
     * Returns `IO_ERROR` if either the Tokio runtime or worker pool cannot be started.
     */
    pub(crate) fn start(
        context: &Arc<ServerContext>,
        configured_io_threads: usize,
        configured_query_workers: usize,
    ) -> CliResult<Self> {
        let io_threads = resolve_io_threads(configured_io_threads);
        let io = Builder::new_multi_thread()
            .worker_threads(io_threads)
            .thread_name("cdb-io")
            .enable_io()
            .enable_time()
            .build()
            .map_err(|error| {
                Error::from(error).with_context("cannot create server async I/O runtime")
            })?;
        let workers = QueryWorkerPool::start(context, configured_query_workers)?;
        Ok(Self {
            io: Some(io),
            io_threads,
            workers,
        })
    }

    /** Tokio runtime handle shared by Native TCP, HTTP, and [`NativeNodeTransport`](crate::cluster_transport::NativeNodeTransport). */
    pub(crate) fn handle(&self) -> Handle {
        self.io
            .as_ref()
            .expect("server runtime is alive")
            .handle()
            .clone()
    }

    /** Shared bounded SQL worker pool. */
    pub(crate) fn workers(&self) -> Arc<QueryWorkerPool> {
        Arc::clone(&self.workers)
    }

    /** Configured/resolved Tokio I/O reactor thread count. */
    pub(crate) fn io_threads(&self) -> usize {
        self.io_threads
    }

    /** Configured/resolved SQL worker pool thread count. */
    pub(crate) fn query_workers(&self) -> usize {
        self.workers.worker_count()
    }

    /** Drive the server's root async accept loop on the shared Tokio runtime. */
    pub(crate) fn block_on<F: std::future::Future>(&self, future: F) -> F::Output {
        self.io
            .as_ref()
            .expect("server runtime is alive")
            .block_on(future)
    }
}

impl Drop for ServerRuntime {
    fn drop(&mut self) {
        if let Some(io) = self.io.take() {
            io.shutdown_timeout(std::time::Duration::from_secs(2));
        }
    }
}

/** Resolve `<io_threads>`: `0` selects a bounded auto count (`2..=8` based on CPU cores). */
pub(crate) fn resolve_io_threads(configured: usize) -> usize {
    if configured > 0 {
        return configured;
    }
    thread::available_parallelism()
        .map_or(2, usize::from)
        .clamp(2, 8)
}

/** Resolve `<query_workers>`: `0` selects a bounded auto count (`8..=128` based on CPU cores). */
pub(crate) fn resolve_query_workers(configured: usize) -> usize {
    if configured > 0 {
        return configured;
    }
    let cpus = thread::available_parallelism().map_or(4, usize::from);
    cpus.saturating_mul(2).clamp(8, 128)
}
