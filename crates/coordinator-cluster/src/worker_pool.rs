/*!
 * Shared bounded fallback thread pool for synchronous or mock [`NodeTransport`](crate::NodeTransport)
 * implementations.
 *
 * Production servers override the batch/stream transport methods with true async Tokio I/O
 * (`AsyncNodeTransport`), so this pool is only engaged lazily by synchronous transports
 * (such as unit tests) and never spawns unbounded per-query OS threads.
 */

use crate::transport::PendingBatch;
use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError, mpsc};
use std::thread;

type BoxJob = Box<dyn FnOnce() + Send + 'static>;

struct PoolQueue {
    jobs: VecDeque<BoxJob>,
}

/** Process-wide lazy bounded worker pool shared by synchronous transport fallbacks. */
pub(crate) struct ClusterWorkerPool {
    queue: Arc<(Mutex<PoolQueue>, Condvar)>,
}

impl ClusterWorkerPool {
    pub(crate) fn global() -> &'static Self {
        static POOL: OnceLock<ClusterWorkerPool> = OnceLock::new();
        POOL.get_or_init(|| {
            let workers = thread::available_parallelism()
                .map_or(4, usize::from)
                .clamp(4, 16);
            let queue = Arc::new((
                Mutex::new(PoolQueue {
                    jobs: VecDeque::new(),
                }),
                Condvar::new(),
            ));
            for idx in 0..workers {
                let q = Arc::clone(&queue);
                let _ = thread::Builder::new()
                    .name(format!("cdb-cluster-pool-{idx}"))
                    .spawn(move || {
                        loop {
                            let job = {
                                let (lock, cvar) = &*q;
                                let mut guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
                                while guard.jobs.is_empty() {
                                    guard =
                                        cvar.wait(guard).unwrap_or_else(PoisonError::into_inner);
                                }
                                guard.jobs.pop_front()
                            };
                            if let Some(job) = job {
                                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
                            }
                        }
                    });
            }
            Self { queue }
        })
    }

    /** Enqueue one fire-and-forget task on the shared bounded worker pool. */
    pub(crate) fn spawn(&self, job: impl FnOnce() + Send + 'static) {
        let (lock, cvar) = &*self.queue;
        let mut guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
        guard.jobs.push_back(Box::new(job));
        cvar.notify_one();
    }

    /**
     * Dispatch `items` onto the bounded pool and return a [`PendingBatch`] that collects
     * outputs in the original input order.
     */
    pub(crate) fn run_batch<T, R, F>(&self, items: Vec<T>, f: F) -> Box<dyn PendingBatch<R>>
    where
        T: Send + 'static,
        R: Send + 'static,
        F: Fn(T) -> R + Send + Sync + 'static,
    {
        let count = items.len();
        if count == 0 {
            return Box::new(ImmediateBatch {
                results: Vec::new(),
            });
        }
        let (tx, rx) = mpsc::channel::<(usize, R)>();
        let func = Arc::new(f);
        for (idx, item) in items.into_iter().enumerate() {
            let tx = tx.clone();
            let func = Arc::clone(&func);
            self.spawn(move || {
                let res = func(item);
                let _ = tx.send((idx, res));
            });
        }
        drop(tx);
        Box::new(ChannelPendingBatch { count, rx })
    }
}

struct ImmediateBatch<R> {
    results: Vec<R>,
}

impl<R: Send + 'static> PendingBatch<R> for ImmediateBatch<R> {
    fn wait(self: Box<Self>) -> Vec<R> {
        self.results
    }
}

struct ChannelPendingBatch<R> {
    count: usize,
    rx: mpsc::Receiver<(usize, R)>,
}

impl<R: Send + 'static> PendingBatch<R> for ChannelPendingBatch<R> {
    fn wait(self: Box<Self>) -> Vec<R> {
        let mut slots: Vec<Option<R>> = (0..self.count).map(|_| None).collect();
        for (idx, val) in self.rx {
            if idx < slots.len() {
                slots[idx] = Some(val);
            }
        }
        slots
            .into_iter()
            .enumerate()
            .map(|(idx, slot)| {
                slot.unwrap_or_else(|| {
                    panic!("cluster worker pool job #{idx} terminated without producing a result")
                })
            })
            .collect()
    }
}
