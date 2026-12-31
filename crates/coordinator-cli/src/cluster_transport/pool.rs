/*!
 * Per-node idle connection pool and ordered Tokio fan-out batch primitives.
 */

use super::MAX_POOL_PER_NODE;
use super::conn::NativeNodeConn;
use coordinator_cluster::PendingBatch;
use std::future::Future;
use std::sync::{Mutex, PoisonError};
use tokio::sync::oneshot;
use tokio::task::{JoinHandle, JoinSet};

pub(super) struct NodePool {
    idle: Mutex<Vec<NativeNodeConn>>,
}

impl NodePool {
    pub(super) fn new() -> Self {
        Self {
            idle: Mutex::new(Vec::new()),
        }
    }

    pub(super) fn checkout(&self) -> Option<NativeNodeConn> {
        self.idle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop()
    }

    pub(super) fn checkin(&self, conn: NativeNodeConn) {
        let mut guard = self.idle.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.len() < MAX_POOL_PER_NODE {
            guard.push(conn);
        }
    }

    pub(super) fn clear(&self) {
        self.idle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }

    pub(super) fn clear_database(&self, db: &str) {
        // Database names are case-sensitive in the catalog; evict only exact matches.
        self.idle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|conn| conn.current_db != db);
    }
}

/**
 * Asynchronous batch handle running on the shared Tokio runtime.
 *
 * Dropping the handle before calling [`PendingBatch::wait`] cancels the underlying
 * `JoinSet` task so abandoned shard RPCs do not leak socket work.
 */
pub(super) struct TokioPendingBatch<T: Send + 'static> {
    rx: Option<oneshot::Receiver<Vec<T>>>,
    task: Option<JoinHandle<()>>,
    count: usize,
    on_abort: Option<Box<dyn Fn(usize) -> T + Send>>,
}

impl<T: Send + 'static> TokioPendingBatch<T> {
    pub(super) fn ready(items: Vec<T>) -> Self {
        let count = items.len();
        let (tx, rx) = oneshot::channel();
        let _ = tx.send(items);
        Self {
            rx: Some(rx),
            task: None,
            count,
            on_abort: None,
        }
    }

    pub(super) fn spawn<F>(
        runtime: &tokio::runtime::Handle,
        count: usize,
        on_abort: impl Fn(usize) -> T + Send + 'static,
        fut: F,
    ) -> Self
    where
        F: Future<Output = Vec<T>> + Send + 'static,
    {
        let (tx, rx) = oneshot::channel();
        let task = runtime.spawn(async move {
            let results = fut.await;
            let _ = tx.send(results);
        });
        Self {
            rx: Some(rx),
            task: Some(task),
            count,
            on_abort: Some(Box::new(on_abort)),
        }
    }
}

impl<T: Send + 'static> Drop for TokioPendingBatch<T> {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

impl<T: Send + 'static> PendingBatch<T> for TokioPendingBatch<T> {
    fn wait(mut self: Box<Self>) -> Vec<T> {
        let result = match self.rx.take().and_then(|rx| rx.blocking_recv().ok()) {
            Some(results) => results,
            None => match self.on_abort.take() {
                Some(make_err) => (0..self.count).map(make_err).collect(),
                None => Vec::new(),
            },
        };
        self.task = None;
        result
    }
}

/** Run `items` concurrently on a Tokio [`JoinSet`] and return outputs in original input order. */
pub(super) async fn run_ordered_join_set<I, T, F, Fut, E>(
    items: Vec<I>,
    f: F,
    on_join_err: E,
) -> Vec<T>
where
    I: Send + 'static,
    T: Send + 'static,
    F: Fn(I) -> Fut,
    Fut: Future<Output = T> + Send + 'static,
    E: Fn(usize, String) -> T,
{
    let count = items.len();
    if count == 0 {
        return Vec::new();
    }
    let mut set = JoinSet::new();
    for (idx, item) in items.into_iter().enumerate() {
        let fut = f(item);
        set.spawn(async move { (idx, fut.await) });
    }
    let mut slots: Vec<Option<T>> = (0..count).map(|_| None).collect();
    let mut join_err_msg: Option<String> = None;
    while let Some(joined) = set.join_next().await {
        match joined {
            Ok((idx, value)) => {
                if idx < slots.len() {
                    slots[idx] = Some(value);
                }
            }
            Err(err) => {
                if join_err_msg.is_none() {
                    join_err_msg = Some(err.to_string());
                }
            }
        }
    }
    let fallback_msg = join_err_msg.unwrap_or_else(|| "cluster RPC task aborted".to_owned());
    slots
        .into_iter()
        .enumerate()
        .map(|(idx, slot)| slot.unwrap_or_else(|| on_join_err(idx, fallback_msg.clone())))
        .collect()
}
