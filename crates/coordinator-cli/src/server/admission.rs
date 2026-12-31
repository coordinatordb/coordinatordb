/*!
 * Connection and query admission permits and cumulative authentication failure counters.
 */

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

#[derive(Clone)]
pub(crate) struct Counter {
    limit: Arc<AtomicUsize>,
    active: Arc<AtomicUsize>,
    rejected: Arc<AtomicU64>,
    count_rejections_on_acquire: bool,
}

impl Counter {
    pub(crate) fn new_connections(limit: usize) -> Self {
        Self {
            limit: Arc::new(AtomicUsize::new(limit)),
            active: Arc::new(AtomicUsize::new(0)),
            rejected: Arc::new(AtomicU64::new(0)),
            count_rejections_on_acquire: false,
        }
    }

    pub(crate) fn new_queries(limit: usize) -> Self {
        Self {
            limit: Arc::new(AtomicUsize::new(limit)),
            active: Arc::new(AtomicUsize::new(0)),
            rejected: Arc::new(AtomicU64::new(0)),
            count_rejections_on_acquire: true,
        }
    }

    pub(crate) fn limit(&self) -> usize {
        self.limit.load(Ordering::Acquire)
    }

    /**
     * Dynamically update this admission limit (`0` = unlimited) for subsequent acquisitions.
     *
     * Existing permits remain valid and release normally when dropped.
     */
    pub(crate) fn set_limit(&self, limit: usize) {
        self.limit.store(limit, Ordering::Release);
    }

    pub(crate) fn active(&self) -> usize {
        self.active.load(Ordering::Relaxed)
    }

    pub(crate) fn rejected(&self) -> u64 {
        self.rejected.load(Ordering::Relaxed)
    }

    pub(crate) fn record_rejection(&self) {
        self.rejected.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn acquire(&self) -> Option<Permit> {
        let limit = self.limit.load(Ordering::Acquire);
        if limit == 0 {
            self.active.fetch_add(1, Ordering::AcqRel);
            return Some(Permit {
                active: Arc::clone(&self.active),
                counted: true,
            });
        }
        let mut current = self.active.load(Ordering::Acquire);
        loop {
            if current >= limit {
                if self.count_rejections_on_acquire {
                    self.record_rejection();
                }
                return None;
            }
            match self.active.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Some(Permit {
                        active: Arc::clone(&self.active),
                        counted: true,
                    });
                }
                Err(actual) => current = actual,
            }
        }
    }

    /** Account for Playground HTTP plumbing separately from its native console slot. */
    pub(crate) fn uncounted(&self) -> Permit {
        Permit {
            active: Arc::clone(&self.active),
            counted: false,
        }
    }
}

/** Point-in-time snapshot of authentication and authorization failures across interfaces. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct AuthFailureCounts {
    pub(crate) native: u64,
    pub(crate) http: u64,
    pub(crate) node: u64,
    pub(crate) prometheus: u64,
}

/** Lock-free cumulative authentication and authorization failure counters by interface. */
#[derive(Debug, Default)]
pub(crate) struct ServerAuthCounters {
    native: AtomicU64,
    http: AtomicU64,
    node: AtomicU64,
    prometheus: AtomicU64,
}

impl ServerAuthCounters {
    pub(crate) fn record_native_failure(&self) {
        self.native.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_http_failure(&self) {
        self.http.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_node_failure(&self) {
        self.node.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_prometheus_failure(&self) {
        self.prometheus.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self) -> AuthFailureCounts {
        AuthFailureCounts {
            native: self.native.load(Ordering::Relaxed),
            http: self.http.load(Ordering::Relaxed),
            node: self.node.load(Ordering::Relaxed),
            prometheus: self.prometheus.load(Ordering::Relaxed),
        }
    }
}

pub(crate) struct Permit {
    active: Arc<AtomicUsize>,
    counted: bool,
}

impl Drop for Permit {
    fn drop(&mut self) {
        if self.counted {
            self.active.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

#[derive(Clone)]
pub(crate) struct Admission {
    pub(crate) connections: Counter,
    pub(crate) queries: Counter,
}
