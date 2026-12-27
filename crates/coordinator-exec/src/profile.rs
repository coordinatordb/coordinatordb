/*!
 * Execution-time query profiler for `EXPLAIN ANALYZE`.
 *
 * When profiling is disabled (`Runtime::profiler()` is `None` and `Env::profiler` is `None`),
 * normal query execution performs zero wrapping, zero atomic counter updates, and zero timer
 * calls. When profiling is active, each constructed physical operator registers a
 * [`ProfileNode`] under the active thread-local parent and wraps its cursor in
 * [`ProfiledBlockCursor`] or [`ProfiledRowCursor`], forwarding every cursor capability method
 * unchanged so profiling never disables optimizations or changes query output.
 */

use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt::{self, Write as _};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use coordinator_catalog::Catalog;
use coordinator_columns::{Block, BlockSchema};
use coordinator_expr::SortKey;
use coordinator_files::{FileStore, RemoteIoCounters};
use coordinator_plan::{ExplainAnalyzePlan, JoinStrategy, PlanNode, walk_plan_nodes};
use coordinator_storage::{ScanMetrics, ScanMetricsSnapshot};
use coordinator_types::{DataType, Result, Row, Value};

use crate::executor::{BlockCursor, RowCursor};
use crate::memory::Reservation;
use crate::runtime::Runtime;

/** Unique identifier of one [`ProfileNode`] within a [`QueryProfiler`]. */
pub type ProfileNodeId = usize;

/** Sentinel stored in [`ProfileNode::first_block_ns`] before the first row/block is produced. */
const NO_FIRST_BLOCK: u64 = u64::MAX;

static NEXT_PROFILER_ID: AtomicU64 = AtomicU64::new(1);

thread_local! {
    /**
    Per-thread active `(profiler_id, node_id)` stack used during cursor construction and
    execution so parent-child attribution is lock-free and isolated from worker threads.
    */
    static ACTIVE_PROFILE_STACK: RefCell<Vec<(u64, ProfileNodeId)>> = const { RefCell::new(Vec::new()) };

    /**
    Per-thread remote object-store I/O attribution stack used only when an object disk is
    active during `EXPLAIN ANALYZE`, preventing ancestor operators from double-counting
    remote I/O already attributed to child scans.
    */
    static REMOTE_IO_CHILD_STACK: RefCell<Vec<RemoteIoCounters>> = const { RefCell::new(Vec::new()) };
}

/**
 * Runtime metrics and metadata collected for one executed physical operator.
 *
 * Hot counters use relaxed [`AtomicU64`] updates so worker threads and cursor loops never
 * contend on locks. Low-frequency metadata (`children`, `detail`, `scan_metrics`,
 * `runtime_notes`) is protected by [`Mutex`].
 */
#[derive(Debug)]
pub struct ProfileNode {
    /** Monotonic node identifier within the owning [`QueryProfiler`]. */
    pub id: ProfileNodeId,
    /** Owning [`QueryProfiler`] identifier for cross-thread active-node attribution. */
    profiler_id: u64,
    /** Parent operator identifier, or `None` for the root operator. */
    pub parent: Option<ProfileNodeId>,
    /** Direct child operator identifiers in execution order. */
    pub children: Mutex<Vec<ProfileNodeId>>,
    /** Physical operator name (for example `"SortingKeyScan"`, `"HashJoin"`, `"RankedLimit"`). */
    operator: Mutex<&'static str>,
    /** Concise operator detail (for example table name, join flavor, or sort limit). */
    pub detail: Mutex<String>,
    /** Whether this operator is a fused physical fast path (displayed with `[fast-path]`). */
    pub fast_path: bool,
    /** Precomputed CBO cardinality estimate, when known. */
    pub estimated_rows: Option<u64>,

    /** Total rows emitted by this operator. */
    pub actual_rows: AtomicU64,
    /** Total blocks emitted by this operator (`0` for row-only operators). */
    pub actual_blocks: AtomicU64,
    /** Total `next_block` / `next_prefix` / `next_row` / `count_rows` invocations. */
    pub calls: AtomicU64,
    /** Inclusive wall-clock nanoseconds spent inside this operator (including children). */
    pub total_ns: AtomicU64,
    /** Elapsed nanoseconds since query start when the first non-empty output arrived, or `u64::MAX`. */
    pub first_block_ns: AtomicU64,
    /** Cumulative worker CPU nanoseconds across parallel threads, when parallelized. */
    pub cpu_ns: AtomicU64,
    /** Maximum concurrent worker threads spawned by this operator. */
    pub worker_count: AtomicU64,
    /** Peak operator-attributed memory in bytes, when recorded. */
    pub peak_memory_bytes: AtomicU64,
    /** Spill bytes written while this operator was active. */
    pub spill_bytes: AtomicU64,
    /** Spill files/runs opened while this operator was active. */
    pub spill_runs: AtomicU64,

    /** Shared storage scan telemetry attached when this node opened a table scan. */
    pub scan_metrics: Mutex<Option<Arc<ScanMetrics>>>,
    /** Additional runtime annotations (for example runtime filter build/apply notes). */
    pub runtime_notes: Mutex<Vec<String>>,
    /** Set when a speculative cursor build fell back before committing. */
    discarded: AtomicBool,
}

impl ProfileNode {
    fn new(
        id: ProfileNodeId,
        profiler_id: u64,
        parent: Option<ProfileNodeId>,
        operator: &'static str,
        detail: String,
        fast_path: bool,
        estimated_rows: Option<u64>,
    ) -> Self {
        Self {
            id,
            profiler_id,
            parent,
            children: Mutex::new(Vec::new()),
            operator: Mutex::new(operator),
            detail: Mutex::new(detail),
            fast_path,
            estimated_rows,
            actual_rows: AtomicU64::new(0),
            actual_blocks: AtomicU64::new(0),
            calls: AtomicU64::new(0),
            total_ns: AtomicU64::new(0),
            first_block_ns: AtomicU64::new(NO_FIRST_BLOCK),
            cpu_ns: AtomicU64::new(0),
            worker_count: AtomicU64::new(0),
            peak_memory_bytes: AtomicU64::new(0),
            spill_bytes: AtomicU64::new(0),
            spill_runs: AtomicU64::new(0),
            scan_metrics: Mutex::new(None),
            runtime_notes: Mutex::new(Vec::new()),
            discarded: AtomicBool::new(false),
        }
    }

    /** Return the physical operator name for this node. */
    pub fn operator(&self) -> &'static str {
        *self.operator.lock().unwrap_or_else(|e| e.into_inner())
    }

    /** Update the physical operator name (used when a fused fast-path resolves its exact variant). */
    pub fn set_operator(&self, op: &'static str) {
        *self.operator.lock().unwrap_or_else(|e| e.into_inner()) = op;
    }

    /** Record the first non-empty output timestamp once (lock-free). */
    #[inline]
    pub fn record_first_block_ns(&self, elapsed_ns: u64) {
        let _ = self.first_block_ns.compare_exchange(
            NO_FIRST_BLOCK,
            elapsed_ns,
            Ordering::Relaxed,
            Ordering::Relaxed,
        );
    }

    /** Append a runtime note line to this operator (for example runtime filter info). */
    pub fn add_runtime_note(&self, note: impl Into<String>) {
        let mut notes = self.runtime_notes.lock().unwrap_or_else(|e| e.into_inner());
        notes.push(note.into());
    }

    /**
     * Record or update the runtime filter build telemetry line for `filter_id`.
     *
     * Replaces any static placeholder (`RuntimeFilter: build #<id>`) or previous status
     * line for the same `filter_id` so retried or bypassed producers never emit duplicates.
     */
    pub fn set_runtime_filter_note(&self, filter_id: u32, line: String) {
        let mut notes = self.runtime_notes.lock().unwrap_or_else(|e| e.into_inner());
        let static_placeholder = format!("RuntimeFilter: build #{filter_id}");
        let runtime_prefix = format!("RuntimeFilter #{filter_id}:");
        if let Some(slot) = notes
            .iter_mut()
            .find(|n| **n == static_placeholder || n.starts_with(&runtime_prefix))
        {
            *slot = line;
        } else {
            notes.push(line);
        }
    }

    /** Return the attached [`ScanMetrics`] collector if one has already been created. */
    pub fn scan_metrics(&self) -> Option<Arc<ScanMetrics>> {
        self.scan_metrics
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /** Attach or return the shared [`ScanMetrics`] collector on this operator. */
    pub fn ensure_scan_metrics(&self) -> Arc<ScanMetrics> {
        let mut guard = self.scan_metrics.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = guard.as_ref() {
            Arc::clone(existing)
        } else {
            let created = Arc::new(ScanMetrics::new());
            *guard = Some(Arc::clone(&created));
            created
        }
    }

    /** Attach `metrics` if this node does not already hold a [`ScanMetrics`] collector. */
    pub fn attach_scan_metrics_if_empty(&self, metrics: Arc<ScanMetrics>) {
        let mut guard = self.scan_metrics.lock().unwrap_or_else(|e| e.into_inner());
        if guard.is_none() {
            *guard = Some(metrics);
        }
    }

    /** Remove any attached [`ScanMetrics`] collector (used when a speculative fast path falls back). */
    pub fn clear_scan_metrics(&self) {
        *self.scan_metrics.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    /** Add a non-empty remote object-store I/O delta to this node's [`ScanMetrics`], if present. */
    pub fn add_remote_io(&self, delta: RemoteIoCounters) {
        if delta.is_empty() {
            return;
        }
        if let Some(metrics) = self.scan_metrics() {
            add_remote_io_to_scan_metrics(&metrics, delta);
        }
    }

    /** Return whether this node was discarded during a cursor build fallback. */
    pub fn is_discarded(&self) -> bool {
        self.discarded.load(Ordering::Relaxed)
    }
}

#[inline]
fn add_remote_io_to_scan_metrics(metrics: &ScanMetrics, delta: RemoteIoCounters) {
    if delta.requests > 0 {
        metrics.add_remote_requests(delta.requests);
    }
    if delta.bytes_read > 0 {
        metrics.add_remote_bytes_read(delta.bytes_read);
    }
    if delta.cache_hits > 0 {
        metrics.add_remote_cache_hits(delta.cache_hits);
    }
    if delta.cache_misses > 0 {
        metrics.add_remote_cache_misses(delta.cache_misses);
    }
}

/**
 * Statement-scoped profiler collecting the runtime operator tree, per-node timings,
 * cardinality actuals vs estimates, spill counters, remote I/O deltas, and storage [`ScanMetrics`].
 */
pub struct QueryProfiler {
    profiler_id: u64,
    nodes: Mutex<Vec<Arc<ProfileNode>>>,
    estimates: HashMap<usize, u64>,
    planning_ns: u64,
    execution_ns: AtomicU64,
    peak_memory_bytes: AtomicU64,
    spill_bytes: AtomicU64,
    spill_runs: AtomicU64,
    remote_io_source: Mutex<Option<Arc<dyn FileStore>>>,
    has_remote_io: AtomicBool,
    remote_io: Mutex<Option<RemoteIoCounters>>,
    output_columns: Vec<String>,
    started: Instant,
}

impl fmt::Debug for QueryProfiler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueryProfiler")
            .field("profiler_id", &self.profiler_id)
            .field("planning_ns", &self.planning_ns)
            .field("execution_ns", &self.execution_ns.load(Ordering::Relaxed))
            .field(
                "peak_memory_bytes",
                &self.peak_memory_bytes.load(Ordering::Relaxed),
            )
            .field("spill_bytes", &self.spill_bytes.load(Ordering::Relaxed))
            .field("spill_runs", &self.spill_runs.load(Ordering::Relaxed))
            .field("has_remote_io", &self.has_remote_io.load(Ordering::Relaxed))
            .field("remote_io", &self.remote_io())
            .field("output_columns", &self.output_columns)
            .finish()
    }
}

impl QueryProfiler {
    /** Create a standalone profiler with explicit planning metadata and pointer-keyed estimates. */
    pub fn new(
        planning_ns: u64,
        output_columns: Vec<String>,
        estimates: HashMap<usize, u64>,
    ) -> Arc<Self> {
        Arc::new(Self {
            profiler_id: NEXT_PROFILER_ID.fetch_add(1, Ordering::Relaxed),
            nodes: Mutex::new(Vec::new()),
            estimates,
            planning_ns,
            execution_ns: AtomicU64::new(0),
            peak_memory_bytes: AtomicU64::new(0),
            spill_bytes: AtomicU64::new(0),
            spill_runs: AtomicU64::new(0),
            remote_io_source: Mutex::new(None),
            has_remote_io: AtomicBool::new(false),
            remote_io: Mutex::new(None),
            output_columns,
            started: Instant::now(),
        })
    }

    /**
     * Build a profiler pre-indexed against `&ea.inner` by pairing [`walk_plan_nodes`]
     * with `ea.estimated_rows`.
     */
    pub fn from_explain_analyze(ea: &ExplainAnalyzePlan) -> Arc<Self> {
        let mut estimates = HashMap::with_capacity(ea.estimated_rows.len());
        let mut idx = 0usize;
        walk_plan_nodes(&ea.inner, &mut |node| {
            if let Some(Some(rows)) = ea.estimated_rows.get(idx) {
                estimates.insert(node as *const PlanNode as usize, *rows);
            }
            idx += 1;
        });
        Self::new(ea.planning_ns, ea.output_columns.clone(), estimates)
    }

    /** Look up the precomputed CBO row estimate for a [`PlanNode`] in the active plan. */
    #[inline]
    pub fn estimated_rows_for(&self, node: &PlanNode) -> Option<u64> {
        self.estimates
            .get(&(node as *const PlanNode as usize))
            .copied()
    }

    /** Nanoseconds elapsed since execution profiling began. */
    #[inline]
    pub fn elapsed_ns(&self) -> u64 {
        self.started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
    }

    /** Return the currently active [`ProfileNodeId`] on this thread for this profiler. */
    #[inline]
    pub fn current_node_id(&self) -> Option<ProfileNodeId> {
        let pid = self.profiler_id;
        ACTIVE_PROFILE_STACK.with(|stack| {
            stack
                .borrow()
                .iter()
                .rev()
                .find(|(owner, _)| *owner == pid)
                .map(|(_, id)| *id)
        })
    }

    /** Return the currently active [`ProfileNode`] on this thread for this profiler. */
    pub fn current_node(&self) -> Option<Arc<ProfileNode>> {
        let id = self.current_node_id()?;
        self.node(id)
    }

    /** Look up a registered [`ProfileNode`] by id. */
    pub fn node(&self, id: ProfileNodeId) -> Option<Arc<ProfileNode>> {
        let nodes = self.nodes.lock().unwrap_or_else(|e| e.into_inner());
        nodes.get(id).cloned()
    }

    /** Return a snapshot of all registered nodes (used by distributed profile aggregation). */
    pub fn nodes(&self) -> Vec<Arc<ProfileNode>> {
        self.nodes.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /** Planning wall-clock time in nanoseconds. */
    pub fn planning_ns(&self) -> u64 {
        self.planning_ns
    }

    /** Execution wall-clock time in nanoseconds (captured in [`Self::finish`]). */
    pub fn execution_ns(&self) -> u64 {
        self.execution_ns.load(Ordering::Relaxed)
    }

    /** Peak statement memory in bytes (captured in [`Self::finish`]). */
    pub fn peak_memory_bytes(&self) -> u64 {
        self.peak_memory_bytes.load(Ordering::Relaxed)
    }

    /** Total bytes spilled to temporary storage across the query. */
    pub fn spill_bytes(&self) -> u64 {
        self.spill_bytes.load(Ordering::Relaxed)
    }

    /** Total spill files/runs created across the query. */
    pub fn spill_runs(&self) -> u64 {
        self.spill_runs.load(Ordering::Relaxed)
    }

    /** Output column names of the profiled inner query. */
    pub fn output_columns(&self) -> &[String] {
        &self.output_columns
    }

    /**
     * Register a new operator node as a child of the currently active node on this thread.
     *
     * Prefer [`Self::begin_node`] when building speculative cursors that may fall back.
     */
    pub fn register_node(
        &self,
        operator: &'static str,
        detail: impl Into<String>,
        fast_path: bool,
        estimated_rows: Option<u64>,
    ) -> ProfileNodeId {
        let parent = self.current_node_id();
        let mut nodes = self.nodes.lock().unwrap_or_else(|e| e.into_inner());
        let id = nodes.len();
        let node = Arc::new(ProfileNode::new(
            id,
            self.profiler_id,
            parent,
            operator,
            detail.into(),
            fast_path,
            estimated_rows,
        ));
        nodes.push(node);
        if let Some(parent_id) = parent
            && let Some(parent_node) = nodes.get(parent_id)
        {
            parent_node
                .children
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(id);
        }
        id
    }

    /**
     * Begin building an operator node and push it onto this thread's active parent stack.
     *
     * If the returned [`NodeScope`] is dropped without calling [`NodeScope::commit`], the
     * node is cleanly detached from its parent and marked discarded so speculative fallbacks
     * never leave orphan nodes in the profile tree.
     */
    pub fn begin_node(
        self: &Arc<Self>,
        operator: &'static str,
        detail: impl Into<String>,
        fast_path: bool,
        estimated_rows: Option<u64>,
    ) -> NodeScope {
        let id = self.register_node(operator, detail, fast_path, estimated_rows);
        self.push_active(id);
        NodeScope {
            profiler: Arc::clone(self),
            id,
            committed: false,
        }
    }

    /** Push `id` onto this thread's active stack for the lifetime of the returned guard. */
    #[inline]
    pub fn enter_node(self: &Arc<Self>, id: ProfileNodeId) -> ActiveNodeGuard {
        self.push_active(id);
        ActiveNodeGuard {
            profiler_id: self.profiler_id,
            node_id: id,
        }
    }

    #[inline]
    fn push_active(&self, id: ProfileNodeId) {
        let pid = self.profiler_id;
        ACTIVE_PROFILE_STACK.with(|stack| {
            stack.borrow_mut().push((pid, id));
        });
    }

    #[inline]
    fn pop_active(profiler_id: u64, node_id: ProfileNodeId) {
        ACTIVE_PROFILE_STACK.with(|stack| {
            let mut s = stack.borrow_mut();
            if let Some(pos) = s
                .iter()
                .rposition(|&(pid, nid)| pid == profiler_id && nid == node_id)
            {
                s.remove(pos);
            }
        });
    }

    fn discard_node(&self, id: ProfileNodeId) {
        let nodes = self.nodes.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(node) = nodes.get(id) {
            node.discarded.store(true, Ordering::Relaxed);
            if let Some(parent_id) = node.parent
                && let Some(parent_node) = nodes.get(parent_id)
            {
                let mut children = parent_node
                    .children
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                children.retain(|&child| child != id);
            }
        }
    }

    /** Return the current node count so a speculative build can roll back registered nodes. */
    pub(crate) fn checkpoint(&self) -> usize {
        self.nodes.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    /** Discard all nodes registered at or after `mark` and detach them from their parents. */
    pub(crate) fn discard_since(&self, mark: usize) {
        let nodes = self.nodes.lock().unwrap_or_else(|e| e.into_inner());
        for id in mark..nodes.len() {
            let node = &nodes[id];
            node.discarded.store(true, Ordering::Relaxed);
            if let Some(parent_id) = node.parent
                && parent_id < mark
                && let Some(parent_node) = nodes.get(parent_id)
            {
                parent_node
                    .children
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .retain(|&child| child != id);
            }
        }
    }

    /**
     * Discard unused fallback child nodes in `start..end`, detaching them from any parent
     * outside the range and preserving their non-duplicate runtime annotations on that parent.
     */
    pub(crate) fn discard_range_and_promote_notes(&self, start: usize, end: usize) {
        let nodes = self.nodes.lock().unwrap_or_else(|e| e.into_inner());
        let upper = end.min(nodes.len());
        if start >= upper {
            return;
        }
        let mut promoted: Vec<String> = Vec::new();
        let mut target_parent: Option<ProfileNodeId> = None;
        for id in start..upper {
            let node = &nodes[id];
            node.discarded.store(true, Ordering::Relaxed);
            {
                let notes = node.runtime_notes.lock().unwrap_or_else(|e| e.into_inner());
                for note in notes.iter() {
                    if !promoted.contains(note) {
                        promoted.push(note.clone());
                    }
                }
            }
            if let Some(parent_id) = node.parent
                && (parent_id < start || parent_id >= upper)
                && let Some(parent_node) = nodes.get(parent_id)
            {
                if target_parent.is_none() {
                    target_parent = Some(parent_id);
                }
                parent_node
                    .children
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .retain(|&child| child != id);
            }
        }
        if let Some(parent_id) = target_parent
            && let Some(parent_node) = nodes.get(parent_id)
        {
            for note in promoted {
                let mut parent_notes = parent_node
                    .runtime_notes
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if !parent_notes.contains(&note) {
                    parent_notes.push(note);
                }
            }
        }
    }

    /** Attach or retrieve the [`ScanMetrics`] collector on the currently active node. */
    pub fn ensure_current_scan_metrics(&self) -> Option<Arc<ScanMetrics>> {
        let node = self.current_node()?;
        Some(node.ensure_scan_metrics())
    }

    /** Attach a [`ScanMetrics`] collector directly to `id`. */
    pub fn attach_scan_metrics(&self, id: ProfileNodeId, metrics: Arc<ScanMetrics>) {
        if let Some(node) = self.node(id) {
            *node.scan_metrics.lock().unwrap_or_else(|e| e.into_inner()) = Some(metrics);
        }
    }

    /** Record one spill operation (`bytes` written and 1 run) on query and active node. */
    pub fn record_spill(&self, bytes: u64) {
        self.record_spill_run();
        self.record_spill_bytes(bytes);
    }

    /** Record one newly opened spill file/run on query totals and the active node. */
    pub fn record_spill_run(&self) {
        self.spill_runs.fetch_add(1, Ordering::Relaxed);
        if let Some(node) = self.current_node() {
            node.spill_runs.fetch_add(1, Ordering::Relaxed);
        }
    }

    /** Record `bytes` written to spill storage on query totals and the active node. */
    pub fn record_spill_bytes(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        self.spill_bytes.fetch_add(bytes, Ordering::Relaxed);
        if let Some(node) = self.current_node() {
            node.spill_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    /** Finalize top-level execution duration and peak memory once draining finishes. */
    pub fn finish(&self, execution_ns: u64, peak_memory_bytes: u64) {
        self.execution_ns.store(execution_ns, Ordering::Relaxed);
        self.peak_memory_bytes
            .store(peak_memory_bytes, Ordering::Relaxed);
    }

    /** Attach the active [`FileStore`] when remote object disks are present for per-scan I/O sampling. */
    pub fn set_remote_io_source(&self, files: Arc<dyn FileStore>) {
        *self
            .remote_io_source
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(files);
        self.has_remote_io.store(true, Ordering::Release);
    }

    /** Fast lock-free check indicating whether remote object-store I/O sampling is enabled. */
    #[inline]
    pub fn has_remote_io(&self) -> bool {
        self.has_remote_io.load(Ordering::Acquire)
    }

    /** Sample the cumulative remote object-store counters from the attached [`FileStore`]. */
    pub fn sample_remote_io(&self) -> Option<RemoteIoCounters> {
        if !self.has_remote_io() {
            return None;
        }
        let guard = self
            .remote_io_source
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard.as_ref()?.remote_io_counters()
    }

    /** Return the statement-wide remote object-store I/O delta recorded for this query, if any. */
    pub fn remote_io(&self) -> Option<RemoteIoCounters> {
        *self.remote_io.lock().unwrap_or_else(|e| e.into_inner())
    }

    /**
     * Record the statement-wide remote object-store I/O delta (`after - before`) and
     * reconcile any unattributed background worker I/O onto the active scan node(s).
     */
    pub fn record_remote_io(&self, total_delta: RemoteIoCounters) {
        if total_delta.is_empty() {
            return;
        }
        *self.remote_io.lock().unwrap_or_else(|e| e.into_inner()) = Some(total_delta);
        let nodes = self.nodes();
        let mut recorded = RemoteIoCounters::default();
        let mut scan_nodes: Vec<&Arc<ProfileNode>> = Vec::new();
        for node in &nodes {
            if node.is_discarded() {
                continue;
            }
            if let Some(m) = node.scan_metrics() {
                let snap = m.snapshot();
                recorded = recorded.saturating_add(RemoteIoCounters {
                    requests: snap.remote_requests,
                    bytes_read: snap.remote_bytes_read,
                    cache_hits: snap.remote_cache_hits,
                    cache_misses: snap.remote_cache_misses,
                });
                scan_nodes.push(node);
            }
        }
        let remainder = total_delta.saturating_sub(recorded);
        if remainder.is_empty() {
            return;
        }
        if let Some(target) = scan_nodes
            .iter()
            .copied()
            .find(|n| n.worker_count.load(Ordering::Relaxed) > 1)
            .or_else(|| scan_nodes.first().copied())
        {
            target.add_remote_io(remainder);
        } else {
            let roots = self.root_ids();
            if let [root_id] = roots.as_slice()
                && let Some(root) = nodes.get(*root_id)
            {
                let m = root.ensure_scan_metrics();
                add_remote_io_to_scan_metrics(&m, remainder);
            }
        }
    }

    /** Collect active (non-discarded) root node IDs. */
    fn root_ids(&self) -> Vec<ProfileNodeId> {
        let nodes = self.nodes.lock().unwrap_or_else(|e| e.into_inner());
        nodes
            .iter()
            .filter(|n| n.parent.is_none() && !n.is_discarded())
            .map(|n| n.id)
            .collect()
    }

    /** Compute inclusive and self timing for `node` against its live children. */
    fn node_timings(&self, nodes: &[Arc<ProfileNode>], node: &ProfileNode) -> (u64, u64) {
        let total = node.total_ns.load(Ordering::Relaxed);
        let children_total: u64 = node
            .children
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter_map(|&cid| nodes.get(cid))
            .filter(|c| !c.is_discarded())
            .map(|c| c.total_ns.load(Ordering::Relaxed))
            .sum();
        let self_ns = total.saturating_sub(children_total);
        (total, self_ns)
    }

    /**
     * Render the collected profile as a Unicode tree (`├─`, `└─`, `│`).
     *
     * When `include_io` is `true`, non-zero storage pruning, I/O, cache, remote,
     * projection, and search sub-lines are emitted under each scan operator.
     */
    pub fn format_tree(&self, include_io: bool) -> String {
        let nodes = self.nodes();
        let roots = self.root_ids();
        let mut out = String::new();
        self.write_header(&mut out);
        for (idx, root_id) in roots.iter().enumerate() {
            if let Some(root) = nodes.get(*root_id) {
                let is_last = idx + 1 == roots.len();
                self.write_tree_node(&mut out, &nodes, root, "", is_last, true, include_io);
            }
        }
        if out.ends_with('\n') {
            out.pop();
        }
        out
    }

    /**
     * Render the collected profile as plain ASCII indented text (no box-drawing glyphs).
     */
    pub fn format_text(&self, include_io: bool) -> String {
        let nodes = self.nodes();
        let roots = self.root_ids();
        let mut out = String::new();
        self.write_header(&mut out);
        for root_id in roots {
            if let Some(root) = nodes.get(root_id) {
                self.write_text_node(&mut out, &nodes, root, 0, include_io);
            }
        }
        if out.ends_with('\n') {
            out.pop();
        }
        out
    }

    /**
     * Render the collected profile as a single self-contained JSON document (`version: 1`,
     * `mode: "local"`).
     */
    pub fn format_json(&self) -> String {
        let nodes = self.nodes();
        let roots = self.root_ids();
        let exec_ns = self.effective_execution_ns(&nodes, &roots);
        let mut out = String::with_capacity(512);
        let _ = write!(
            out,
            "{{\"version\":1,\"mode\":\"local\",\"planning_ms\":{:.3},\"execution_ms\":{:.3},\"peak_memory_bytes\":{},\"spill_bytes\":{},\"spill_runs\":{},\"remote_io\":",
            ns_to_ms(self.planning_ns),
            ns_to_ms(exec_ns),
            self.peak_memory_bytes(),
            self.spill_bytes(),
            self.spill_runs(),
        );
        match self.remote_io() {
            Some(r) if !r.is_empty() => {
                let total_cache = r.cache_hits.saturating_add(r.cache_misses);
                let _ = write!(
                    out,
                    "{{\"requests\":{},\"bytes_read\":{},\"cache_hits\":{},\"cache_misses\":{},\"cache_hit_pct\":",
                    r.requests, r.bytes_read, r.cache_hits, r.cache_misses
                );
                if total_cache > 0 {
                    let _ = write!(out, "{:.1}", pct(r.cache_hits, total_cache));
                } else {
                    out.push_str("null");
                }
                out.push('}');
            }
            _ => out.push_str("null"),
        }
        out.push_str(",\"output_columns\":[");
        for (idx, col) in self.output_columns.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            json_escape_into(&mut out, col);
        }
        out.push_str("],\"plan\":");
        if roots.is_empty() {
            out.push_str("null");
        } else if roots.len() == 1 {
            if let Some(root) = nodes.get(roots[0]) {
                self.write_json_node(&mut out, &nodes, root, exec_ns);
            } else {
                out.push_str("null");
            }
        } else {
            // Multiple top-level roots: wrap in a synthetic root node so `"plan"` is always a tree.
            let _ = write!(
                out,
                "{{\"id\":0,\"operator\":\"Execution\",\"detail\":\"\",\"fast_path\":false,\"actual_rows\":0,\"actual_blocks\":0,\"calls\":0,\"estimated_rows\":null,\"misestimate\":false,\"total_ms\":{:.3},\"self_ms\":0.000,\"self_pct\":0.0,\"first_block_ms\":null,\"cpu_ms\":0.000,\"worker_count\":0,\"peak_memory_bytes\":0,\"spill_bytes\":0,\"spill_runs\":0,\"runtime_notes\":[],\"io\":null,\"children\":[",
                ns_to_ms(exec_ns)
            );
            for (idx, &root_id) in roots.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                if let Some(root) = nodes.get(root_id) {
                    self.write_json_node(&mut out, &nodes, root, exec_ns);
                }
            }
            out.push_str("]}");
        }
        out.push('}');
        out
    }

    fn effective_execution_ns(&self, nodes: &[Arc<ProfileNode>], roots: &[ProfileNodeId]) -> u64 {
        let recorded = self.execution_ns();
        if recorded > 0 {
            return recorded;
        }
        roots
            .iter()
            .filter_map(|&id| nodes.get(id))
            .map(|n| n.total_ns.load(Ordering::Relaxed))
            .sum()
    }

    fn write_header(&self, out: &mut String) {
        let nodes = self.nodes();
        let roots = self.root_ids();
        let exec_ns = self.effective_execution_ns(&nodes, &roots);
        let spill_bytes = self.spill_bytes();
        let spill_runs = self.spill_runs();
        let spill_str = if spill_runs > 0 {
            format!("{} ({spill_runs} runs)", format_bytes(spill_bytes))
        } else {
            format_bytes(spill_bytes)
        };
        let _ = write!(
            out,
            "Planning: {:.2} ms | Execution: {:.2} ms | Peak RAM: {} | Spill: {}",
            ns_to_ms(self.planning_ns),
            ns_to_ms(exec_ns),
            format_bytes(self.peak_memory_bytes()),
            spill_str,
        );
        if let Some(remote) = self.remote_io()
            && !remote.is_empty()
        {
            let total_cache = remote.cache_hits.saturating_add(remote.cache_misses);
            if total_cache > 0 {
                let _ = write!(
                    out,
                    " | Remote: {} reqs, {} ({:.1}% cache hit)",
                    remote.requests,
                    format_bytes(remote.bytes_read),
                    pct(remote.cache_hits, total_cache),
                );
            } else {
                let _ = write!(
                    out,
                    " | Remote: {} reqs, {}",
                    remote.requests,
                    format_bytes(remote.bytes_read),
                );
            }
        }
        out.push('\n');
    }

    #[allow(clippy::too_many_arguments)]
    fn write_tree_node(
        &self,
        out: &mut String,
        nodes: &[Arc<ProfileNode>],
        node: &ProfileNode,
        prefix: &str,
        is_last: bool,
        is_root: bool,
        include_io: bool,
    ) {
        let roots = self.root_ids();
        let exec_ns = self.effective_execution_ns(nodes, &roots);
        let (total_ns, self_ns) = self.node_timings(nodes, node);
        let connector = if is_root {
            ""
        } else if is_last {
            "└─ "
        } else {
            "├─ "
        };
        let _ = write!(out, "{prefix}{connector}");
        write_node_summary(out, node, total_ns, self_ns, exec_ns);
        out.push('\n');

        let live_children: Vec<&Arc<ProfileNode>> = node
            .children
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter_map(|&cid| nodes.get(cid))
            .filter(|c| !c.is_discarded())
            .collect();

        let child_prefix = if is_root {
            String::new()
        } else if is_last {
            format!("{prefix}   ")
        } else {
            format!("{prefix}│  ")
        };
        let detail_prefix = if live_children.is_empty() {
            format!("{child_prefix}   ")
        } else {
            format!("{child_prefix}│  ")
        };

        for line in node_detail_lines(node, total_ns, include_io) {
            let _ = writeln!(out, "{detail_prefix}{line}");
        }

        for (idx, child) in live_children.iter().enumerate() {
            let child_last = idx + 1 == live_children.len();
            self.write_tree_node(
                out,
                nodes,
                child,
                &child_prefix,
                child_last,
                false,
                include_io,
            );
        }
    }

    fn write_text_node(
        &self,
        out: &mut String,
        nodes: &[Arc<ProfileNode>],
        node: &ProfileNode,
        depth: usize,
        include_io: bool,
    ) {
        let roots = self.root_ids();
        let exec_ns = self.effective_execution_ns(nodes, &roots);
        let (total_ns, self_ns) = self.node_timings(nodes, node);
        for _ in 0..depth {
            out.push_str("  ");
        }
        write_node_summary(out, node, total_ns, self_ns, exec_ns);
        out.push('\n');

        for line in node_detail_lines(node, total_ns, include_io) {
            for _ in 0..=depth {
                out.push_str("  ");
            }
            out.push_str(&line);
            out.push('\n');
        }

        let live_children: Vec<&Arc<ProfileNode>> = node
            .children
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter_map(|&cid| nodes.get(cid))
            .filter(|c| !c.is_discarded())
            .collect();

        for child in live_children {
            self.write_text_node(out, nodes, child, depth + 1, include_io);
        }
    }

    fn write_json_node(
        &self,
        out: &mut String,
        nodes: &[Arc<ProfileNode>],
        node: &ProfileNode,
        exec_ns: u64,
    ) {
        let (total_ns, self_ns) = self.node_timings(nodes, node);
        let actual_rows = node.actual_rows.load(Ordering::Relaxed);
        let actual_blocks = node.actual_blocks.load(Ordering::Relaxed);
        let calls = node.calls.load(Ordering::Relaxed);
        let first_block = node.first_block_ns.load(Ordering::Relaxed);
        let cpu_ns = node.cpu_ns.load(Ordering::Relaxed);
        let worker_count = node.worker_count.load(Ordering::Relaxed);
        let peak_mem = node.peak_memory_bytes.load(Ordering::Relaxed);
        let spill_bytes = node.spill_bytes.load(Ordering::Relaxed);
        let spill_runs = node.spill_runs.load(Ordering::Relaxed);
        let self_pct = pct(self_ns, exec_ns);
        let misestimate = is_misestimate(actual_rows, node.estimated_rows);
        let detail = node
            .detail
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let notes = node
            .runtime_notes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let io_snap = node
            .scan_metrics
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|m| m.snapshot());

        let _ = write!(out, "{{\"id\":{},\"operator\":", node.id);
        json_escape_into(out, node.operator());
        out.push_str(",\"detail\":");
        json_escape_into(out, &detail);
        let _ = write!(
            out,
            ",\"fast_path\":{},\"actual_rows\":{},\"actual_blocks\":{},\"calls\":{},\"estimated_rows\":",
            node.fast_path, actual_rows, actual_blocks, calls
        );
        match node.estimated_rows {
            Some(est) => {
                let _ = write!(out, "{est}");
            }
            None => out.push_str("null"),
        }
        let _ = write!(
            out,
            ",\"misestimate\":{},\"total_ms\":{:.3},\"self_ms\":{:.3},\"self_pct\":{:.1},\"first_block_ms\":",
            misestimate,
            ns_to_ms(total_ns),
            ns_to_ms(self_ns),
            self_pct,
        );
        if first_block == NO_FIRST_BLOCK {
            out.push_str("null");
        } else {
            let _ = write!(out, "{:.3}", ns_to_ms(first_block));
        }
        let _ = write!(
            out,
            ",\"cpu_ms\":{:.3},\"worker_count\":{},\"peak_memory_bytes\":{},\"spill_bytes\":{},\"spill_runs\":{},\"runtime_notes\":[",
            ns_to_ms(cpu_ns),
            worker_count,
            peak_mem,
            spill_bytes,
            spill_runs,
        );
        for (idx, note) in notes.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            json_escape_into(out, note);
        }
        out.push_str("],\"io\":");
        match io_snap {
            Some(ref snap) => write_io_json(out, snap),
            None => out.push_str("null"),
        }
        out.push_str(",\"children\":[");
        let live_children: Vec<&Arc<ProfileNode>> = node
            .children
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter_map(|&cid| nodes.get(cid))
            .filter(|c| !c.is_discarded())
            .collect();
        for (idx, child) in live_children.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            self.write_json_node(out, nodes, child, exec_ns);
        }
        out.push_str("]}");
    }
}

/**
 * RAII guard for speculative operator registration during cursor construction.
 *
 * Call [`Self::commit`] once cursor construction succeeds; dropping without committing
 * pops the active stack and discards the uncommitted node from the profile tree.
 */
pub struct NodeScope {
    profiler: Arc<QueryProfiler>,
    id: ProfileNodeId,
    committed: bool,
}

impl NodeScope {
    /** Identifier of the newly registered node. */
    pub fn id(&self) -> ProfileNodeId {
        self.id
    }

    /** Update the physical operator name before committing. */
    pub fn set_operator(&self, op: &'static str) {
        if let Some(node) = self.profiler.node(self.id) {
            node.set_operator(op);
        }
    }

    /** Attach a runtime note to this node before committing. */
    pub fn add_runtime_note(&self, note: impl Into<String>) {
        if let Some(node) = self.profiler.node(self.id) {
            node.add_runtime_note(note);
        }
    }

    /**
     * Commit the node into the profile tree, pop it from the active parent stack,
     * and return the shared [`ProfileNode`] handle for cursor wrapping.
     */
    pub fn commit(mut self) -> Arc<ProfileNode> {
        self.committed = true;
        QueryProfiler::pop_active(self.profiler.profiler_id, self.id);
        self.profiler
            .node(self.id)
            .expect("committed profile node must exist")
    }
}

impl Drop for NodeScope {
    fn drop(&mut self) {
        if !self.committed {
            QueryProfiler::pop_active(self.profiler.profiler_id, self.id);
            self.profiler.discard_node(self.id);
        }
    }
}

/** RAII guard keeping `node_id` on the thread-local active stack during one cursor pull. */
pub struct ActiveNodeGuard {
    profiler_id: u64,
    node_id: ProfileNodeId,
}

impl Drop for ActiveNodeGuard {
    fn drop(&mut self) {
        QueryProfiler::pop_active(self.profiler_id, self.node_id);
    }
}

/**
 * RAII guard accumulating a parallel worker thread's elapsed wall time into
 * [`ProfileNode::cpu_ns`] via a lock-free relaxed atomic fetch-add on drop, while keeping
 * `node` active on the worker thread's stack so worker spills attribute to the owning node.
 *
 * When `node` is `None`, [`Self::start`] returns `None` with zero timer or atomic overhead.
 */
pub(crate) struct WorkerCpuGuard {
    node: Arc<ProfileNode>,
    started: Instant,
}

impl WorkerCpuGuard {
    /** Begin timing a worker thread against `node` when profiling is active. */
    #[inline]
    pub(crate) fn start(node: Option<&Arc<ProfileNode>>) -> Option<Self> {
        node.map(|n| {
            let pid = n.profiler_id;
            let nid = n.id;
            ACTIVE_PROFILE_STACK.with(|stack| {
                stack.borrow_mut().push((pid, nid));
            });
            Self {
                node: Arc::clone(n),
                started: Instant::now(),
            }
        })
    }
}

impl Drop for WorkerCpuGuard {
    #[inline]
    fn drop(&mut self) {
        let elapsed = self.started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        self.node.cpu_ns.fetch_add(elapsed, Ordering::Relaxed);
        QueryProfiler::pop_active(self.node.profiler_id, self.node.id);
    }
}

/**
 * Per-call RAII guard attributing remote object-store I/O deltas to the executing leaf
 * scan node while excluding deltas already attributed by nested child cursor calls.
 */
struct RemoteIoCallGuard<'a> {
    profiler: &'a QueryProfiler,
    node: &'a ProfileNode,
    before: RemoteIoCounters,
}

impl<'a> RemoteIoCallGuard<'a> {
    #[inline]
    fn enter(profiler: &'a QueryProfiler, node: &'a ProfileNode) -> Option<Self> {
        if !profiler.has_remote_io() {
            return None;
        }
        let before = profiler.sample_remote_io()?;
        REMOTE_IO_CHILD_STACK.with(|stack| {
            stack.borrow_mut().push(RemoteIoCounters::default());
        });
        Some(Self {
            profiler,
            node,
            before,
        })
    }
}

impl Drop for RemoteIoCallGuard<'_> {
    fn drop(&mut self) {
        let children_delta = REMOTE_IO_CHILD_STACK
            .with(|stack| stack.borrow_mut().pop())
            .unwrap_or_default();
        let Some(after) = self.profiler.sample_remote_io() else {
            return;
        };
        let call_delta = after.saturating_sub(self.before);
        if !call_delta.is_empty() {
            REMOTE_IO_CHILD_STACK.with(|stack| {
                if let Some(parent) = stack.borrow_mut().last_mut() {
                    *parent = parent.saturating_add(call_delta);
                }
            });
            let self_delta = call_delta.saturating_sub(children_delta);
            if !self_delta.is_empty() {
                self.node.add_remote_io(self_delta);
            }
        }
    }
}

/**
 * Profiling wrapper for a [`BlockCursor`].
 *
 * Installed ONLY when profiling is active (`env.profiler.is_some()`). Forwards EVERY
 * [`BlockCursor`] capability method (`accepts_integer_probe`, `set_integer_probe`,
 * `key_probe_order`, `set_key_probe`, `schema`, `sorted_by`, `next_prefix`, `count_rows`)
 * faithfully so profiling never disables optimizations or alters results.
 */
pub(crate) struct ProfiledBlockCursor<'a> {
    inner: Box<dyn BlockCursor + 'a>,
    profiler: Arc<QueryProfiler>,
    node: Arc<ProfileNode>,
}

impl<'a> ProfiledBlockCursor<'a> {
    pub(crate) fn wrap(
        inner: Box<dyn BlockCursor + 'a>,
        profiler: Arc<QueryProfiler>,
        node: Arc<ProfileNode>,
    ) -> Box<dyn BlockCursor + 'a> {
        Box::new(Self {
            inner,
            profiler,
            node,
        })
    }
}

impl BlockCursor for ProfiledBlockCursor<'_> {
    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        let _guard = self.profiler.enter_node(self.node.id);
        let _remote = RemoteIoCallGuard::enter(&self.profiler, &self.node);
        let t0 = Instant::now();
        let res = self.inner.next_block(rt);
        let elapsed = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        self.node.total_ns.fetch_add(elapsed, Ordering::Relaxed);
        self.node.calls.fetch_add(1, Ordering::Relaxed);
        if let Ok(Some(ref block)) = res {
            let rows = block.rows() as u64;
            if rows > 0 {
                self.node.record_first_block_ns(self.profiler.elapsed_ns());
                self.node.actual_rows.fetch_add(rows, Ordering::Relaxed);
            }
            self.node.actual_blocks.fetch_add(1, Ordering::Relaxed);
        }
        res
    }

    fn accepts_integer_probe(&self, key: usize) -> bool {
        self.inner.accepts_integer_probe(key)
    }

    fn set_integer_probe(
        &mut self,
        key: usize,
        values: Option<Vec<u64>>,
        bound: Option<(u64, u64)>,
    ) {
        self.inner.set_integer_probe(key, values, bound);
    }

    fn key_probe_order(&self, keys: &[(usize, DataType)]) -> Option<Vec<usize>> {
        self.inner.key_probe_order(keys)
    }

    fn set_key_probe(&mut self, keys: Vec<Vec<Value>>, held: Reservation) {
        self.inner.set_key_probe(keys, held);
    }

    fn next_prefix(&mut self, rt: &mut Runtime, remaining: u64) -> Result<Option<Block>> {
        let _guard = self.profiler.enter_node(self.node.id);
        let _remote = RemoteIoCallGuard::enter(&self.profiler, &self.node);
        let t0 = Instant::now();
        let res = self.inner.next_prefix(rt, remaining);
        let elapsed = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        self.node.total_ns.fetch_add(elapsed, Ordering::Relaxed);
        self.node.calls.fetch_add(1, Ordering::Relaxed);
        if let Ok(Some(ref block)) = res {
            let rows = block.rows() as u64;
            if rows > 0 {
                self.node.record_first_block_ns(self.profiler.elapsed_ns());
                self.node.actual_rows.fetch_add(rows, Ordering::Relaxed);
            }
            self.node.actual_blocks.fetch_add(1, Ordering::Relaxed);
        }
        res
    }

    fn schema(&self) -> Option<Arc<BlockSchema>> {
        self.inner.schema()
    }

    fn sorted_by(&self, keys: &[SortKey]) -> bool {
        self.inner.sorted_by(keys)
    }

    fn count_rows(&mut self, rt: &mut Runtime) -> Result<usize> {
        let _guard = self.profiler.enter_node(self.node.id);
        let _remote = RemoteIoCallGuard::enter(&self.profiler, &self.node);
        let t0 = Instant::now();
        let res = self.inner.count_rows(rt);
        let elapsed = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        self.node.total_ns.fetch_add(elapsed, Ordering::Relaxed);
        self.node.calls.fetch_add(1, Ordering::Relaxed);
        if let Ok(count) = res {
            if count > 0 {
                self.node.record_first_block_ns(self.profiler.elapsed_ns());
            }
            self.node
                .actual_rows
                .fetch_add(count as u64, Ordering::Relaxed);
        }
        res
    }
}

/**
 * Profiling wrapper for a [`RowCursor`]. Installed ONLY when profiling is active.
 */
pub(crate) struct ProfiledRowCursor<'a> {
    inner: Box<dyn RowCursor + 'a>,
    profiler: Arc<QueryProfiler>,
    node: Arc<ProfileNode>,
}

impl<'a> ProfiledRowCursor<'a> {
    pub(crate) fn wrap(
        inner: Box<dyn RowCursor + 'a>,
        profiler: Arc<QueryProfiler>,
        node: Arc<ProfileNode>,
    ) -> Box<dyn RowCursor + 'a> {
        Box::new(Self {
            inner,
            profiler,
            node,
        })
    }
}

impl RowCursor for ProfiledRowCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        let _guard = self.profiler.enter_node(self.node.id);
        let _remote = RemoteIoCallGuard::enter(&self.profiler, &self.node);
        let t0 = Instant::now();
        let res = self.inner.next_row(rt);
        let elapsed = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        self.node.total_ns.fetch_add(elapsed, Ordering::Relaxed);
        self.node.calls.fetch_add(1, Ordering::Relaxed);
        if let Ok(Some(_)) = res {
            self.node.record_first_block_ns(self.profiler.elapsed_ns());
            self.node.actual_rows.fetch_add(1, Ordering::Relaxed);
        }
        res
    }

    fn count_rows(&mut self, rt: &mut Runtime) -> Result<usize> {
        let _guard = self.profiler.enter_node(self.node.id);
        let _remote = RemoteIoCallGuard::enter(&self.profiler, &self.node);
        let t0 = Instant::now();
        let res = self.inner.count_rows(rt);
        let elapsed = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        self.node.total_ns.fetch_add(elapsed, Ordering::Relaxed);
        self.node.calls.fetch_add(1, Ordering::Relaxed);
        if let Ok(count) = res {
            if count > 0 {
                self.node.record_first_block_ns(self.profiler.elapsed_ns());
            }
            self.node
                .actual_rows
                .fetch_add(count as u64, Ordering::Relaxed);
        }
        res
    }
}

/**
 * Describe a [`PlanNode`] for profiling: returns `(operator_name, detail, runtime_notes)`.
 */
pub(crate) fn describe_plan_node(
    node: &PlanNode,
    catalog: &dyn Catalog,
) -> (&'static str, String, Vec<String>) {
    match node {
        PlanNode::SeqScan(scan) => {
            let notes = format_rf_consumers(catalog, scan.db, &scan.table, &scan.runtime_filters);
            ("SeqScan", scan.table.clone(), notes)
        }
        PlanNode::SortingKeyScan(scan) => {
            let mut detail = scan.table.clone();
            let mut tags = Vec::new();
            if scan.final_merge {
                tags.push("final");
            }
            if !scan.key.is_empty() {
                tags.push("pk");
            }
            if scan.prewhere.is_some() {
                tags.push("prewhere");
            }
            if !scan.indexes.is_empty() {
                tags.push("index");
            }
            if !scan.partition_filter.is_empty() {
                tags.push("partition");
            }
            if scan.vector.is_some() {
                tags.push("vector");
            }
            if scan.text.is_some() {
                tags.push("text");
            }
            if scan.qbit.is_some() {
                tags.push("qbit");
            }
            if !tags.is_empty() {
                let _ = write!(detail, ", {}", tags.join("+"));
            }
            let notes = format_rf_consumers(catalog, scan.db, &scan.table, &scan.runtime_filters);
            ("SortingKeyScan", detail, notes)
        }
        PlanNode::SystemTableScan(scan) => (
            "SystemTableScan",
            format!("system.{}", scan.table.table().name()),
            Vec::new(),
        ),
        PlanNode::TableFunctionScan(_) => ("TableFunctionScan", String::new(), Vec::new()),
        PlanNode::Filter { .. } => ("Filter", String::new(), Vec::new()),
        PlanNode::Expand { left, .. } => (
            "Expand",
            if *left {
                "LEFT".to_owned()
            } else {
                String::new()
            },
            Vec::new(),
        ),
        PlanNode::Project { exprs, .. } => ("Project", format!("{} cols", exprs.len()), Vec::new()),
        PlanNode::Sort { keys, limit, .. } => {
            let detail = match limit {
                Some(l) if l.with_ties => {
                    format!("{} keys, top {} with ties", keys.len(), l.retain)
                }
                Some(l) => format!("{} keys, top {}", keys.len(), l.retain),
                None => format!("{} keys", keys.len()),
            };
            ("Sort", detail, Vec::new())
        }
        PlanNode::Limit { tie_keys, .. } => (
            "Limit",
            if tie_keys.is_empty() {
                String::new()
            } else {
                "with ties".to_owned()
            },
            Vec::new(),
        ),
        PlanNode::Distinct { .. } => ("Distinct", String::new(), Vec::new()),
        PlanNode::DistinctOn(d) => ("DistinctOn", format!("{} keys", d.keys.len()), Vec::new()),
        PlanNode::LimitBy(lb) => ("LimitBy", format!("{} keys", lb.keys.len()), Vec::new()),
        PlanNode::Fill(_) => ("Fill", String::new(), Vec::new()),
        PlanNode::Unpivot(u) => (
            "Unpivot",
            format!("{} entries", u.entries.len()),
            Vec::new(),
        ),
        PlanNode::Aggregate(agg) => {
            let mut detail = format!(
                "groups: {}, aggs: {}",
                agg.group_by.len(),
                agg.aggregates.len()
            );
            if !agg.grouping_sets.is_empty() {
                let _ = write!(detail, ", sets: {}", agg.grouping_sets.len());
            }
            ("Aggregate", detail, Vec::new())
        }
        PlanNode::Window(w) => ("Window", format!("{} funcs", w.functions.len()), Vec::new()),
        PlanNode::Join(join) => {
            let op = match join.strategy {
                JoinStrategy::Hash { .. } => "HashJoin",
                JoinStrategy::NestedLoop => "NestedLoopJoin",
                JoinStrategy::Asof { .. } => "AsofJoin",
            };
            let detail = format!("{:?}", join.join_type);
            let notes = join
                .runtime_filters
                .iter()
                .map(|rf| format!("RuntimeFilter: build #{}", rf.id.0))
                .collect();
            (op, detail, notes)
        }
        PlanNode::LateralJoin(lj) => ("LateralJoin", format!("{:?}", lj.join_type), Vec::new()),
        PlanNode::SetOp(s) => ("SetOp", format!("{:?}", s.op), Vec::new()),
        PlanNode::CteScan { id, .. } => ("CteScan", format!("#{id}"), Vec::new()),
        PlanNode::RecursiveScan { .. } => ("RecursiveScan", String::new(), Vec::new()),
        PlanNode::Parallel { input } => {
            let (inner_op, inner_detail, inner_notes) = describe_plan_node(input, catalog);
            let detail = if inner_detail.is_empty() {
                inner_op.to_owned()
            } else {
                format!("{inner_op} ({inner_detail})")
            };
            ("Parallel", detail, inner_notes)
        }
        PlanNode::Values { rows } => ("Values", format!("{} rows", rows.len()), Vec::new()),
        PlanNode::SingleRow => ("SingleRow", String::new(), Vec::new()),
        PlanNode::Loop { .. } => ("Loop", String::new(), Vec::new()),
        PlanNode::Input { .. } => ("Input", String::new(), Vec::new()),
        PlanNode::InsertedBatch { batch_id, .. } => {
            ("InsertedBatch", format!("#{batch_id}"), Vec::new())
        }
        PlanNode::ExchangeScan { input_idx, .. } => {
            ("ExchangeScan", format!("inbox #{input_idx}"), Vec::new())
        }
        PlanNode::Insert(ins) => ("Insert", ins.table.clone(), Vec::new()),
        PlanNode::InsertFunction(_) => ("InsertFunction", String::new(), Vec::new()),
        PlanNode::Update(u) => ("Update", u.table.clone(), Vec::new()),
        PlanNode::Delete(d) => ("Delete", d.table.clone(), Vec::new()),
        PlanNode::Merge(m) => ("Merge", m.table.clone(), Vec::new()),
        PlanNode::Explain { .. } => ("Explain", String::new(), Vec::new()),
        PlanNode::ExplainAnalyze(_) => ("ExplainAnalyze", String::new(), Vec::new()),
    }
}

fn format_rf_consumers(
    catalog: &dyn Catalog,
    db: coordinator_types::DatabaseId,
    table: &str,
    consumers: &[coordinator_plan::RuntimeFilterConsumer],
) -> Vec<String> {
    if consumers.is_empty() {
        return Vec::new();
    }
    let td = catalog.table_in(db, table).ok().flatten();
    consumers
        .iter()
        .map(|rf| {
            let col_name = td
                .and_then(|def| def.columns.get(rf.column))
                .map(|c| c.name.as_str())
                .unwrap_or("?");
            format!("RuntimeFilter: apply #{} on col {col_name}", rf.id.0)
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Formatting helpers
// ---------------------------------------------------------------------------

#[inline]
fn ns_to_ms(ns: u64) -> f64 {
    ns as f64 / 1_000_000.0
}

#[inline]
fn pct(part: u64, whole: u64) -> f64 {
    if whole == 0 {
        0.0
    } else {
        ((part as f64 / whole as f64) * 100.0).clamp(0.0, 100.0)
    }
}

/**
 * Return `true` when actual vs estimated row counts diverge by at least 10x
 * (or one side is 0 while the other is at least 100).
 */
pub(crate) fn is_misestimate(actual: u64, estimated: Option<u64>) -> bool {
    let Some(est) = estimated else {
        return false;
    };
    if est > 0 && actual > 0 {
        actual >= est.saturating_mul(10) || est >= actual.saturating_mul(10)
    } else {
        (est == 0 && actual >= 100) || (actual == 0 && est >= 100)
    }
}

fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GIB {
        format!("{:.2} GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.2} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.2} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}

fn write_node_summary(
    out: &mut String,
    node: &ProfileNode,
    total_ns: u64,
    self_ns: u64,
    exec_ns: u64,
) {
    let detail = node.detail.lock().unwrap_or_else(|e| e.into_inner());
    out.push_str(node.operator());
    if !detail.is_empty() {
        let _ = write!(out, " ({detail})");
    }
    if node.fast_path {
        out.push_str(" [fast-path]");
    }
    let actual_rows = node.actual_rows.load(Ordering::Relaxed);
    let self_pct = pct(self_ns, exec_ns);
    let _ = write!(
        out,
        "  self: {:.2} ms ({:.1}%), total: {:.2} ms, rows: {}",
        ns_to_ms(self_ns),
        self_pct,
        ns_to_ms(total_ns),
        actual_rows,
    );
    if let Some(est) = node.estimated_rows {
        if is_misestimate(actual_rows, Some(est)) {
            let _ = write!(out, " (est: {est} [!])");
        } else {
            let _ = write!(out, " (est: {est})");
        }
    }
}

fn node_detail_lines(node: &ProfileNode, total_ns: u64, include_io: bool) -> Vec<String> {
    let mut lines = Vec::new();
    let workers = node.worker_count.load(Ordering::Relaxed);
    if workers > 1 {
        let cpu_ns = node.cpu_ns.load(Ordering::Relaxed);
        lines.push(format!(
            "Parallel: {workers} workers (cpu: {:.2} ms, wall: {:.2} ms)",
            ns_to_ms(cpu_ns),
            ns_to_ms(total_ns),
        ));
    }
    let mem = node.peak_memory_bytes.load(Ordering::Relaxed);
    let spill_bytes = node.spill_bytes.load(Ordering::Relaxed);
    let spill_runs = node.spill_runs.load(Ordering::Relaxed);
    if mem > 0 || spill_bytes > 0 || spill_runs > 0 {
        let mut parts = Vec::new();
        if mem > 0 {
            parts.push(format!("mem: {}", format_bytes(mem)));
        }
        if spill_bytes > 0 || spill_runs > 0 {
            if spill_runs > 0 {
                parts.push(format!(
                    "spill: {} ({spill_runs} runs)",
                    format_bytes(spill_bytes)
                ));
            } else {
                parts.push(format!("spill: {}", format_bytes(spill_bytes)));
            }
        }
        lines.push(parts.join(", "));
    }
    {
        let notes = node.runtime_notes.lock().unwrap_or_else(|e| e.into_inner());
        for note in notes.iter() {
            lines.push(note.clone());
        }
    }
    if include_io
        && let Some(metrics) = node
            .scan_metrics
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
    {
        let snap = metrics.snapshot();
        append_io_lines(&mut lines, &snap);
    }
    lines
}

fn append_io_lines(lines: &mut Vec<String>, snap: &ScanMetricsSnapshot) {
    if let Some(ref proj) = snap.projection_used {
        lines.push(format!("Projection: {proj}"));
    }
    if snap.parts_total > 0
        || snap.parts_read > 0
        || snap.granules_total > 0
        || snap.granules_read > 0
    {
        let mut segs = Vec::new();
        if snap.parts_total > 0 || snap.parts_read > 0 {
            let mut pruned = Vec::new();
            if snap.parts_pruned_partition > 0 {
                pruned.push(format!("partition: {}", snap.parts_pruned_partition));
            }
            if snap.parts_pruned_pk > 0 {
                pruned.push(format!("pk: {}", snap.parts_pruned_pk));
            }
            if snap.parts_pruned_index > 0 {
                pruned.push(format!("index: {}", snap.parts_pruned_index));
            }
            if snap.parts_pruned_runtime_filter > 0 {
                pruned.push(format!("rf: {}", snap.parts_pruned_runtime_filter));
            }
            if pruned.is_empty() {
                segs.push(format!("parts {}/{}", snap.parts_read, snap.parts_total));
            } else {
                segs.push(format!(
                    "parts {}/{} (pruned {})",
                    snap.parts_read,
                    snap.parts_total,
                    pruned.join(", ")
                ));
            }
        }
        if snap.granules_total > 0 || snap.granules_read > 0 {
            let mut pruned = Vec::new();
            if snap.granules_pruned_pk > 0 {
                pruned.push(format!("pk: {}", snap.granules_pruned_pk));
            }
            if snap.granules_pruned_index > 0 {
                pruned.push(format!("index: {}", snap.granules_pruned_index));
            }
            if snap.granules_pruned_runtime_filter > 0 {
                pruned.push(format!("rf: {}", snap.granules_pruned_runtime_filter));
            }
            if snap.granules_pruned_prewhere > 0 {
                pruned.push(format!("prewhere: {}", snap.granules_pruned_prewhere));
            }
            if pruned.is_empty() {
                segs.push(format!(
                    "granules {}/{}",
                    snap.granules_read, snap.granules_total
                ));
            } else {
                segs.push(format!(
                    "granules {}/{} (pruned {})",
                    snap.granules_read,
                    snap.granules_total,
                    pruned.join(", ")
                ));
            }
        }
        lines.push(format!("Pruning: {}", segs.join(", ")));
    }
    if snap.rows_scanned > 0 || snap.rows_after_prewhere > 0 || snap.rows_pruned_runtime_filter > 0
    {
        let mut s = format!("Scanned: {} rows", snap.rows_scanned);
        if snap.rows_after_prewhere > 0 {
            let _ = write!(s, ", after prewhere: {}", snap.rows_after_prewhere);
        }
        if snap.rows_pruned_runtime_filter > 0 {
            let _ = write!(s, ", rf pruned: {}", snap.rows_pruned_runtime_filter);
        }
        lines.push(s);
    }
    if snap.bytes_compressed > 0 || snap.bytes_uncompressed > 0 {
        lines.push(format!(
            "I/O: compressed {}, uncompressed {}",
            format_bytes(snap.bytes_compressed),
            format_bytes(snap.bytes_uncompressed),
        ));
    }
    if snap.cache_hits > 0 || snap.cache_misses > 0 {
        let total = snap.cache_hits.saturating_add(snap.cache_misses);
        lines.push(format!(
            "Cache: hits {}, misses {} ({:.1}% hit)",
            snap.cache_hits,
            snap.cache_misses,
            pct(snap.cache_hits, total),
        ));
    }
    if snap.remote_requests > 0
        || snap.remote_bytes_read > 0
        || snap.remote_cache_hits > 0
        || snap.remote_cache_misses > 0
    {
        let total_cache = snap
            .remote_cache_hits
            .saturating_add(snap.remote_cache_misses);
        if total_cache > 0 {
            lines.push(format!(
                "Remote: requests {}, read {}, cache hits {}/misses {} ({:.1}% hit)",
                snap.remote_requests,
                format_bytes(snap.remote_bytes_read),
                snap.remote_cache_hits,
                snap.remote_cache_misses,
                pct(snap.remote_cache_hits, total_cache),
            ));
        } else {
            lines.push(format!(
                "Remote: requests {}, read {}",
                snap.remote_requests,
                format_bytes(snap.remote_bytes_read),
            ));
        }
    }
    if snap.search_strategy.is_some()
        || snap.search_candidates > 0
        || snap.search_rescored > 0
        || snap.search_after_filter > 0
        || snap.search_rounds > 0
    {
        let mut segs = Vec::new();
        if let Some(ref strat) = snap.search_strategy {
            segs.push(format!("strategy {strat}"));
        }
        if snap.search_candidates > 0 {
            segs.push(format!("candidates {}", snap.search_candidates));
        }
        if snap.search_rescored > 0 {
            segs.push(format!("rescored {}", snap.search_rescored));
        }
        if snap.search_after_filter > 0 {
            segs.push(format!("after filter {}", snap.search_after_filter));
        }
        if snap.search_rounds > 0 {
            segs.push(format!("rounds {}", snap.search_rounds));
        }
        lines.push(format!("Search: {}", segs.join(", ")));
    }
}

fn write_io_json(out: &mut String, snap: &ScanMetricsSnapshot) {
    let total_remote_cache = snap
        .remote_cache_hits
        .saturating_add(snap.remote_cache_misses);
    let _ = write!(
        out,
        "{{\"parts_total\":{},\"parts_read\":{},\"parts_pruned_partition\":{},\"parts_pruned_pk\":{},\"parts_pruned_index\":{},\"parts_pruned_runtime_filter\":{},\"granules_total\":{},\"granules_read\":{},\"granules_pruned_pk\":{},\"granules_pruned_index\":{},\"granules_pruned_runtime_filter\":{},\"granules_pruned_prewhere\":{},\"rows_scanned\":{},\"rows_after_prewhere\":{},\"rows_pruned_runtime_filter\":{},\"bytes_compressed\":{},\"bytes_uncompressed\":{},\"cache_hits\":{},\"cache_misses\":{},\"remote_requests\":{},\"remote_bytes_read\":{},\"remote_cache_hits\":{},\"remote_cache_misses\":{},\"remote_cache_hit_pct\":",
        snap.parts_total,
        snap.parts_read,
        snap.parts_pruned_partition,
        snap.parts_pruned_pk,
        snap.parts_pruned_index,
        snap.parts_pruned_runtime_filter,
        snap.granules_total,
        snap.granules_read,
        snap.granules_pruned_pk,
        snap.granules_pruned_index,
        snap.granules_pruned_runtime_filter,
        snap.granules_pruned_prewhere,
        snap.rows_scanned,
        snap.rows_after_prewhere,
        snap.rows_pruned_runtime_filter,
        snap.bytes_compressed,
        snap.bytes_uncompressed,
        snap.cache_hits,
        snap.cache_misses,
        snap.remote_requests,
        snap.remote_bytes_read,
        snap.remote_cache_hits,
        snap.remote_cache_misses,
    );
    if total_remote_cache > 0 {
        let _ = write!(
            out,
            "{:.1}",
            pct(snap.remote_cache_hits, total_remote_cache)
        );
    } else {
        out.push_str("null");
    }
    let _ = write!(
        out,
        ",\"search_candidates\":{},\"search_rescored\":{},\"search_after_filter\":{},\"search_rounds\":{},\"projection_used\":",
        snap.search_candidates, snap.search_rescored, snap.search_after_filter, snap.search_rounds,
    );
    match &snap.projection_used {
        Some(p) => json_escape_into(out, p),
        None => out.push_str("null"),
    }
    out.push_str(",\"search_strategy\":");
    match &snap.search_strategy {
        Some(s) => json_escape_into(out, s),
        None => out.push_str("null"),
    }
    out.push('}');
}

fn json_escape_into(out: &mut String, s: &str) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn misestimate_threshold_matches_spec() {
        assert!(!is_misestimate(100, None));
        assert!(!is_misestimate(100, Some(100)));
        assert!(!is_misestimate(999, Some(100)));
        assert!(is_misestimate(1000, Some(100)));
        assert!(is_misestimate(10, Some(100)));
        assert!(!is_misestimate(11, Some(100)));
        assert!(!is_misestimate(99, Some(0)));
        assert!(is_misestimate(100, Some(0)));
        assert!(!is_misestimate(0, Some(99)));
        assert!(is_misestimate(0, Some(100)));
    }

    #[test]
    fn tree_text_and_json_render_self_time_io_and_fast_path() {
        let profiler = QueryProfiler::new(500_000, vec!["a".into(), "b".into()], HashMap::new());
        let root_scope = profiler.begin_node("RankedLimit", "orders", true, Some(10));
        let child_scope = profiler.begin_node("SortingKeyScan", "orders, pk", false, Some(100));
        let scan_metrics = profiler.ensure_current_scan_metrics().unwrap();
        scan_metrics.add_parts_total(4);
        scan_metrics.add_parts_read(1);
        scan_metrics.add_parts_pruned_pk(3);
        scan_metrics.add_granules_total(20);
        scan_metrics.add_granules_read(2);
        scan_metrics.add_granules_pruned_pk(18);
        scan_metrics.add_bytes_compressed(4096);
        scan_metrics.add_bytes_uncompressed(16384);
        scan_metrics.set_projection_used("proj_by_ts");
        let child = child_scope.commit();
        let root = root_scope.commit();

        child.total_ns.store(3_000_000, Ordering::Relaxed);
        child.actual_rows.store(2000, Ordering::Relaxed);
        child.worker_count.store(4, Ordering::Relaxed);
        child.cpu_ns.store(9_000_000, Ordering::Relaxed);

        root.total_ns.store(5_000_000, Ordering::Relaxed);
        root.actual_rows.store(10, Ordering::Relaxed);
        profiler.record_spill(8192);
        profiler.finish(5_000_000, 1_048_576);

        let tree = profiler.format_tree(true);
        assert!(tree.contains("Planning: 0.50 ms | Execution: 5.00 ms | Peak RAM: 1.00 MiB"));
        assert!(tree.contains("RankedLimit (orders) [fast-path]"));
        assert!(tree.contains("self: 2.00 ms (40.0%)"));
        assert!(tree.contains("└─ SortingKeyScan (orders, pk)"));
        assert!(tree.contains("rows: 2000 (est: 100 [!])"));
        assert!(tree.contains("Parallel: 4 workers (cpu: 9.00 ms, wall: 3.00 ms)"));
        assert!(tree.contains("Projection: proj_by_ts"));
        assert!(tree.contains("Pruning: parts 1/4 (pruned pk: 3), granules 2/20 (pruned pk: 18)"));

        let tree_no_io = profiler.format_tree(false);
        assert!(!tree_no_io.contains("Pruning:"));

        let text = profiler.format_text(true);
        assert!(!text.contains('└'));
        assert!(text.contains("  SortingKeyScan (orders, pk)"));

        let json = profiler.format_json();
        assert!(json.contains("\"version\":1"));
        assert!(json.contains("\"mode\":\"local\""));
        assert!(json.contains("\"fast_path\":true"));
        assert!(json.contains("\"misestimate\":true"));
        assert!(json.contains("\"projection_used\":\"proj_by_ts\""));
        assert!(json.contains("\"spill_bytes\":8192"));
    }

    #[test]
    fn uncommitted_node_scope_is_discarded_cleanly() {
        let profiler = QueryProfiler::new(0, vec![], HashMap::new());
        let root_scope = profiler.begin_node("Project", "", false, None);
        {
            let _aborted = profiler.begin_node("Filter", "", false, None);
        }
        let child_scope = profiler.begin_node("SingleRow", "", false, Some(1));
        let _child = child_scope.commit();
        let _root = root_scope.commit();

        let tree = profiler.format_tree(false);
        assert!(tree.contains("Project"));
        assert!(tree.contains("SingleRow"));
        assert!(!tree.contains("Filter"));
    }

    #[test]
    fn remote_io_formatting_reconciliation_and_runtime_filter_notes() {
        let profiler = QueryProfiler::new(250_000, vec!["x".into()], HashMap::new());
        let join_scope = profiler.begin_node("HashJoin", "Inner", false, Some(100));
        join_scope.add_runtime_note("RuntimeFilter: build #1");
        let scan_scope =
            profiler.begin_node("Parallel", "SortingKeyScan (orders)", false, Some(1000));
        let metrics = profiler.ensure_current_scan_metrics().unwrap();
        // Simulate partial remote IO captured during synchronous pull (1 req, 512 KiB, 2 hits, 1 miss).
        metrics.add_remote_requests(1);
        metrics.add_remote_bytes_read(512 * 1024);
        metrics.add_remote_cache_hits(2);
        metrics.add_remote_cache_misses(1);
        let scan_node = scan_scope.commit();
        let join_node = join_scope.commit();

        scan_node.worker_count.store(4, Ordering::Relaxed);
        {
            let _cpu = WorkerCpuGuard::start(Some(&scan_node));
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        assert!(scan_node.cpu_ns.load(Ordering::Relaxed) > 0);

        // RuntimeFilter build telemetry replaces static placeholder and deduplicates updates.
        join_node.set_runtime_filter_note(1, "RuntimeFilter #1: 50000 keys (64 KiB Bloom)".into());
        join_node.set_runtime_filter_note(1, "RuntimeFilter #1: 50000 keys (64 KiB Bloom)".into());
        join_node.set_runtime_filter_note(2, "RuntimeFilter #2: bypassed".into());

        // Reconcile query-wide remote IO delta (adds background worker remainder onto Parallel scan).
        profiler.record_remote_io(RemoteIoCounters {
            requests: 2,
            bytes_read: 1024 * 1024,
            cache_hits: 6,
            cache_misses: 2,
        });
        profiler.finish(4_000_000, 2_097_152);

        let tree = profiler.format_tree(true);
        assert!(
            tree.contains("Remote: 2 reqs, 1.00 MiB (75.0% cache hit)"),
            "expected header remote summary: {tree}"
        );
        assert!(
            tree.contains("Remote: requests 2, read 1.00 MiB, cache hits 6/misses 2 (75.0% hit)"),
            "expected node remote summary with cache hit %: {tree}"
        );
        assert!(
            tree.contains("RuntimeFilter #1: 50000 keys (64 KiB Bloom)"),
            "expected replaced runtime filter note: {tree}"
        );
        assert!(
            !tree.contains("RuntimeFilter: build #1"),
            "static placeholder must be replaced: {tree}"
        );
        assert_eq!(
            tree.matches("RuntimeFilter #1:").count(),
            1,
            "must not duplicate runtime filter notes: {tree}"
        );
        assert!(tree.contains("RuntimeFilter #2: bypassed"), "{tree}");

        let json = profiler.format_json();
        assert!(
            json.contains("\"remote_io\":{\"requests\":2,\"bytes_read\":1048576,\"cache_hits\":6,\"cache_misses\":2,\"cache_hit_pct\":75.0}"),
            "expected top-level remote_io JSON: {json}"
        );
        assert!(
            json.contains("\"remote_requests\":2,\"remote_bytes_read\":1048576,\"remote_cache_hits\":6,\"remote_cache_misses\":2,\"remote_cache_hit_pct\":75.0"),
            "expected per-node io remote JSON: {json}"
        );
        assert!(
            json.contains("\"RuntimeFilter #1: 50000 keys (64 KiB Bloom)\""),
            "expected runtime filter JSON note: {json}"
        );
    }
}
