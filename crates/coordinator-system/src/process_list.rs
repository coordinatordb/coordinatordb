/*!
 * The process-wide list of running queries. Registration and removal take a short map lock;
 * execution updates only atomics, and a snapshot reads statuses outside the map lock.
 */

use crate::os::{random_bytes, thread_id};
use coordinator_files::{QueryIo, QueryIoScope};
use coordinator_memory::MemoryTracker;
use coordinator_types::{Error, ErrorQueryContext, Result};
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, RwLock};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/**
 * Cancellation shared by a transport and its running statement.
 *
 * The transport sets the flag when its response body is dropped. The runtime checks it
 * directly and also transfers it to `QueryStatus` when statement registration completes,
 * so a disconnect before registration cannot be lost.
 */
#[derive(Clone, Debug, Default)]
pub struct QueryCancellation(Arc<AtomicBool>);

impl QueryCancellation {
    /** Request cancellation; repeated calls are harmless. */
    pub fn cancel(&self) {
        self.0.store(true, Ordering::Release);
    }

    /** Whether the transport or caller has requested cancellation. */
    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/** A query identifier in the same UUIDv4 form used by the server log. */
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct QueryId(u128);

impl QueryId {
    /** Generate a fresh identifier; ids are unique for practical purposes, not secret. */
    pub fn random() -> Self {
        let bits = (u128::from(next_random()) << 64) | u128::from(next_random());
        Self((bits & !(0xF << 76) & !(0x3 << 62)) | (0x4 << 76) | (0x2 << 62))
    }

    /** Wrap known UUID bits, for fixtures and binary protocol adapters. */
    pub const fn from_bits(bits: u128) -> Self {
        Self(bits)
    }

    /** The UUID's 16 bytes read big-endian. */
    pub fn bits(self) -> u128 {
        self.0
    }
}

impl fmt::Display for QueryId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let bits = self.0;
        write!(
            f,
            "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
            bits >> 96,
            (bits >> 80) & 0xFFFF,
            (bits >> 64) & 0xFFFF,
            (bits >> 48) & 0xFFFF,
            bits & 0xFFFF_FFFF_FFFF
        )
    }
}

thread_local! {
    static RANDOM: Cell<[u64; 4]> = Cell::new(seed());
}

fn next_random() -> u64 {
    RANDOM.with(|cell| {
        let mut s = cell.get();
        let result = s[1].wrapping_mul(5).rotate_left(7).wrapping_mul(9);
        let t = s[1] << 17;
        s[2] ^= s[0];
        s[3] ^= s[1];
        s[1] ^= s[2];
        s[0] ^= s[3];
        s[2] ^= t;
        s[3] = s[3].rotate_left(45);
        cell.set(s);
        result
    })
}

fn seed() -> [u64; 4] {
    let mut state = [0; 4];
    if let Some(bytes) = random_bytes() {
        let (chunks, _) = bytes.as_chunks::<8>();
        for (word, chunk) in state.iter_mut().zip(chunks) {
            *word = u64::from_le_bytes(*chunk);
        }
    } else {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        let mut x = nanos ^ (u64::from(std::process::id()) << 32) ^ thread_id();
        for word in &mut state {
            x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = x;
            z = (z >> 30) ^ z.wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z >> 27) ^ z.wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^= z >> 31;
            *word = z;
        }
    }
    if state == [0; 4] {
        state[0] = 1;
    }
    state
}

/** Native TCP. */
pub const INTERFACE_TCP: i64 = 1;
/** HTTP API. */
pub const INTERFACE_HTTP: i64 = 2;
/** Embedded execution in the current process. */
pub const INTERFACE_LOCAL: i64 = 6;
/** An auxiliary background query. */
pub const INTERFACE_BACKGROUND: i64 = 9;

/**
 * Map a numeric [`ClientInfo::interface`] code to its canonical display name matching
 * `system.running_queries.client_interface`.
 */
pub fn interface_name(interface: i64) -> &'static str {
    match interface {
        1 => "TCP",
        2 => "HTTP",
        3 => "gRPC",
        4 => "MySQL",
        5 => "PostgreSQL",
        6 => "Local",
        7 => "TCP_Interserver",
        8 => "Prometheus",
        9 => "Background",
        10 => "ArrowFlight",
        11 => "IcebergRESTCatalog",
        _ => "Unknown",
    }
}

/** Immutable client and query-chain metadata shown by `system.running_queries`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientInfo {
    pub is_initial_query: bool,
    pub user: String,
    pub address: u128,
    pub port: u16,
    pub initial_user: String,
    pub initial_query_id: String,
    pub initial_address: u128,
    pub initial_port: u16,
    pub interface: i64,
    pub os_user: String,
    pub client_hostname: String,
    pub client_name: String,
    pub client_agent: String,
    pub client_revision: u64,
    pub client_version_major: u64,
    pub client_version_minor: u64,
    pub client_version_patch: u64,
    pub http_method: i64,
    pub http_user_agent: String,
    pub http_referer: String,
    pub forwarded_for: String,
    pub quota_key: String,
    pub distributed_depth: u64,
    pub is_internal: bool,
    /** Unique UUIDv4 of the network connection (`system.client_connections.connection_id`), if any. */
    pub connection_id: Option<u128>,
}

impl Default for ClientInfo {
    fn default() -> Self {
        Self {
            is_initial_query: true,
            user: "default".into(),
            address: 0,
            port: 0,
            initial_user: "default".into(),
            initial_query_id: String::new(),
            initial_address: 0,
            initial_port: 0,
            interface: INTERFACE_LOCAL,
            os_user: String::new(),
            client_hostname: String::new(),
            client_name: String::new(),
            client_agent: String::new(),
            client_revision: 0,
            client_version_major: 0,
            client_version_minor: 0,
            client_version_patch: 0,
            http_method: 0,
            http_user_agent: String::new(),
            http_referer: String::new(),
            forwarded_for: String::new(),
            quota_key: String::new(),
            distributed_depth: 0,
            is_internal: false,
            connection_id: None,
        }
    }
}

/** The immutable information needed to register one statement. */
#[derive(Debug, Clone)]
pub struct QueryInfo {
    pub id: QueryId,
    pub query: String,
    pub normalized_query_hash: u64,
    pub query_kind: &'static str,
    pub current_database: String,
    pub client: ClientInfo,
    pub settings: BTreeMap<String, String>,
    pub memory: MemoryTracker,
}

/** Events with the event names for operations CoordinatorDB performs. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProfileEvent {
    Query,
    SelectQuery,
    InsertQuery,
    OtherQuery,
    SelectedRows,
    SelectedBytes,
    InsertedRows,
    InsertedBytes,
    QueryTimeMicroseconds,
    SelectQueryTimeMicroseconds,
    InsertQueryTimeMicroseconds,
    OtherQueryTimeMicroseconds,
}

impl ProfileEvent {
    const COUNT: usize = 12;

    fn name(self) -> &'static str {
        match self {
            Self::Query => "Query",
            Self::SelectQuery => "SelectQuery",
            Self::InsertQuery => "InsertQuery",
            Self::OtherQuery => "OtherQuery",
            Self::SelectedRows => "SelectedRows",
            Self::SelectedBytes => "SelectedBytes",
            Self::InsertedRows => "InsertedRows",
            Self::InsertedBytes => "InsertedBytes",
            Self::QueryTimeMicroseconds => "QueryTimeMicroseconds",
            Self::SelectQueryTimeMicroseconds => "SelectQueryTimeMicroseconds",
            Self::InsertQueryTimeMicroseconds => "InsertQueryTimeMicroseconds",
            Self::OtherQueryTimeMicroseconds => "OtherQueryTimeMicroseconds",
        }
    }

    fn index(self) -> usize {
        self as usize
    }
}

/** One running statement shared by the engine, workers, and system-table snapshots. */
#[derive(Debug)]
pub struct QueryStatus {
    info: QueryInfo,
    started: Instant,
    read_rows: AtomicU64,
    read_bytes: AtomicU64,
    total_rows_approx: AtomicU64,
    written_rows: AtomicU64,
    written_bytes: AtomicU64,
    cancelled: AtomicBool,
    all_data_sent: AtomicBool,
    finished: AtomicBool,
    events: [AtomicU64; ProfileEvent::COUNT],
    io: Arc<QueryIo>,
    active_threads: AtomicUsize,
    peak_threads: AtomicUsize,
    thread_ids: Mutex<BTreeSet<u64>>,
}

impl QueryStatus {
    fn new(info: QueryInfo) -> Self {
        let status = Self {
            info,
            started: Instant::now(),
            read_rows: AtomicU64::new(0),
            read_bytes: AtomicU64::new(0),
            total_rows_approx: AtomicU64::new(0),
            written_rows: AtomicU64::new(0),
            written_bytes: AtomicU64::new(0),
            cancelled: AtomicBool::new(false),
            all_data_sent: AtomicBool::new(false),
            finished: AtomicBool::new(false),
            events: std::array::from_fn(|_| AtomicU64::new(0)),
            io: Arc::new(QueryIo::default()),
            active_threads: AtomicUsize::new(0),
            peak_threads: AtomicUsize::new(0),
            thread_ids: Mutex::new(BTreeSet::new()),
        };
        status.event(ProfileEvent::Query, 1);
        status.event(
            match status.info.query_kind {
                "Select" => ProfileEvent::SelectQuery,
                "Insert" => ProfileEvent::InsertQuery,
                _ => ProfileEvent::OtherQuery,
            },
            1,
        );
        status
    }

    /** The stable query id. */
    pub fn id(&self) -> QueryId {
        self.info.id
    }

    /** The immutable SQL text without an INSERT payload. */
    pub fn query(&self) -> &str {
        &self.info.query
    }

    /** The normalized SipHash-2-4 fingerprint of this query. */
    pub fn normalized_query_hash(&self) -> u64 {
        self.info.normalized_query_hash
    }

    /** The canonical statement kind (e.g., `"Select"`, `"Insert"`). */
    pub fn query_kind(&self) -> &'static str {
        self.info.query_kind
    }

    /** The client metadata attached to this query. */
    pub fn client(&self) -> &ClientInfo {
        &self.info.client
    }

    /** The query's initial query id (falling back to its own `id`). */
    pub fn initial_query_id(&self) -> String {
        if self.info.client.initial_query_id.is_empty() {
            self.info.id.to_string()
        } else {
            self.info.client.initial_query_id.clone()
        }
    }

    /** The database selected when the statement began. */
    pub fn current_database(&self) -> &str {
        &self.info.current_database
    }

    /** Non-default and overridden query settings captured at statement start. */
    pub fn settings(&self) -> &BTreeMap<String, String> {
        &self.info.settings
    }

    /** Physical rows read by scan sources so far. */
    pub fn read_rows(&self) -> u64 {
        self.read_rows.load(Ordering::Relaxed)
    }

    /** Uncompressed value bytes read by scan sources so far. */
    pub fn read_bytes(&self) -> u64 {
        self.read_bytes.load(Ordering::Relaxed)
    }

    /** Rows successfully appended to storage so far. */
    pub fn written_rows(&self) -> u64 {
        self.written_rows.load(Ordering::Relaxed)
    }

    /** Uncompressed value bytes successfully appended to storage so far. */
    pub fn written_bytes(&self) -> u64 {
        self.written_bytes.load(Ordering::Relaxed)
    }

    /** Peak tracked statement memory in bytes. */
    pub fn peak_memory_bytes(&self) -> i64 {
        signed(self.info.memory.peak())
    }

    /** Peak concurrent thread count observed for this query. */
    pub fn peak_threads(&self) -> u64 {
        self.peak_threads.load(Ordering::Acquire) as u64
    }

    /** Attach all worker threads to one physical recovery group. */
    pub fn set_recovery_group(&self, group: u64) {
        self.io.set_recovery_group(group);
    }

    /** The current physical recovery group, or zero after commit/abort. */
    pub fn recovery_group(&self) -> u64 {
        self.io.recovery_group()
    }

    /** Whether any worker changed files for this query. */
    pub fn recovery_dirty(&self) -> bool {
        self.io.recovery_dirty()
    }

    /** Whether the recovery commit needs the same durability as the table write. */
    pub fn recovery_sync(&self) -> bool {
        self.io.recovery_sync()
    }

    /** Add physical rows and uncompressed value bytes read by a source. */
    pub fn add_read(&self, rows: u64, bytes: u64) {
        self.read_rows.fetch_add(rows, Ordering::Relaxed);
        self.read_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.event(ProfileEvent::SelectedRows, rows);
        self.event(ProfileEvent::SelectedBytes, bytes);
    }

    /** Add rows and uncompressed value bytes successfully appended to storage. */
    pub fn add_written(&self, rows: u64, bytes: u64) {
        self.written_rows.fetch_add(rows, Ordering::Relaxed);
        self.written_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.event(ProfileEvent::InsertedRows, rows);
        self.event(ProfileEvent::InsertedBytes, bytes);
    }

    /** Increase the approximate number of rows newly discovered sources will read. */
    pub fn add_total_rows_approx(&self, rows: u64) {
        self.total_rows_approx.fetch_add(rows, Ordering::Relaxed);
    }

    /** Record a nonzero profile-event increment. */
    pub fn event(&self, event: ProfileEvent, amount: u64) {
        if amount != 0 {
            self.events[event.index()].fetch_add(amount, Ordering::Relaxed);
        }
    }

    /** Mark the query cancelled; execution checks observe this flag. */
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
    }

    /** Whether cancellation was requested. */
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    /** Mark the final response as sent while its registration is still alive. */
    pub fn mark_all_data_sent(&self) {
        self.all_data_sent.store(true, Ordering::Release);
    }

    /** Register the calling thread until the returned guard is dropped. */
    pub fn enter_thread(self: &Arc<Self>) -> QueryThreadGuard {
        let id = thread_id();
        self.thread_ids
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id);
        let active = self.active_threads.fetch_add(1, Ordering::AcqRel) + 1;
        self.peak_threads.fetch_max(active, Ordering::AcqRel);
        QueryThreadGuard {
            status: Arc::clone(self),
            _query: ErrorQueryContext::enter(self.info.id.to_string()),
            _io: self.io.enter(),
        }
    }

    fn finish(&self) {
        if self.finished.swap(true, Ordering::AcqRel) {
            return;
        }
        let micros = self.started.elapsed().as_micros().min(u128::from(u64::MAX)) as u64;
        self.event(ProfileEvent::QueryTimeMicroseconds, micros);
        self.event(
            match self.info.query_kind {
                "Select" => ProfileEvent::SelectQueryTimeMicroseconds,
                "Insert" => ProfileEvent::InsertQueryTimeMicroseconds,
                _ => ProfileEvent::OtherQueryTimeMicroseconds,
            },
            micros,
        );
    }

    /** Clone one point-in-time view; no registry lock is held while this runs. */
    pub fn snapshot(&self) -> SystemProcess {
        let events = (0..ProfileEvent::COUNT)
            .filter_map(|index| {
                let value = self.events[index].load(Ordering::Relaxed);
                let event = match index {
                    0 => ProfileEvent::Query,
                    1 => ProfileEvent::SelectQuery,
                    2 => ProfileEvent::InsertQuery,
                    3 => ProfileEvent::OtherQuery,
                    4 => ProfileEvent::SelectedRows,
                    5 => ProfileEvent::SelectedBytes,
                    6 => ProfileEvent::InsertedRows,
                    7 => ProfileEvent::InsertedBytes,
                    8 => ProfileEvent::QueryTimeMicroseconds,
                    9 => ProfileEvent::SelectQueryTimeMicroseconds,
                    10 => ProfileEvent::InsertQueryTimeMicroseconds,
                    _ => ProfileEvent::OtherQueryTimeMicroseconds,
                };
                (value != 0).then(|| (event.name().to_owned(), value))
            })
            .chain(
                [
                    ("StreamReadBytes", &self.io.stream_read_bytes),
                    ("StreamBlocksDecoded", &self.io.stream_blocks_decoded),
                    ("SpillWrittenBytes", &self.io.spill_written_bytes),
                ]
                .into_iter()
                .filter_map(|(name, counter)| {
                    let value = counter.load(Ordering::Relaxed);
                    (value != 0).then(|| (name.to_owned(), value))
                }),
            )
            .collect();
        SystemProcess {
            is_initial_query: self.info.client.is_initial_query,
            user: self.info.client.user.clone(),
            query_id: self.info.id.to_string(),
            address: self.info.client.address,
            port: self.info.client.port,
            initial_user: self.info.client.initial_user.clone(),
            initial_query_id: if self.info.client.initial_query_id.is_empty() {
                self.info.id.to_string()
            } else {
                self.info.client.initial_query_id.clone()
            },
            initial_address: self.info.client.initial_address,
            initial_port: self.info.client.initial_port,
            interface: self.info.client.interface,
            os_user: self.info.client.os_user.clone(),
            client_hostname: self.info.client.client_hostname.clone(),
            client_name: self.info.client.client_name.clone(),
            client_agent: self.info.client.client_agent.clone(),
            client_revision: self.info.client.client_revision,
            client_version_major: self.info.client.client_version_major,
            client_version_minor: self.info.client.client_version_minor,
            client_version_patch: self.info.client.client_version_patch,
            http_method: self.info.client.http_method,
            http_user_agent: self.info.client.http_user_agent.clone(),
            http_referer: self.info.client.http_referer.clone(),
            forwarded_for: self.info.client.forwarded_for.clone(),
            quota_key: self.info.client.quota_key.clone(),
            distributed_depth: self.info.client.distributed_depth,
            elapsed: self.started.elapsed().as_secs_f64(),
            is_cancelled: self.is_cancelled(),
            is_all_data_sent: self.all_data_sent.load(Ordering::Acquire),
            read_rows: self.read_rows.load(Ordering::Relaxed),
            read_bytes: self.read_bytes.load(Ordering::Relaxed),
            total_rows_approx: self.total_rows_approx.load(Ordering::Relaxed),
            written_rows: self.written_rows.load(Ordering::Relaxed),
            written_bytes: self.written_bytes.load(Ordering::Relaxed),
            memory_usage: signed(self.info.memory.used()),
            peak_memory_usage: signed(self.info.memory.peak()),
            spillable_memory_bytes: signed(self.info.memory.spillable()),
            query: self.info.query.clone(),
            normalized_query_hash: self.info.normalized_query_hash,
            query_kind: self.info.query_kind,
            thread_ids: self
                .thread_ids
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
                .copied()
                .collect(),
            peak_threads_usage: self.peak_threads.load(Ordering::Acquire) as u64,
            profile_events: events,
            settings: self.info.settings.clone(),
            current_database: self.info.current_database.clone(),
            is_internal: self.info.client.is_internal,
        }
    }
}

fn signed(bytes: u64) -> i64 {
    i64::try_from(bytes).unwrap_or(i64::MAX)
}

/** The active-thread half of a query registration. */
#[derive(Debug)]
pub struct QueryThreadGuard {
    status: Arc<QueryStatus>,
    /** Restores the enclosing query id after this thread leaves the statement. */
    _query: ErrorQueryContext,
    _io: QueryIoScope,
}

impl Drop for QueryThreadGuard {
    fn drop(&mut self) {
        self.status.active_threads.fetch_sub(1, Ordering::AcqRel);
    }
}

/** All values of one `system.running_queries` row, captured at slightly different atomic reads. */
#[derive(Debug, Clone, Default)]
pub struct SystemProcess {
    pub is_initial_query: bool,
    pub user: String,
    pub query_id: String,
    pub address: u128,
    pub port: u16,
    pub initial_user: String,
    pub initial_query_id: String,
    pub initial_address: u128,
    pub initial_port: u16,
    pub interface: i64,
    pub os_user: String,
    pub client_hostname: String,
    pub client_name: String,
    pub client_agent: String,
    pub client_revision: u64,
    pub client_version_major: u64,
    pub client_version_minor: u64,
    pub client_version_patch: u64,
    pub http_method: i64,
    pub http_user_agent: String,
    pub http_referer: String,
    pub forwarded_for: String,
    pub quota_key: String,
    pub distributed_depth: u64,
    pub elapsed: f64,
    pub is_cancelled: bool,
    pub is_all_data_sent: bool,
    pub read_rows: u64,
    pub read_bytes: u64,
    pub total_rows_approx: u64,
    pub written_rows: u64,
    pub written_bytes: u64,
    pub memory_usage: i64,
    pub peak_memory_usage: i64,
    pub spillable_memory_bytes: i64,
    pub query: String,
    pub normalized_query_hash: u64,
    pub query_kind: &'static str,
    pub thread_ids: Vec<u64>,
    pub peak_threads_usage: u64,
    pub profile_events: BTreeMap<String, u64>,
    pub settings: BTreeMap<String, String>,
    pub current_database: String,
    pub is_internal: bool,
}

/** A process-wide registry of currently executing statements. */
#[derive(Debug, Default)]
pub struct ProcessList {
    rows: RwLock<BTreeMap<u128, Arc<QueryStatus>>>,
}

impl ProcessList {
    /** An empty independent registry, useful for isolated engines and tests. */
    pub fn new() -> Self {
        Self::default()
    }

    /** The registry shared by ordinary connections in this process. */
    pub fn global() -> Arc<Self> {
        static GLOBAL: OnceLock<Arc<ProcessList>> = OnceLock::new();
        Arc::clone(GLOBAL.get_or_init(|| Arc::new(ProcessList::new())))
    }

    /** Register a statement until the returned guard drops. */
    pub fn register(self: &Arc<Self>, info: QueryInfo) -> Result<QueryGuard> {
        let id = info.id.bits();
        let status = Arc::new(QueryStatus::new(info));
        {
            let mut rows = self.rows.write().unwrap_or_else(PoisonError::into_inner);
            if rows.contains_key(&id) {
                return Err(Error::internal("query id is already running"));
            }
            rows.insert(id, Arc::clone(&status));
        }
        Ok(QueryGuard {
            list: Arc::clone(self),
            status,
        })
    }

    /** Return the number of currently registered running queries without cloning snapshots. */
    pub fn count(&self) -> usize {
        self.rows
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /** Clone the statuses, then snapshot them without holding the registry lock. */
    pub fn snapshot(&self) -> Vec<SystemProcess> {
        let statuses: Vec<_> = self
            .rows
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect();
        statuses.iter().map(|status| status.snapshot()).collect()
    }

    /** Request cancellation of a running query; `false` when it has already gone. */
    pub fn cancel(&self, id: QueryId) -> bool {
        let status = self
            .rows
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&id.bits())
            .cloned();
        status.is_some_and(|status| {
            status.cancel();
            true
        })
    }
}

/** The registry lifetime of one statement (`Send + Sync`; thread-local scopes are entered via [`QueryStatus::enter_thread`]). */
#[derive(Debug)]
pub struct QueryGuard {
    list: Arc<ProcessList>,
    status: Arc<QueryStatus>,
}

impl QueryGuard {
    /** The live status execution uses for progress updates. */
    pub fn status(&self) -> Arc<QueryStatus> {
        Arc::clone(&self.status)
    }

    /** Mark the response sent without ending execution registration. */
    pub fn mark_all_data_sent(&self) {
        self.status.mark_all_data_sent();
    }
}

impl Drop for QueryGuard {
    fn drop(&mut self) {
        self.status.finish();
        self.list
            .rows
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.status.id().bits());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info(id: QueryId) -> QueryInfo {
        QueryInfo {
            id,
            query: "SELECT 1".into(),
            normalized_query_hash: 42,
            query_kind: "Select",
            current_database: "default".into(),
            client: ClientInfo::default(),
            settings: BTreeMap::from([("max_workers".into(), "4".into())]),
            memory: MemoryTracker::new(0),
        }
    }

    #[test]
    fn a_guard_registers_progress_and_removes_the_row() {
        let list = Arc::new(ProcessList::new());
        let id = QueryId::random();
        let guard = list.register(info(id)).unwrap();
        let _main = guard.status().enter_thread();
        guard.status().add_read(3, 30);
        guard.status().add_written(2, 20);
        guard.status().add_total_rows_approx(10);
        let row = list.snapshot().remove(0);
        assert_eq!(row.query_id, id.to_string());
        assert_eq!((row.read_rows, row.read_bytes), (3, 30));
        assert_eq!((row.written_rows, row.written_bytes), (2, 20));
        assert_eq!(row.total_rows_approx, 10);
        assert_eq!(row.profile_events["SelectQuery"], 1);
        assert_eq!(row.settings["max_workers"], "4");
        assert_eq!(row.peak_threads_usage, 1);
        drop(guard);
        assert!(list.snapshot().is_empty());
    }

    #[test]
    fn duplicate_ids_do_not_replace_the_running_query() {
        let list = Arc::new(ProcessList::new());
        let id = QueryId::random();
        let _guard = list.register(info(id)).unwrap();
        assert!(list.register(info(id)).is_err());
        assert_eq!(list.snapshot().len(), 1);
    }

    #[test]
    fn cancellation_and_thread_peaks_are_live() {
        let list = Arc::new(ProcessList::new());
        let id = QueryId::random();
        let guard = list.register(info(id)).unwrap();
        let _main = guard.status().enter_thread();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (finish_tx, finish_rx) = std::sync::mpsc::channel();
        let worker = {
            let status = guard.status();
            std::thread::spawn(move || {
                let _thread = status.enter_thread();
                started_tx.send(()).unwrap();
                finish_rx.recv().unwrap();
            })
        };
        started_rx.recv().unwrap();
        assert_eq!(guard.status().snapshot().peak_threads_usage, 2);
        assert!(list.cancel(id));
        assert!(guard.status().snapshot().is_cancelled);
        finish_tx.send(()).unwrap();
        worker.join().unwrap();
        assert_eq!(guard.status().snapshot().thread_ids.len(), 2);
    }

    #[test]
    fn worker_errors_carry_the_query_id() {
        let list = Arc::new(ProcessList::new());
        let id = QueryId::from_bits(0x0123_4567_89ab_4cde_8fab_cdef_0123_4567);
        let guard = list.register(info(id)).unwrap();
        let status = guard.status();
        std::thread::spawn(move || {
            let _thread = status.enter_thread();
            let _error = Error::new(
                coordinator_types::ErrorCode::ClusterDoesntExist,
                "worker failure",
            );
        })
        .join()
        .unwrap();
        let rows = coordinator_types::error_snapshot(false, None);
        let error = rows
            .iter()
            .find(|error| error.code == coordinator_types::ErrorCode::ClusterDoesntExist)
            .expect("worker error");
        assert_eq!(error.query_id.as_ref(), id.to_string());
    }
}
