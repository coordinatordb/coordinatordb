/*!
 * Distributed [`StorageTable`] decorator (`DistributedTable`) and [`DistributedTableProvider`]
 * implementation (`ClusterTableProvider`).
 *
 * Wraps any local user base table opened during a Level-2 distributed query (`JOIN`, CTE,
 * `WITH RECURSIVE`, subqueries, window functions, `HAVING`, compound `SELECT`, `VIEW`s,
 * complex aggregates) so `SeqScan` and `SortingKeyScan` transparently stream rows from both
 * the local shard and every remote shard with:
 * - column projection and primary-key / `prewhere` SQL pushdown ([`crate::pushdown`]);
 * - bounded backpressure channels for streaming remote shards in parallel;
 * - automatic replica read fallback and `on_node_error = skip | fail` enforcement;
 * - `parallel_scan` morsels combining local morsels with one streaming morsel per remote shard;
 * - a bounded per-statement memo cache for small repeated scans (e.g. correlated subqueries).
 */

use crate::pushdown::{RemoteScanPlan, compile_remote_scan};
use crate::topology::OnNodeError;
use crate::transport::RemoteResultStream;
use coordinator_catalog::TableDef;
use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer};
use coordinator_expr::eval_block_prewhere;
use coordinator_sql::Setting;
use coordinator_storage::{
    DistributedTableProvider, ReadCtx, ScanCursor, ScanMorsels, ScanRequest, StorageTable,
};
use coordinator_types::{Error, ErrorCode, Result, Row, Value, value_bytes};
use std::collections::{HashMap, VecDeque};
use std::rc::Rc;
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};

/** Maximum bounded batches buffered in-flight across remote shard reader threads. */
const STREAM_CHANNEL_CAPACITY: usize = 8;

/** Maximum bytes memoized for one repeated remote scan within a single statement (4 MiB). */
const MEMO_ENTRY_MAX_BYTES: usize = 4 * 1024 * 1024;

/** Maximum total bytes memoized across all tables within one statement (16 MiB). */
const MEMO_STATEMENT_MAX_BYTES: usize = 16 * 1024 * 1024;

/**
 * Abstraction over opening streaming queries against individual remote shards (with
 * automatic replica fallback and health tracking).
 */
pub(crate) trait ShardStreamOpener: Send + Sync {
    /** Number of remote shards in the cluster topology. */
    fn shard_count(&self) -> usize;

    /**
     * Open a streaming query on remote shard `shard_index` (`0..shard_count()`).
     *
     * Returns `Ok(None)` when the shard does not hold the table yet (benign skip) or was
     * skipped under `on_node_error = skip`.
     */
    fn open_shard_stream(
        &self,
        shard_index: usize,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<Option<Box<dyn RemoteResultStream>>>;

    /** Configured error policy when a remote shard fails mid-stream. */
    fn on_node_error(&self) -> OnNodeError;

    /** Emit a diagnostic warning when a remote shard fails under `on_node_error = skip`. */
    fn warn(&self, message: &str);
}

/** Bounded per-statement memo cache for small repeated remote scans (e.g. correlated subqueries). */
#[derive(Default)]
struct StatementScanMemo {
    entries: HashMap<String, Arc<Vec<Vec<Row>>>>,
    total_bytes: usize,
}

impl StatementScanMemo {
    fn get(&self, key: &str) -> Option<Arc<Vec<Vec<Row>>>> {
        self.entries.get(key).cloned()
    }

    fn insert(&mut self, key: String, batches: Vec<Vec<Row>>, bytes: usize) {
        if bytes > MEMO_ENTRY_MAX_BYTES
            || self.total_bytes.saturating_add(bytes) > MEMO_STATEMENT_MAX_BYTES
        {
            return;
        }
        if !self.entries.contains_key(&key) {
            self.total_bytes = self.total_bytes.saturating_add(bytes);
            self.entries.insert(key, Arc::new(batches));
        }
    }
}

/** Statement-scoped [`DistributedTableProvider`] created by [`NodeCoordinator`](crate::NodeCoordinator). */
pub(crate) struct ClusterTableProvider {
    opener: Arc<dyn ShardStreamOpener>,
    current_db: String,
    settings: Arc<[Setting]>,
    memo: Arc<Mutex<StatementScanMemo>>,
}

impl ClusterTableProvider {
    pub(crate) fn new(
        opener: Arc<dyn ShardStreamOpener>,
        current_db: String,
        settings: Vec<Setting>,
    ) -> Self {
        Self {
            opener,
            current_db,
            settings: Arc::from(settings),
            memo: Arc::new(Mutex::new(StatementScanMemo::default())),
        }
    }
}

impl DistributedTableProvider for ClusterTableProvider {
    fn wrap_table(
        &self,
        database_name: &str,
        def: &TableDef,
        local: Rc<dyn StorageTable>,
    ) -> Result<Rc<dyn StorageTable>> {
        if self.opener.shard_count() == 0 {
            return Ok(local);
        }
        let table_schema = Arc::new(BlockSchema::new(
            def.columns
                .iter()
                .map(|c| c.data_type.clone())
                .collect::<Vec<_>>(),
        ));
        Ok(Rc::new(DistributedTable {
            db_name: database_name.to_owned(),
            def: def.clone(),
            table_schema,
            local,
            opener: Arc::clone(&self.opener),
            current_db: self.current_db.clone(),
            settings: Arc::clone(&self.settings),
            memo: Arc::clone(&self.memo),
        }))
    }
}

/**
 * A read-only [`StorageTable`] wrapper combining one local shard table with streaming
 * reads from all remote cluster shards.
 */
struct DistributedTable {
    db_name: String,
    def: TableDef,
    table_schema: Arc<BlockSchema>,
    local: Rc<dyn StorageTable>,
    opener: Arc<dyn ShardStreamOpener>,
    current_db: String,
    settings: Arc<[Setting]>,
    memo: Arc<Mutex<StatementScanMemo>>,
}

impl DistributedTable {
    /** Strip local-only candidate shortlists (vector/text/qbit) so local rows aren't truncated prematurely. */
    fn local_request<'a>(req: &'a ScanRequest<'a>) -> ScanRequest<'a> {
        ScanRequest {
            vector: None,
            text: None,
            qbit: None,
            ..*req
        }
    }
}

impl StorageTable for DistributedTable {
    fn def(&self) -> &TableDef {
        &self.def
    }

    fn scan<'a>(
        &'a self,
        ctx: ReadCtx<'a>,
        request: &ScanRequest<'_>,
    ) -> Result<Box<dyn ScanCursor + 'a>> {
        let local_req = Self::local_request(request);
        let local_cursor = self.local.scan(ctx, &local_req)?;
        let plan = compile_remote_scan(&self.db_name, &self.def, request);

        let memo_key = format!("{}|{}", self.current_db, plan.sql);
        let cached = self
            .memo
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&memo_key);

        let remote = match cached {
            Some(batches) => RemoteSource::Cached { batches, next: 0 },
            None => RemoteSource::Live(spawn_remote_readers(
                Arc::clone(&self.opener),
                self.current_db.clone(),
                plan.sql.clone(),
                Arc::clone(&self.settings),
                Some((Arc::clone(&self.memo), memo_key)),
            )),
        };

        Ok(Box::new(DistributedScanCursor {
            table_schema: Arc::clone(&self.table_schema),
            local: Some(local_cursor),
            remote,
            plan,
            pending_rows: VecDeque::new(),
        }))
    }

    fn parallel_scan(
        &self,
        ctx: ReadCtx<'_>,
        req: &ScanRequest<'_>,
        morsel_rows: u64,
    ) -> Result<Option<Arc<dyn ScanMorsels>>> {
        let local_req = Self::local_request(req);
        let Some(local_morsels) = self.local.parallel_scan(ctx, &local_req, morsel_rows)? else {
            return Ok(None);
        };
        let plan = compile_remote_scan(&self.db_name, &self.def, req);
        let remote_count = self.opener.shard_count();
        Ok(Some(Arc::new(DistributedScanMorsels {
            local_morsels,
            remote_count,
            table_schema: Arc::clone(&self.table_schema),
            plan,
            opener: Arc::clone(&self.opener),
            current_db: self.current_db.clone(),
            settings: Arc::clone(&self.settings),
        })))
    }

    fn append(&self, _ctx: ReadCtx<'_>, _row: Row) -> Result<()> {
        Err(Error::new(
            ErrorCode::ReadOnly,
            "cannot append directly to a distributed read table wrapper",
        ))
    }
}

enum RemoteMsg {
    Batch(Vec<Row>),
    Error(Error),
}

struct LiveRemoteReader {
    rx: Receiver<RemoteMsg>,
    handles: Vec<JoinHandle<()>>,
    memo: Option<(Arc<Mutex<StatementScanMemo>>, String)>,
    recorded: Vec<Vec<Row>>,
    recorded_bytes: usize,
    record_overflow: bool,
    failed: bool,
}

impl LiveRemoteReader {
    fn next_batch(&mut self) -> Result<Option<Vec<Row>>> {
        match self.rx.recv() {
            Ok(RemoteMsg::Batch(rows)) => {
                if self.memo.is_some() && !self.record_overflow {
                    let batch_bytes = estimate_rows_bytes(&rows);
                    if self.recorded_bytes.saturating_add(batch_bytes) <= MEMO_ENTRY_MAX_BYTES {
                        self.recorded_bytes = self.recorded_bytes.saturating_add(batch_bytes);
                        self.recorded.push(rows.clone());
                    } else {
                        self.record_overflow = true;
                        self.recorded.clear();
                    }
                }
                Ok(Some(rows))
            }
            Ok(RemoteMsg::Error(err)) => {
                self.failed = true;
                Err(err)
            }
            Err(_) => {
                // All shard reader threads finished cleanly.
                if !self.failed
                    && !self.record_overflow
                    && let Some((memo, key)) = self.memo.take()
                {
                    let recorded = std::mem::take(&mut self.recorded);
                    memo.lock().unwrap_or_else(PoisonError::into_inner).insert(
                        key,
                        recorded,
                        self.recorded_bytes,
                    );
                }
                Ok(None)
            }
        }
    }
}

impl Drop for LiveRemoteReader {
    fn drop(&mut self) {
        // Close the receiver first (by replacing with an already-disconnected channel) so
        // any blocked shard threads wake immediately on SendError and exit cleanly.
        let (_, dummy_rx) = mpsc::channel();
        let _ = std::mem::replace(&mut self.rx, dummy_rx);
        for handle in self.handles.drain(..) {
            let _ = handle.join();
        }
    }
}

fn spawn_remote_readers(
    opener: Arc<dyn ShardStreamOpener>,
    current_db: String,
    sql: String,
    settings: Arc<[Setting]>,
    memo: Option<(Arc<Mutex<StatementScanMemo>>, String)>,
) -> LiveRemoteReader {
    let shard_count = opener.shard_count();
    let (tx, rx) = mpsc::sync_channel::<RemoteMsg>(STREAM_CHANNEL_CAPACITY);
    let mut handles = Vec::with_capacity(shard_count);

    for shard_idx in 0..shard_count {
        let tx = tx.clone();
        let opener = Arc::clone(&opener);
        let current_db = current_db.clone();
        let sql = sql.clone();
        let settings = Arc::clone(&settings);
        if let Ok(handle) = thread::Builder::new()
            .name(format!("cdb-dist-shard-{shard_idx}"))
            .spawn(move || {
                match opener.open_shard_stream(shard_idx, &current_db, &sql, &settings) {
                    Ok(Some(mut stream)) => loop {
                        match stream.next_batch() {
                            Ok(Some(rows)) if rows.is_empty() => continue,
                            Ok(Some(rows)) => {
                                if tx.send(RemoteMsg::Batch(rows)).is_err() {
                                    // Consumer stopped early (e.g. LIMIT reached).
                                    break;
                                }
                            }
                            Ok(None) => break,
                            Err(err) => {
                                if opener.on_node_error() == OnNodeError::Fail {
                                    let _ = tx.send(RemoteMsg::Error(err));
                                } else {
                                    opener.warn(&format!(
                                        "Remote shard #{shard_idx} stream failed (skipped): {err}"
                                    ));
                                }
                                break;
                            }
                        }
                    },
                    Ok(None) => {}
                    Err(err) => {
                        if opener.on_node_error() == OnNodeError::Fail {
                            let _ = tx.send(RemoteMsg::Error(err));
                        } else {
                            opener.warn(&format!(
                                "Remote shard #{shard_idx} open failed (skipped): {err}"
                            ));
                        }
                    }
                }
            })
        {
            handles.push(handle);
        }
    }
    drop(tx);

    LiveRemoteReader {
        rx,
        handles,
        memo,
        recorded: Vec::new(),
        recorded_bytes: 0,
        record_overflow: false,
        failed: false,
    }
}

enum RemoteSource {
    Live(LiveRemoteReader),
    Cached {
        batches: Arc<Vec<Vec<Row>>>,
        next: usize,
    },
    Done,
}

impl RemoteSource {
    fn next_batch(&mut self) -> Result<Option<Vec<Row>>> {
        match self {
            RemoteSource::Live(reader) => {
                let res = reader.next_batch()?;
                if res.is_none() {
                    *self = RemoteSource::Done;
                }
                Ok(res)
            }
            RemoteSource::Cached { batches, next } => {
                if *next >= batches.len() {
                    *self = RemoteSource::Done;
                    return Ok(None);
                }
                let rows = batches[*next].clone();
                *next += 1;
                Ok(Some(rows))
            }
            RemoteSource::Done => Ok(None),
        }
    }
}

/**
 * Streaming [`ScanCursor`] that yields all local blocks/rows first, then streams remote
 * shard batches converted into full-width table [`Block`]s (with `residual_prewhere`
 * filtering when needed).
 */
struct DistributedScanCursor<'a> {
    table_schema: Arc<BlockSchema>,
    local: Option<Box<dyn ScanCursor + 'a>>,
    remote: RemoteSource,
    plan: RemoteScanPlan,
    pending_rows: VecDeque<Row>,
}

impl DistributedScanCursor<'_> {
    fn next_remote_block(&mut self, schema: &Arc<BlockSchema>) -> Result<Option<Block>> {
        loop {
            let Some(rows) = self.remote.next_batch()? else {
                return Ok(None);
            };
            if rows.is_empty() {
                continue;
            }
            let block = remote_rows_to_block(schema, &self.plan, rows)?;
            if block.rows() > 0 {
                return Ok(Some(block));
            }
        }
    }
}

impl ScanCursor for DistributedScanCursor<'_> {
    fn next_row(&mut self) -> Result<Option<Row>> {
        if let Some(row) = self.pending_rows.pop_front() {
            return Ok(Some(row));
        }
        if let Some(local) = self.local.as_mut() {
            if let Some(row) = local.next_row()? {
                return Ok(Some(row));
            }
            self.local = None;
        }
        let schema = Arc::clone(&self.table_schema);
        let Some(block) = self.next_remote_block(&schema)? else {
            return Ok(None);
        };
        let row_width = schema.len();
        for row_idx in 0..block.rows() {
            let mut out = vec![Value::Null; row_width];
            block.fill_row(row_idx, &mut out)?;
            self.pending_rows.push_back(out);
        }
        Ok(self.pending_rows.pop_front())
    }

    fn next_block(&mut self, schema: &Arc<BlockSchema>) -> Result<Option<Block>> {
        if !self.pending_rows.is_empty() {
            let rows: Vec<Row> = self.pending_rows.drain(..).collect();
            return Ok(Some(Block::from_rows(Arc::clone(schema), rows)?));
        }
        if let Some(local) = self.local.as_mut() {
            if let Some(block) = local.next_block(schema)? {
                return Ok(Some(block));
            }
            self.local = None;
        }
        self.next_remote_block(schema)
    }

    fn count(&mut self) -> Result<u64> {
        let mut total = self.pending_rows.len() as u64;
        self.pending_rows.clear();
        if let Some(mut local) = self.local.take() {
            total = total.saturating_add(local.count()?);
        }
        let schema = Arc::clone(&self.table_schema);
        while let Some(block) = self.next_remote_block(&schema)? {
            total = total.saturating_add(block.rows() as u64);
        }
        Ok(total)
    }
}

/**
 * Parallel [`ScanMorsels`] combining all local shard morsels (`0..local_len`) with one
 * independent streaming morsel per remote shard (`local_len..local_len + remote_count`).
 */
struct DistributedScanMorsels {
    local_morsels: Arc<dyn ScanMorsels>,
    remote_count: usize,
    table_schema: Arc<BlockSchema>,
    plan: RemoteScanPlan,
    opener: Arc<dyn ShardStreamOpener>,
    current_db: String,
    settings: Arc<[Setting]>,
}

impl ScanMorsels for DistributedScanMorsels {
    fn track_memory(&self, memory: &coordinator_memory::MemoryTracker) {
        self.local_morsels.track_memory(memory);
    }

    fn len(&self) -> usize {
        self.local_morsels.len() + self.remote_count
    }

    fn open(&self, morsel: usize) -> Result<Box<dyn ScanCursor + Send + '_>> {
        let local_len = self.local_morsels.len();
        if morsel < local_len {
            return self.local_morsels.open(morsel);
        }
        let shard_idx = morsel - local_len;
        let stream = match self.opener.open_shard_stream(
            shard_idx,
            &self.current_db,
            &self.plan.sql,
            &self.settings,
        ) {
            Ok(opt) => opt,
            Err(err) if self.opener.on_node_error() == OnNodeError::Skip => {
                self.opener.warn(&format!(
                    "Remote shard #{shard_idx} parallel open failed (skipped): {err}"
                ));
                None
            }
            Err(err) => return Err(err),
        };
        Ok(Box::new(SingleShardRemoteCursor {
            shard_idx,
            stream,
            opener: Arc::clone(&self.opener),
            table_schema: Arc::clone(&self.table_schema),
            plan: self.plan.clone(),
            pending_rows: VecDeque::new(),
        }))
    }
}

/** One remote shard's streaming [`ScanCursor`] used inside [`DistributedScanMorsels`]. */
struct SingleShardRemoteCursor {
    shard_idx: usize,
    stream: Option<Box<dyn RemoteResultStream>>,
    opener: Arc<dyn ShardStreamOpener>,
    table_schema: Arc<BlockSchema>,
    plan: RemoteScanPlan,
    pending_rows: VecDeque<Row>,
}

impl SingleShardRemoteCursor {
    fn next_remote_block(&mut self, schema: &Arc<BlockSchema>) -> Result<Option<Block>> {
        loop {
            let Some(stream) = self.stream.as_mut() else {
                return Ok(None);
            };
            match stream.next_batch() {
                Ok(Some(rows)) if rows.is_empty() => continue,
                Ok(Some(rows)) => {
                    let block = remote_rows_to_block(schema, &self.plan, rows)?;
                    if block.rows() > 0 {
                        return Ok(Some(block));
                    }
                }
                Ok(None) => {
                    self.stream = None;
                    return Ok(None);
                }
                Err(err) => {
                    self.stream = None;
                    if self.opener.on_node_error() == OnNodeError::Fail {
                        return Err(err);
                    }
                    self.opener.warn(&format!(
                        "Remote shard #{} parallel stream failed (skipped): {err}",
                        self.shard_idx
                    ));
                    return Ok(None);
                }
            }
        }
    }
}

impl ScanCursor for SingleShardRemoteCursor {
    fn next_row(&mut self) -> Result<Option<Row>> {
        if let Some(row) = self.pending_rows.pop_front() {
            return Ok(Some(row));
        }
        let schema = Arc::clone(&self.table_schema);
        let Some(block) = self.next_remote_block(&schema)? else {
            return Ok(None);
        };
        let row_width = schema.len();
        for row_idx in 0..block.rows() {
            let mut out = vec![Value::Null; row_width];
            block.fill_row(row_idx, &mut out)?;
            self.pending_rows.push_back(out);
        }
        Ok(self.pending_rows.pop_front())
    }

    fn next_block(&mut self, schema: &Arc<BlockSchema>) -> Result<Option<Block>> {
        if !self.pending_rows.is_empty() {
            let rows: Vec<Row> = self.pending_rows.drain(..).collect();
            return Ok(Some(Block::from_rows(Arc::clone(schema), rows)?));
        }
        self.next_remote_block(schema)
    }

    fn count(&mut self) -> Result<u64> {
        let mut total = self.pending_rows.len() as u64;
        self.pending_rows.clear();
        let schema = Arc::clone(&self.table_schema);
        while let Some(block) = self.next_remote_block(&schema)? {
            total = total.saturating_add(block.rows() as u64);
        }
        Ok(total)
    }
}

/**
 * Convert a batch of rows returned by `plan.sql` into a full-width table [`Block`] matching
 * `schema`, placing materialized [`Column`]s only in `plan.projected_columns` and applying
 * `plan.residual_prewhere` when present.
 */
fn remote_rows_to_block(
    schema: &Arc<BlockSchema>,
    plan: &RemoteScanPlan,
    rows: Vec<Row>,
) -> Result<Block> {
    let row_count = rows.len();
    let table_cols = schema.len();
    let mut columns: Vec<Option<Column>> = vec![None; table_cols];

    if !plan.select_dummy_one {
        let expected_width = plan.projected_columns.len();
        let mut buffers: Vec<ColumnBuffer> = plan
            .projected_columns
            .iter()
            .map(|&col_idx| {
                let mut buf = ColumnBuffer::new(&schema.types()[col_idx]);
                buf.reserve(row_count);
                buf
            })
            .collect();

        for row in rows {
            if row.len() != expected_width {
                return Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!(
                        "remote shard returned {} columns, expected {expected_width}",
                        row.len()
                    ),
                ));
            }
            for (buf, val) in buffers.iter_mut().zip(row) {
                buf.push(val)?;
            }
        }

        for (&col_idx, buf) in plan.projected_columns.iter().zip(buffers) {
            columns[col_idx] = Some(Column::new(Arc::new(buf)));
        }
    }

    let block = Block::new(Arc::clone(schema), columns, row_count)?;
    if let Some(ref prewhere) = plan.residual_prewhere {
        let mask = eval_block_prewhere(prewhere, &block)?;
        return block.selected(mask.true_selection());
    }
    Ok(block)
}

fn estimate_rows_bytes(rows: &[Row]) -> usize {
    let mut bytes = rows.len().saturating_mul(std::mem::size_of::<Row>());
    for row in rows {
        for v in row {
            bytes = bytes.saturating_add(value_bytes(v));
        }
    }
    bytes
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::CollectedResultStream;
    use coordinator_catalog::{ColumnDef, ConstraintDefs, StorageBinding, TableDef};
    use coordinator_files::MemFiles;
    use coordinator_storage::ReadCtx;
    use coordinator_types::{DataType, QueryResult};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct MockLocalTable {
        def: TableDef,
        rows: Vec<Row>,
    }

    struct VecCursor {
        rows: VecDeque<Row>,
    }

    impl ScanCursor for VecCursor {
        fn next_row(&mut self) -> Result<Option<Row>> {
            Ok(self.rows.pop_front())
        }
    }

    impl StorageTable for MockLocalTable {
        fn def(&self) -> &TableDef {
            &self.def
        }
        fn scan<'a>(
            &'a self,
            _ctx: ReadCtx<'a>,
            _request: &ScanRequest<'_>,
        ) -> Result<Box<dyn ScanCursor + 'a>> {
            Ok(Box::new(VecCursor {
                rows: self.rows.clone().into(),
            }))
        }
        fn append(&self, _ctx: ReadCtx<'_>, _row: Row) -> Result<()> {
            Ok(())
        }
    }

    struct MockOpener {
        shards: Vec<Result<Option<Vec<Row>>>>,
        on_error: OnNodeError,
        opens: AtomicUsize,
    }

    impl ShardStreamOpener for MockOpener {
        fn shard_count(&self) -> usize {
            self.shards.len()
        }

        fn open_shard_stream(
            &self,
            shard_index: usize,
            _current_db: &str,
            _sql: &str,
            _settings: &[Setting],
        ) -> Result<Option<Box<dyn RemoteResultStream>>> {
            self.opens.fetch_add(1, Ordering::Relaxed);
            match &self.shards[shard_index] {
                Ok(Some(rows)) => Ok(Some(Box::new(CollectedResultStream::new(QueryResult {
                    columns: vec!["id".to_owned(), "v".to_owned()],
                    types: vec![DataType::UInt64, DataType::Int64],
                    rows: rows.clone(),
                })))),
                Ok(None) => Ok(None),
                Err(e) => Err(e.clone()),
            }
        }

        fn on_node_error(&self) -> OnNodeError {
            self.on_error
        }

        fn warn(&self, _message: &str) {}
    }

    fn sample_def() -> TableDef {
        TableDef {
            name: "t".to_owned(),
            columns: vec![
                ColumnDef::new("id", DataType::UInt64),
                ColumnDef::new("v", DataType::Int64),
            ],
            checks: Vec::new(),
            constraints: ConstraintDefs::default(),
            storage: StorageBinding::default(),
        }
    }

    #[test]
    fn distributed_table_merges_local_and_remote_and_memoizes_repeats() {
        let def = sample_def();
        let local = Rc::new(MockLocalTable {
            def: def.clone(),
            rows: vec![vec![Value::UInt64(1), Value::Int64(10)]],
        });
        let opener = Arc::new(MockOpener {
            shards: vec![
                Ok(Some(vec![vec![Value::UInt64(2), Value::Int64(20)]])),
                Ok(Some(vec![vec![Value::UInt64(3), Value::Int64(30)]])),
            ],
            on_error: OnNodeError::Fail,
            opens: AtomicUsize::new(0),
        });
        let provider = ClusterTableProvider::new(
            Arc::clone(&opener) as Arc<dyn ShardStreamOpener>,
            "default".to_owned(),
            Vec::new(),
        );
        let wrapped = provider.wrap_table("default", &def, local).unwrap();
        let files: Arc<dyn coordinator_files::FileStore> = Arc::new(MemFiles::new());
        let ctx = ReadCtx::new(&files);

        // First scan hits remote shards (2 opens).
        let mut cur = wrapped.scan(ctx, &ScanRequest::default()).unwrap();
        let mut got = Vec::new();
        while let Some(row) = cur.next_row().unwrap() {
            got.push(row);
        }
        got.sort_by_key(|r| r[0].as_u64().unwrap());
        assert_eq!(
            got,
            vec![
                vec![Value::UInt64(1), Value::Int64(10)],
                vec![Value::UInt64(2), Value::Int64(20)],
                vec![Value::UInt64(3), Value::Int64(30)],
            ]
        );
        assert_eq!(opener.opens.load(Ordering::Relaxed), 2);

        // Second identical scan hits statement memo cache (still 2 opens!).
        let mut cur2 = wrapped.scan(ctx, &ScanRequest::default()).unwrap();
        let mut got2 = Vec::new();
        while let Some(row) = cur2.next_row().unwrap() {
            got2.push(row);
        }
        assert_eq!(got2.len(), 3);
        assert_eq!(opener.opens.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn distributed_table_respects_on_node_error_skip_vs_fail() {
        let def = sample_def();
        let local = Rc::new(MockLocalTable {
            def: def.clone(),
            rows: vec![vec![Value::UInt64(1), Value::Int64(10)]],
        });
        let files: Arc<dyn coordinator_files::FileStore> = Arc::new(MemFiles::new());
        let ctx = ReadCtx::new(&files);

        let skip_opener = Arc::new(MockOpener {
            shards: vec![
                Err(Error::new(ErrorCode::IoError, "offline")),
                Ok(Some(vec![vec![Value::UInt64(2), Value::Int64(20)]])),
            ],
            on_error: OnNodeError::Skip,
            opens: AtomicUsize::new(0),
        });
        let provider_skip = ClusterTableProvider::new(
            skip_opener as Arc<dyn ShardStreamOpener>,
            "default".to_owned(),
            Vec::new(),
        );
        let wrapped_skip = provider_skip
            .wrap_table("default", &def, Rc::clone(&local) as Rc<dyn StorageTable>)
            .unwrap();
        let mut cur = wrapped_skip.scan(ctx, &ScanRequest::default()).unwrap();
        let mut count = 0;
        while cur.next_row().unwrap().is_some() {
            count += 1;
        }
        assert_eq!(count, 2);

        let fail_opener = Arc::new(MockOpener {
            shards: vec![Err(Error::new(ErrorCode::IoError, "offline"))],
            on_error: OnNodeError::Fail,
            opens: AtomicUsize::new(0),
        });
        let provider_fail = ClusterTableProvider::new(
            fail_opener as Arc<dyn ShardStreamOpener>,
            "default".to_owned(),
            Vec::new(),
        );
        let wrapped_fail = provider_fail
            .wrap_table("default", &def, local as Rc<dyn StorageTable>)
            .unwrap();
        let mut cur = wrapped_fail.scan(ctx, &ScanRequest::default()).unwrap();
        let mut saw_err = false;
        loop {
            match cur.next_row() {
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(e) => {
                    assert_eq!(e.error_code(), ErrorCode::IoError);
                    saw_err = true;
                    break;
                }
            }
        }
        assert!(saw_err);
    }
}
