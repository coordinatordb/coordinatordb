/*!
 * Distributed [`StorageTable`] decorator (`DistributedTable`) and [`DistributedTableProvider`]
 * implementation (`ClusterTableProvider`).
 *
 * Wraps any local user base table opened during a Level-2 distributed query (`JOIN`, CTE,
 * `WITH RECURSIVE`, subqueries, window functions, `HAVING`, compound `SELECT`, `VIEW`s,
 * complex aggregates) so `SeqScan` and `SortingKeyScan` transparently stream compressed
 * columnar [`Block`]s from both the local shard and every remote shard with:
 * - zero-copy column projection and primary-key / `prewhere` SQL pushdown ([`crate::pushdown`]);
 * - bounded backpressure channels streaming native [`Block`]s without row materialization;
 * - automatic replica read fallback and `on_node_error = skip | fail` enforcement;
 * - `parallel_scan` morsels combining local morsels with one streaming morsel per remote shard;
 * - a bounded per-statement block memo cache for small repeated scans (e.g. correlated subqueries).
 */

use crate::exchange::remap_block_to_table;
use crate::pushdown::{RemoteScanPlan, compile_remote_scan};
use crate::topology::OnNodeError;
use crate::transport::{
    MERGED_STREAM_CHANNEL_CAPACITY, MergedStreamItem, MultiShardStream, RemoteResultStream,
};
use coordinator_catalog::TableDef;
use coordinator_columns::{Block, BlockSchema, RowSelection};
use coordinator_expr::eval_block_prewhere;
use coordinator_sql::Setting;
use coordinator_storage::{
    DistributedTableProvider, ReadCtx, ScanCursor, ScanMorsels, ScanRequest, StorageTable,
};
use coordinator_types::{Error, ErrorCode, Result, Row, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, PoisonError};

/** Maximum bytes memoized for one repeated remote scan within a single statement (4 MiB). */
const MEMO_ENTRY_MAX_BYTES: usize = 4 * 1024 * 1024;

/** Maximum total bytes memoized across all tables within one statement (16 MiB). */
const MEMO_STATEMENT_MAX_BYTES: usize = 16 * 1024 * 1024;

/**
 * Abstraction over opening streaming columnar queries against individual remote shards
 * (with automatic replica fallback and health tracking).
 */
pub(crate) trait ShardStreamOpener: Send + Sync + 'static {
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

    /**
     * Open a single merged multi-shard stream across all remote shards without spawning
     * per-query OS threads (overridden by [`NodeCoordinator`] to use async I/O).
     */
    fn open_merged_stream(
        self: Arc<Self>,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Box<dyn MultiShardStream> {
        let shard_count = self.shard_count();
        let (tx, rx) = mpsc::sync_channel::<MergedStreamItem>(MERGED_STREAM_CHANNEL_CAPACITY);
        let current_db = current_db.to_owned();
        let sql = sql.to_owned();
        let settings: Arc<[Setting]> = Arc::from(settings);
        for shard_idx in 0..shard_count {
            let tx = tx.clone();
            let opener = Arc::clone(&self);
            let current_db = current_db.clone();
            let sql = sql.clone();
            let settings = Arc::clone(&settings);
            let _ = std::thread::Builder::new()
                .name(format!("cdb-dist-shard-{shard_idx}"))
                .spawn(move || {
                    match opener.open_shard_stream(shard_idx, &current_db, &sql, &settings) {
                        Ok(Some(mut stream)) => loop {
                            match stream.next_block() {
                                Ok(Some(block)) if block.rows() == 0 => continue,
                                Ok(Some(block)) => {
                                    if tx.send(MergedStreamItem::Block(block)).is_err() {
                                        break;
                                    }
                                }
                                Ok(None) => break,
                                Err(err) => {
                                    if !crate::transport::is_transport_error(&err)
                                        || opener.on_node_error() == OnNodeError::Fail
                                    {
                                        let _ = tx.send(MergedStreamItem::Error(err));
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
                            if !crate::transport::is_transport_error(&err)
                                || opener.on_node_error() == OnNodeError::Fail
                            {
                                let _ = tx.send(MergedStreamItem::Error(err));
                            } else {
                                opener.warn(&format!(
                                    "Remote shard #{shard_idx} open failed (skipped): {err}"
                                ));
                            }
                        }
                    }
                });
        }
        drop(tx);
        Box::new(FallbackMergedStream { rx })
    }

    /** Configured error policy when a remote shard fails mid-stream. */
    fn on_node_error(&self) -> OnNodeError;

    /** Emit a diagnostic warning when a remote shard fails under `on_node_error = skip`. */
    fn warn(&self, message: &str);
}

struct FallbackMergedStream {
    rx: mpsc::Receiver<MergedStreamItem>,
}

impl MultiShardStream for FallbackMergedStream {
    fn next_item(&mut self) -> Option<MergedStreamItem> {
        self.rx.recv().ok()
    }
}

/** Bounded per-statement columnar memo cache for small repeated remote scans. */
#[derive(Default)]
struct StatementScanMemo {
    entries: HashMap<String, Arc<Vec<Block>>>,
    total_bytes: usize,
}

impl StatementScanMemo {
    fn get(&self, key: &str) -> Option<Arc<Vec<Block>>> {
        self.entries.get(key).cloned()
    }

    fn insert(&mut self, key: String, blocks: Vec<Block>, bytes: usize) {
        if bytes > MEMO_ENTRY_MAX_BYTES
            || self.total_bytes.saturating_add(bytes) > MEMO_STATEMENT_MAX_BYTES
        {
            return;
        }
        if !self.entries.contains_key(&key) {
            self.total_bytes = self.total_bytes.saturating_add(bytes);
            self.entries.insert(key, Arc::new(blocks));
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
        local: Box<dyn StorageTable>,
    ) -> Result<Box<dyn StorageTable>> {
        if self.opener.shard_count() == 0 {
            return Ok(local);
        }
        let table_schema = Arc::new(BlockSchema::new(
            def.columns
                .iter()
                .map(|c| c.data_type.clone())
                .collect::<Vec<_>>(),
        ));
        Ok(Box::new(DistributedTable {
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
 * columnar reads from all remote cluster shards.
 */
struct DistributedTable {
    db_name: String,
    def: TableDef,
    table_schema: Arc<BlockSchema>,
    local: Box<dyn StorageTable>,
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

        let remote = if plan.short_circuit_empty {
            RemoteSource::Done
        } else {
            let memo_key = format!("{}|{}", self.current_db, plan.sql);
            let cached = self
                .memo
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&memo_key);

            match cached {
                Some(blocks) => RemoteSource::Cached { blocks, next: 0 },
                None => RemoteSource::Live(LiveRemoteReader::new(
                    Arc::clone(&self.opener).open_merged_stream(
                        &self.current_db,
                        &plan.sql,
                        &self.settings,
                    ),
                    Some((Arc::clone(&self.memo), memo_key)),
                )),
            }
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
        let remote_count = if plan.short_circuit_empty {
            0
        } else {
            self.opener.shard_count()
        };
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

struct LiveRemoteReader {
    stream: Box<dyn MultiShardStream>,
    memo: Option<(Arc<Mutex<StatementScanMemo>>, String)>,
    recorded: Vec<Block>,
    recorded_bytes: usize,
    record_overflow: bool,
    failed: bool,
}

impl LiveRemoteReader {
    fn new(
        stream: Box<dyn MultiShardStream>,
        memo: Option<(Arc<Mutex<StatementScanMemo>>, String)>,
    ) -> Self {
        Self {
            stream,
            memo,
            recorded: Vec::new(),
            recorded_bytes: 0,
            record_overflow: false,
            failed: false,
        }
    }

    fn next_block(&mut self) -> Result<Option<Block>> {
        match self.stream.next_item() {
            Some(MergedStreamItem::Block(block)) => {
                if self.memo.is_some() && !self.record_overflow {
                    let block_bytes = block.allocated_bytes() as usize;
                    if self.recorded_bytes.saturating_add(block_bytes) <= MEMO_ENTRY_MAX_BYTES {
                        self.recorded_bytes = self.recorded_bytes.saturating_add(block_bytes);
                        self.recorded.push(block.clone());
                    } else {
                        self.record_overflow = true;
                        self.recorded.clear();
                    }
                }
                Ok(Some(block))
            }
            Some(MergedStreamItem::Error(err)) => {
                self.failed = true;
                Err(err)
            }
            None => {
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

enum RemoteSource {
    Live(LiveRemoteReader),
    Cached {
        blocks: Arc<Vec<Block>>,
        next: usize,
    },
    Done,
}

impl RemoteSource {
    fn next_block(&mut self) -> Result<Option<Block>> {
        match self {
            RemoteSource::Live(reader) => {
                let res = reader.next_block()?;
                if res.is_none() {
                    *self = RemoteSource::Done;
                }
                Ok(res)
            }
            RemoteSource::Cached { blocks, next } => {
                if *next >= blocks.len() {
                    *self = RemoteSource::Done;
                    return Ok(None);
                }
                let block = blocks[*next].clone();
                *next += 1;
                Ok(Some(block))
            }
            RemoteSource::Done => Ok(None),
        }
    }
}

/**
 * Streaming [`ScanCursor`] that yields all local blocks first, then streams remote
 * shard columnar [`Block`]s zero-copy into full-width table [`Block`]s (applying
 * `residual_prewhere` when needed).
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
        if self
            .plan
            .runtime_filters
            .iter()
            .any(|rf| rf.filter.data().is_some_and(|d| d.is_empty()))
        {
            self.remote = RemoteSource::Done;
            return Ok(None);
        }
        loop {
            let Some(incoming) = self.remote.next_block()? else {
                return Ok(None);
            };
            if incoming.rows() == 0 {
                continue;
            }
            let block = map_remote_block(schema, &self.plan, &incoming)?;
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
            Err(err)
                if self.opener.on_node_error() == OnNodeError::Skip
                    && crate::transport::is_transport_error(&err) =>
            {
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

/** One remote shard's streaming columnar [`ScanCursor`] used inside [`DistributedScanMorsels`]. */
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
        if self
            .plan
            .runtime_filters
            .iter()
            .any(|rf| rf.filter.data().is_some_and(|d| d.is_empty()))
        {
            self.stream = None;
            return Ok(None);
        }
        loop {
            let Some(stream) = self.stream.as_mut() else {
                return Ok(None);
            };
            match stream.next_block() {
                Ok(Some(block)) if block.rows() == 0 => continue,
                Ok(Some(incoming)) => {
                    let block = map_remote_block(schema, &self.plan, &incoming)?;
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
                    if !crate::transport::is_transport_error(&err)
                        || self.opener.on_node_error() == OnNodeError::Fail
                    {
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
 * Place columns of a remote columnar [`Block`] zero-copy into `schema` according to `plan`,
 * evaluate `plan.residual_prewhere` when present, and apply any Ready local `runtime_filters`.
 */
fn map_remote_block(
    schema: &Arc<BlockSchema>,
    plan: &RemoteScanPlan,
    incoming: &Block,
) -> Result<Block> {
    let mut block = if plan.select_dummy_one {
        Block::new(
            Arc::clone(schema),
            vec![None; schema.len()],
            incoming.rows(),
        )?
    } else {
        remap_block_to_table(schema, &plan.projected_columns, incoming)?
    };
    if let Some(ref prewhere) = plan.residual_prewhere {
        let mask = eval_block_prewhere(prewhere, &block)?;
        block = block.selected(mask.true_selection())?;
    }
    if !plan.runtime_filters.is_empty() && block.rows() > 0 {
        let total = block.rows();
        let mut sel = RowSelection::All;
        for rf in plan.runtime_filters.iter() {
            let Some(data) = rf.filter.data() else {
                continue;
            };
            if data.is_empty() {
                sel = RowSelection::range(0..0);
                break;
            }
            if let Ok(col) = block.column(rf.column) {
                sel = data.filter_column(col, sel);
                if sel.len(total) == 0 {
                    break;
                }
            }
        }
        if !matches!(sel, RowSelection::All) {
            block = block.selected(sel)?;
        }
    }
    Ok(block)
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
        let local = Box::new(MockLocalTable {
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
        let provider =
            ClusterTableProvider::new(Arc::clone(&opener) as _, "default".into(), vec![]);
        let wrapped = provider.wrap_table("default", &def, local).unwrap();

        let files: Arc<dyn coordinator_files::FileStore> = Arc::new(MemFiles::new());
        let ctx = ReadCtx::new(&files);
        let req = ScanRequest::default();

        let mut rows_first = Vec::new();
        let mut cur = wrapped.scan(ctx, &req).unwrap();
        while let Some(r) = cur.next_row().unwrap() {
            rows_first.push(r);
        }
        assert_eq!(rows_first.len(), 3);
        assert_eq!(opener.opens.load(Ordering::Relaxed), 2);

        // Second identical scan must serve remote blocks from statement memo cache.
        let mut rows_second = Vec::new();
        let mut cur2 = wrapped.scan(ctx, &req).unwrap();
        while let Some(r) = cur2.next_row().unwrap() {
            rows_second.push(r);
        }
        assert_eq!(rows_second.len(), 3);
        assert_eq!(opener.opens.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn distributed_table_applies_and_pushes_runtime_filters() {
        use coordinator_memory::MemoryTracker;
        use coordinator_storage::{
            DEFAULT_RUNTIME_FILTER_MAX_BYTES, RuntimeFilter, RuntimeFilterBinding,
            RuntimeFilterBuilder,
        };

        let def = sample_def();
        let memory = MemoryTracker::unlimited();

        // 1. SmallSet runtime filter pushes `IN (...)` into remote SQL and filters remote rows locally.
        let rf = Arc::new(RuntimeFilter::new(1, DataType::UInt64));
        let mut builder =
            RuntimeFilterBuilder::new(DataType::UInt64, DEFAULT_RUNTIME_FILTER_MAX_BYTES, &memory);
        builder.insert_u64(2);
        builder.insert_u64(99);
        assert!(builder.finish_into(&rf));

        let bindings = [RuntimeFilterBinding {
            column: 0,
            filter: Arc::clone(&rf),
        }];
        let req = ScanRequest {
            columns: Some(&[1]),
            runtime_filters: &bindings,
            ..ScanRequest::default()
        };
        let plan = compile_remote_scan("default", &def, &req);
        assert!(!plan.short_circuit_empty);
        assert!(
            plan.sql.contains("IN (2, 99)"),
            "unexpected SQL: {}",
            plan.sql
        );
        assert!(plan.projected_columns.contains(&0));
        assert!(plan.projected_columns.contains(&1));

        // Remote mock returns unfiltered rows (id=2 and id=3); local filter must drop id=3!
        let local = Box::new(MockLocalTable {
            def: def.clone(),
            rows: vec![],
        });
        let opener = Arc::new(MockOpener {
            shards: vec![Ok(Some(vec![
                vec![Value::UInt64(2), Value::Int64(20)],
                vec![Value::UInt64(3), Value::Int64(30)],
            ]))],
            on_error: OnNodeError::Fail,
            opens: AtomicUsize::new(0),
        });
        let provider =
            ClusterTableProvider::new(Arc::clone(&opener) as _, "default".into(), vec![]);
        let wrapped = provider.wrap_table("default", &def, local).unwrap();

        let files: Arc<dyn coordinator_files::FileStore> = Arc::new(MemFiles::new());
        let ctx = ReadCtx::new(&files);
        let mut rows = Vec::new();
        let mut cur = wrapped.scan(ctx, &req).unwrap();
        while let Some(r) = cur.next_row().unwrap() {
            rows.push(r);
        }
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Value::UInt64(2));

        // 2. Empty runtime filter short-circuits remote shard opens completely (0 RPCs).
        let empty_rf = Arc::new(RuntimeFilter::new(2, DataType::UInt64));
        let empty_b =
            RuntimeFilterBuilder::new(DataType::UInt64, DEFAULT_RUNTIME_FILTER_MAX_BYTES, &memory);
        assert!(empty_b.finish_into(&empty_rf));
        let empty_bindings = [RuntimeFilterBinding {
            column: 0,
            filter: empty_rf,
        }];
        let empty_req = ScanRequest {
            runtime_filters: &empty_bindings,
            ..ScanRequest::default()
        };
        let opener2 = Arc::new(MockOpener {
            shards: vec![Ok(Some(vec![vec![Value::UInt64(2), Value::Int64(20)]]))],
            on_error: OnNodeError::Fail,
            opens: AtomicUsize::new(0),
        });
        let provider2 =
            ClusterTableProvider::new(Arc::clone(&opener2) as _, "default".into(), vec![]);
        let wrapped2 = provider2
            .wrap_table(
                "default",
                &def,
                Box::new(MockLocalTable {
                    def: def.clone(),
                    rows: vec![],
                }),
            )
            .unwrap();
        let mut cur = wrapped2.scan(ctx, &empty_req).unwrap();
        assert!(cur.next_row().unwrap().is_none());
        assert_eq!(opener2.opens.load(Ordering::Relaxed), 0);
    }
}
