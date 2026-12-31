/*!
 * Streaming multi-shard block gatherer ([`GatherStream`]) and chunked block emitter
 * ([`ChunkedResultStream`]) for Level-1 scatter-merge and Level-1.5 MPP Shuffle queries.
 *
 * Eliminates coordinator-side `Vec<Row>` materialization:
 * - Unsorted queries stream blocks directly with zero-copy `Block::slice` / `Block::project`
 *   in O(1) coordinator memory and drop/abort all remote streams immediately on `LIMIT`.
 * - Sorted queries (`ORDER BY`) run a streaming k-way merge over already-sorted per-shard
 *   streams holding at most one active [`Block`] per shard (O(K) memory, zero full sort).
 */

use std::cmp::Ordering;
use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column};
use coordinator_types::{DataType, Error, ErrorCode, Result, Row, SortOrder};

use crate::exchange::ExchangeHub;
use crate::topology::{NodeEndpoint, OnNodeError};
use crate::transport::{LocalBlockStream, NodeTransport, RemoteResultStream, is_transport_error};

/** One coordinator-side sort specification for merging sorted worker outputs. */
#[derive(Debug, Clone)]
pub(crate) struct GatherSortKey {
    pub col_index: usize,
    pub order: SortOrder,
}

/** How the coordinator combines per-shard root-stage result streams. */
#[derive(Debug, Clone)]
pub(crate) struct GatherSpec {
    pub sort_keys: Vec<GatherSortKey>,
    pub hidden_sort_count: usize,
    pub offset: usize,
    pub limit: Option<usize>,
}

/** Target output batch size when assembling merged sorted blocks in k-way merge. */
const GATHER_BATCH_ROWS: usize = 8192;

/** Explicit lifecycle state of a [`GatherStream`]. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GatherState {
    /** Actively pulling and emitting columnar blocks from live shard streams. */
    Streaming,
    /** Reached clean EOF or `LIMIT`; all underlying shard streams have been dropped. */
    Exhausted,
    /** Terminated with an error; all underlying shard streams have been aborted. */
    Failed,
}

/**
 * RAII cleanup hook owned by a streaming MPP Shuffle [`GatherStream`].
 *
 * On normal completion (`clean = true`), removes `exchange_id` from the local
 * [`ExchangeHub`]. On early drop (client disconnect or `LIMIT` cutoff) or error
 * (`clean = false`), additionally broadcasts best-effort `REQUEST_SHUFFLE_ABORT` to all
 * remote workers so spill files and in-flight stages stop immediately.
 */
pub(crate) struct ShuffleStreamCleanup {
    exchange_hub: Arc<ExchangeHub>,
    exchange_id: u128,
    transport: Arc<dyn NodeTransport>,
    worker_endpoints: Vec<NodeEndpoint>,
    completed: bool,
}

impl ShuffleStreamCleanup {
    pub(crate) fn new(
        exchange_hub: Arc<ExchangeHub>,
        exchange_id: u128,
        transport: Arc<dyn NodeTransport>,
        worker_endpoints: Vec<NodeEndpoint>,
    ) -> Self {
        Self {
            exchange_hub,
            exchange_id,
            transport,
            worker_endpoints,
            completed: false,
        }
    }

    fn finish(&mut self, clean: bool, reason: &str) {
        if self.completed {
            return;
        }
        self.completed = true;
        if clean {
            self.exchange_hub.remove(self.exchange_id);
        } else {
            self.exchange_hub.abort(
                self.exchange_id,
                Error::new(ErrorCode::QueryWasCancelled, reason.to_owned()),
            );
            if !self.worker_endpoints.is_empty() {
                Arc::clone(&self.transport).shuffle_abort_many(
                    std::mem::take(&mut self.worker_endpoints),
                    self.exchange_id,
                    reason.to_owned(),
                );
            }
        }
    }
}

impl Drop for ShuffleStreamCleanup {
    fn drop(&mut self) {
        self.finish(false, "shuffle stream dropped before completion");
    }
}

type MidStreamErrorCallback = Box<dyn FnMut(&Error) + Send>;

/**
 * Adapter turning a `Box<dyn RemoteResultStream>` into a [`LocalBlockStream`] with
 * optional `on_node_error` handling and transport-failure reporting.
 */
pub(crate) struct RemoteStreamSource {
    stream: Box<dyn RemoteResultStream>,
    on_node_error: OnNodeError,
    on_mid_stream_error: Option<MidStreamErrorCallback>,
    done: bool,
}

impl RemoteStreamSource {
    pub(crate) fn new(
        stream: Box<dyn RemoteResultStream>,
        on_node_error: OnNodeError,
        on_mid_stream_error: Option<MidStreamErrorCallback>,
    ) -> Self {
        Self {
            stream,
            on_node_error,
            on_mid_stream_error,
            done: false,
        }
    }
}

impl LocalBlockStream for RemoteStreamSource {
    fn columns(&self) -> &[String] {
        self.stream.columns()
    }

    fn types(&self) -> &[DataType] {
        self.stream.types()
    }

    fn next_block(&mut self) -> Result<Option<Block>> {
        if self.done {
            return Ok(None);
        }
        match self.stream.next_block() {
            Ok(Some(block)) => Ok(Some(block)),
            Ok(None) => {
                self.done = true;
                Ok(None)
            }
            Err(err) => {
                self.done = true;
                if let Some(cb) = self.on_mid_stream_error.as_mut() {
                    cb(&err);
                }
                if self.on_node_error == OnNodeError::Skip && is_transport_error(&err) {
                    Ok(None)
                } else {
                    Err(err)
                }
            }
        }
    }
}

struct CursorSlot {
    block: Block,
    row: usize,
}

enum GatherMode<'a> {
    /** Pass-through O(1)-memory streaming across unsorted shard streams. */
    Unsorted {
        sources: Vec<Option<Box<dyn LocalBlockStream + 'a>>>,
        current_idx: usize,
    },
    /** Streaming k-way merge over K already-sorted shard streams (O(K) memory). */
    Sorted {
        sources: Vec<Option<Box<dyn LocalBlockStream + 'a>>>,
        slots: Vec<Option<CursorSlot>>,
        heap: Vec<usize>,
        initialized: bool,
    },
}

/**
 * Streaming columnar multi-shard gatherer supporting both unsorted passthrough and sorted
 * k-way merge with `OFFSET`, `LIMIT`, hidden sort-key stripping, and early cancellation.
 */
pub(crate) struct GatherStream<'a> {
    state: GatherState,
    visible_columns: Vec<String>,
    visible_types: Vec<DataType>,
    visible_schema: Arc<BlockSchema>,
    full_types: Vec<DataType>,
    spec: GatherSpec,
    remaining_offset: usize,
    remaining_limit: Option<usize>,
    mode: GatherMode<'a>,
    cleanup: Option<ShuffleStreamCleanup>,
}

impl<'a> GatherStream<'a> {
    /**
     * Build a streaming [`GatherStream`] over `sources` using `columns`/`types` (which
     * include any trailing `spec.hidden_sort_count` sort keys).
     */
    pub(crate) fn new(
        columns: Vec<String>,
        types: Vec<DataType>,
        sources: Vec<Box<dyn LocalBlockStream + 'a>>,
        spec: GatherSpec,
        cleanup: Option<ShuffleStreamCleanup>,
    ) -> Self {
        let total_cols = columns.len().min(types.len());
        let visible_cols = total_cols.saturating_sub(spec.hidden_sort_count);
        let visible_columns = columns[..visible_cols].to_vec();
        let visible_types = types[..visible_cols].to_vec();
        let visible_schema = Arc::new(BlockSchema::new(visible_types.clone()));
        let remaining_offset = spec.offset;
        let remaining_limit = spec.limit;

        let mode = if spec.sort_keys.is_empty() {
            GatherMode::Unsorted {
                sources: sources.into_iter().map(Some).collect(),
                current_idx: 0,
            }
        } else {
            let count = sources.len();
            GatherMode::Sorted {
                sources: sources.into_iter().map(Some).collect(),
                slots: (0..count).map(|_| None).collect(),
                heap: Vec::with_capacity(count),
                initialized: false,
            }
        };

        let mut stream = Self {
            state: GatherState::Streaming,
            visible_columns,
            visible_types,
            visible_schema,
            full_types: types,
            spec,
            remaining_offset,
            remaining_limit,
            mode,
            cleanup,
        };

        if stream.remaining_limit == Some(0) {
            stream.terminate(GatherState::Exhausted, false, "LIMIT 0 reached");
        }
        stream
    }

    /** Current lifecycle state (primarily for diagnostics and tests). */
    #[cfg(test)]
    pub(crate) fn state(&self) -> GatherState {
        self.state
    }

    fn drop_sources(&mut self) {
        match &mut self.mode {
            GatherMode::Unsorted { sources, .. } => sources.clear(),
            GatherMode::Sorted {
                sources,
                slots,
                heap,
                ..
            } => {
                sources.clear();
                slots.clear();
                heap.clear();
            }
        }
    }

    fn terminate(&mut self, next_state: GatherState, clean_eof: bool, reason: &str) {
        self.state = next_state;
        self.drop_sources();
        if let Some(cleanup) = self.cleanup.as_mut() {
            cleanup.finish(clean_eof, reason);
        }
    }

    fn validate_block(&self, block: &Block) -> Result<()> {
        if block.columns().len() != self.full_types.len()
            || block.schema().types() != self.full_types.as_slice()
        {
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!(
                    "shard stream schema mismatch: expected {} columns ({:?}), got {} ({:?})",
                    self.full_types.len(),
                    self.full_types,
                    block.columns().len(),
                    block.schema().types()
                ),
            ));
        }
        Ok(())
    }

    fn strip_hidden_columns(&self, block: Block) -> Result<Block> {
        self.validate_block(&block)?;
        if self.spec.hidden_sort_count == 0 {
            return Ok(block);
        }
        let keep = self.visible_types.len();
        if block.columns().len() < keep {
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!(
                    "shard stream block has {} columns, fewer than {} visible columns",
                    block.columns().len(),
                    keep
                ),
            ));
        }
        let cols: Vec<Option<Column>> = block.columns()[..keep].to_vec();
        block.project(Arc::clone(&self.visible_schema), cols)
    }

    fn next_unsorted(&mut self) -> Result<Option<Block>> {
        loop {
            if self.remaining_limit == Some(0) {
                self.terminate(GatherState::Exhausted, false, "LIMIT reached");
                return Ok(None);
            }
            let next_res = match &mut self.mode {
                GatherMode::Unsorted {
                    sources,
                    current_idx,
                } => {
                    if *current_idx >= sources.len() {
                        None
                    } else if let Some(stream) = sources[*current_idx].as_mut() {
                        match stream.next_block() {
                            Ok(Some(block)) => Some(Ok(block)),
                            Ok(None) => {
                                // Drop the finished stream immediately to free its channel/connection.
                                sources[*current_idx] = None;
                                *current_idx += 1;
                                continue;
                            }
                            Err(err) => Some(Err(err)),
                        }
                    } else {
                        *current_idx += 1;
                        continue;
                    }
                }
                GatherMode::Sorted { .. } => unreachable!(),
            };

            let Some(res) = next_res else {
                self.terminate(GatherState::Exhausted, true, "completed");
                return Ok(None);
            };
            let mut block = match res {
                Ok(b) => b,
                Err(err) => {
                    self.terminate(GatherState::Failed, false, err.message());
                    return Err(err);
                }
            };
            if block.rows() == 0 {
                continue;
            }
            // Validate schema before OFFSET/LIMIT skipping so mismatched shard blocks
            // never silently satisfy OFFSET (matching sorted mode's `pull_non_empty`).
            self.validate_block(&block)?;
            if self.remaining_offset > 0 {
                if block.rows() <= self.remaining_offset {
                    self.remaining_offset -= block.rows();
                    continue;
                }
                let start = self.remaining_offset;
                self.remaining_offset = 0;
                block = block.slice(start..block.rows())?;
            }
            let hit_limit = if let Some(rem) = self.remaining_limit {
                if block.rows() >= rem {
                    if block.rows() > rem {
                        block = block.slice(0..rem)?;
                    }
                    self.remaining_limit = Some(0);
                    true
                } else {
                    self.remaining_limit = Some(rem - block.rows());
                    false
                }
            } else {
                false
            };

            let out = self.strip_hidden_columns(block)?;
            if hit_limit {
                // Cancel remaining shards immediately now that all needed rows are produced.
                self.terminate(GatherState::Exhausted, false, "LIMIT reached");
            }
            return Ok(Some(out));
        }
    }

    fn pull_non_empty(
        source: &mut Option<Box<dyn LocalBlockStream + 'a>>,
        full_types: &[DataType],
    ) -> Result<Option<Block>> {
        let Some(stream) = source.as_mut() else {
            return Ok(None);
        };
        loop {
            match stream.next_block()? {
                Some(block) if block.rows() == 0 => continue,
                Some(block) => {
                    if block.columns().len() != full_types.len()
                        || block.schema().types() != full_types
                    {
                        return Err(Error::new(
                            ErrorCode::ProtocolError,
                            format!(
                                "shard stream schema mismatch: expected {} columns ({:?}), got {} ({:?})",
                                full_types.len(),
                                full_types,
                                block.columns().len(),
                                block.schema().types()
                            ),
                        ));
                    }
                    return Ok(Some(block));
                }
                None => {
                    *source = None;
                    return Ok(None);
                }
            }
        }
    }

    fn next_sorted(&mut self) -> Result<Option<Block>> {
        if self.remaining_limit == Some(0) {
            self.terminate(GatherState::Exhausted, false, "LIMIT reached");
            return Ok(None);
        }

        let visible_cols = self.visible_types.len();
        let target_rows = self
            .remaining_limit
            .map_or(GATHER_BATCH_ROWS, |rem| rem.min(GATHER_BATCH_ROWS));
        let mut out_rows: Vec<Row> = Vec::with_capacity(target_rows.min(1024));

        let res: Result<bool> = (|| {
            let GatherMode::Sorted {
                sources,
                slots,
                heap,
                initialized,
            } = &mut self.mode
            else {
                unreachable!()
            };

            if !*initialized {
                *initialized = true;
                for i in 0..sources.len() {
                    if let Some(block) = Self::pull_non_empty(&mut sources[i], &self.full_types)? {
                        slots[i] = Some(CursorSlot { block, row: 0 });
                        heap_push(heap, i, slots, &self.spec.sort_keys, &self.full_types)?;
                    }
                }
            }

            let mut hit_limit = false;
            while !heap.is_empty() && out_rows.len() < target_rows {
                let min_src = heap[0];
                let slot = slots[min_src]
                    .as_ref()
                    .expect("heap index always refers to populated slot");

                if self.remaining_offset > 0 {
                    self.remaining_offset -= 1;
                } else {
                    let mut row = Vec::with_capacity(visible_cols);
                    for col_idx in 0..visible_cols {
                        row.push(slot.block.value(col_idx, slot.row)?);
                    }
                    out_rows.push(row);
                    if let Some(rem) = self.remaining_limit.as_mut() {
                        *rem -= 1;
                        if *rem == 0 {
                            hit_limit = true;
                        }
                    }
                }

                if hit_limit {
                    break;
                }

                // Advance the winning source cursor; refill next block only when exhausted.
                let next_row = slot.row + 1;
                let block_rows = slot.block.rows();
                if next_row < block_rows {
                    if let Some(active) = slots[min_src].as_mut() {
                        active.row = next_row;
                    }
                    heap_sift_down(heap, 0, slots, &self.spec.sort_keys, &self.full_types)?;
                } else if let Some(next_block) =
                    Self::pull_non_empty(&mut sources[min_src], &self.full_types)?
                {
                    slots[min_src] = Some(CursorSlot {
                        block: next_block,
                        row: 0,
                    });
                    heap_sift_down(heap, 0, slots, &self.spec.sort_keys, &self.full_types)?;
                } else {
                    slots[min_src] = None;
                    heap_pop_root(heap, slots, &self.spec.sort_keys, &self.full_types)?;
                }
            }

            Ok(hit_limit)
        })();

        let hit_limit = match res {
            Ok(v) => v,
            Err(err) => {
                self.terminate(GatherState::Failed, false, err.message());
                return Err(err);
            }
        };

        if out_rows.is_empty() {
            self.terminate(GatherState::Exhausted, true, "completed");
            return Ok(None);
        }

        let block = Block::from_rows(Arc::clone(&self.visible_schema), out_rows)?;
        if hit_limit {
            self.terminate(GatherState::Exhausted, false, "LIMIT reached");
        }
        Ok(Some(block))
    }
}

impl LocalBlockStream for GatherStream<'_> {
    fn columns(&self) -> &[String] {
        &self.visible_columns
    }

    fn types(&self) -> &[DataType] {
        &self.visible_types
    }

    fn next_block(&mut self) -> Result<Option<Block>> {
        if self.state != GatherState::Streaming {
            return Ok(None);
        }
        let res = match &self.mode {
            GatherMode::Unsorted { .. } => self.next_unsorted(),
            GatherMode::Sorted { .. } => self.next_sorted(),
        };
        if let Err(err) = &res
            && self.state == GatherState::Streaming
        {
            self.terminate(GatherState::Failed, false, err.message());
        }
        res
    }
}

/** Compare two `(slot_a, slot_b)` cursor positions according to `sort_keys`. */
fn compare_slots(
    a: &CursorSlot,
    b: &CursorSlot,
    sort_keys: &[GatherSortKey],
    types: &[DataType],
) -> Result<Ordering> {
    for key in sort_keys {
        let col_idx = key.col_index;
        let ty = types.get(col_idx).ok_or_else(|| {
            Error::new(
                ErrorCode::ProtocolError,
                format!(
                    "gather sort key column index {col_idx} out of bounds for {} columns",
                    types.len()
                ),
            )
        })?;
        let ord = compare_column_cell(
            a.block.column(col_idx)?,
            a.row,
            b.block.column(col_idx)?,
            b.row,
            ty,
            key.order,
        )?;
        if ord != Ordering::Equal {
            return Ok(ord);
        }
    }
    Ok(Ordering::Equal)
}

/** Fast typed cell comparison avoiding `Value` allocation for hot primitive/string types. */
fn compare_column_cell(
    col_a: &Column,
    row_a: usize,
    col_b: &Column,
    row_b: usize,
    ty: &DataType,
    order: SortOrder,
) -> Result<Ordering> {
    let null_a = col_a.is_null(row_a);
    let null_b = col_b.is_null(row_b);
    if null_a || null_b {
        return Ok(match (null_a, null_b) {
            (true, true) => Ordering::Equal,
            (true, false) => {
                if order.nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (false, true) => {
                if order.nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (false, false) => unreachable!(),
        });
    }

    let base_ty = match ty {
        DataType::Nullable(inner) | DataType::LowCardinality(inner) => inner.as_ref(),
        other => other,
    };
    let fast_ord = match base_ty {
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => col_a
            .as_i64(row_a)
            .zip(col_b.as_i64(row_b))
            .map(|(x, y)| x.cmp(&y)),
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => col_a
            .as_u64(row_a)
            .zip(col_b.as_u64(row_b))
            .map(|(x, y)| x.cmp(&y)),
        DataType::Float32 | DataType::Float64 => {
            if let Some((x, y)) = col_a.as_f64(row_a).zip(col_b.as_f64(row_b)) {
                // Match `SortOrder::compare`: NaN obeys `nulls_first` regardless of DESC, and
                // `-0.0 == +0.0` so secondary sort keys break ties identically across shards.
                return Ok(match (x.is_nan(), y.is_nan()) {
                    (true, true) => Ordering::Equal,
                    (true, false) => {
                        if order.nulls_first {
                            Ordering::Less
                        } else {
                            Ordering::Greater
                        }
                    }
                    (false, true) => {
                        if order.nulls_first {
                            Ordering::Greater
                        } else {
                            Ordering::Less
                        }
                    }
                    (false, false) => {
                        let ord = x.partial_cmp(&y).unwrap_or(Ordering::Equal);
                        if order.descending { ord.reverse() } else { ord }
                    }
                });
            }
            None
        }
        DataType::String if order.collation == coordinator_types::Collation::Binary => col_a
            .as_bytes(row_a)
            .zip(col_b.as_bytes(row_b))
            .map(|(x, y)| x.cmp(y)),
        _ => None,
    };
    if let Some(ord) = fast_ord {
        return Ok(if order.descending { ord.reverse() } else { ord });
    }

    let va = col_a.value(row_a)?;
    let vb = col_b.value(row_b)?;
    Ok(order.compare(ty, &va, &vb))
}

fn heap_push(
    heap: &mut Vec<usize>,
    src_idx: usize,
    slots: &[Option<CursorSlot>],
    sort_keys: &[GatherSortKey],
    types: &[DataType],
) -> Result<()> {
    heap.push(src_idx);
    let mut pos = heap.len() - 1;
    while pos > 0 {
        let parent = (pos - 1) / 2;
        let a = slots[heap[pos]].as_ref().expect("populated");
        let b = slots[heap[parent]].as_ref().expect("populated");
        if compare_slots(a, b, sort_keys, types)? == Ordering::Less {
            heap.swap(pos, parent);
            pos = parent;
        } else {
            break;
        }
    }
    Ok(())
}

fn heap_sift_down(
    heap: &mut [usize],
    mut pos: usize,
    slots: &[Option<CursorSlot>],
    sort_keys: &[GatherSortKey],
    types: &[DataType],
) -> Result<()> {
    let len = heap.len();
    loop {
        let left = 2 * pos + 1;
        if left >= len {
            break;
        }
        let right = left + 1;
        let mut smallest = left;
        if right < len {
            let sl = slots[heap[left]].as_ref().expect("populated");
            let sr = slots[heap[right]].as_ref().expect("populated");
            if compare_slots(sr, sl, sort_keys, types)? == Ordering::Less {
                smallest = right;
            }
        }
        let sp = slots[heap[pos]].as_ref().expect("populated");
        let ss = slots[heap[smallest]].as_ref().expect("populated");
        if compare_slots(ss, sp, sort_keys, types)? == Ordering::Less {
            heap.swap(pos, smallest);
            pos = smallest;
        } else {
            break;
        }
    }
    Ok(())
}

fn heap_pop_root(
    heap: &mut Vec<usize>,
    slots: &[Option<CursorSlot>],
    sort_keys: &[GatherSortKey],
    types: &[DataType],
) -> Result<()> {
    if heap.len() <= 1 {
        heap.clear();
        return Ok(());
    }
    let last = heap.pop().expect("non-empty");
    heap[0] = last;
    heap_sift_down(heap, 0, slots, sort_keys, types)
}

/**
 * Streaming block emitter backed by a materialized [`QueryResult`] chunked into bounded
 * [`Block`] batches (used for metadata/DDL responses and small aggregated results).
 */
pub(crate) struct ChunkedResultStream {
    columns: Vec<String>,
    types: Vec<DataType>,
    schema: Arc<BlockSchema>,
    rows: std::vec::IntoIter<Row>,
}

impl ChunkedResultStream {
    pub(crate) fn new(result: coordinator_types::QueryResult) -> Self {
        let schema = Arc::new(BlockSchema::new(result.types.clone()));
        Self {
            columns: result.columns,
            types: result.types,
            schema,
            rows: result.rows.into_iter(),
        }
    }
}

impl LocalBlockStream for ChunkedResultStream {
    fn columns(&self) -> &[String] {
        &self.columns
    }

    fn types(&self) -> &[DataType] {
        &self.types
    }

    fn next_block(&mut self) -> Result<Option<Block>> {
        let mut batch = Vec::with_capacity(GATHER_BATCH_ROWS.min(self.rows.len()));
        for _ in 0..GATHER_BATCH_ROWS {
            match self.rows.next() {
                Some(row) => batch.push(row),
                None => break,
            }
        }
        if batch.is_empty() {
            return Ok(None);
        }
        Ok(Some(Block::from_rows(Arc::clone(&self.schema), batch)?))
    }
}

#[cfg(test)]
mod tests {
    use super::GatherSortKey;
    use super::*;
    use crate::topology::{NodeAuth, NodeTls};
    use crate::transport::{NodeStatusInfo, RemoteInsertStream, collect_local_stream};
    use coordinator_sql::Setting;
    use coordinator_types::{Collation, ErrorCode, QueryResult, Value};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};
    use std::time::Duration;

    struct CountingStream {
        columns: Vec<String>,
        types: Vec<DataType>,
        blocks: std::collections::VecDeque<Block>,
        pulls: Arc<AtomicUsize>,
    }

    impl CountingStream {
        fn new(
            columns: Vec<&str>,
            types: Vec<DataType>,
            batches: Vec<Vec<Row>>,
            pulls: Arc<AtomicUsize>,
        ) -> Self {
            let schema = Arc::new(BlockSchema::new(types.clone()));
            let blocks = batches
                .into_iter()
                .map(|rows| Block::from_rows(Arc::clone(&schema), rows).unwrap())
                .collect();
            Self {
                columns: columns.into_iter().map(str::to_owned).collect(),
                types,
                blocks,
                pulls,
            }
        }
    }

    impl LocalBlockStream for CountingStream {
        fn columns(&self) -> &[String] {
            &self.columns
        }

        fn types(&self) -> &[DataType] {
            &self.types
        }

        fn next_block(&mut self) -> Result<Option<Block>> {
            self.pulls.fetch_add(1, AtomicOrdering::SeqCst);
            Ok(self.blocks.pop_front())
        }
    }

    struct AbortRecordingTransport {
        aborted: Arc<AtomicBool>,
    }

    impl NodeTransport for AbortRecordingTransport {
        fn probe_status(&self, _endpoint: &NodeEndpoint) -> Result<NodeStatusInfo> {
            Err(Error::new(ErrorCode::UnsupportedFeature, "unused"))
        }

        fn query(
            &self,
            _endpoint: &NodeEndpoint,
            _current_db: &str,
            _sql: &str,
            _settings: &[Setting],
        ) -> Result<QueryResult> {
            Err(Error::new(ErrorCode::UnsupportedFeature, "unused"))
        }

        fn begin_insert(
            &self,
            _endpoint: &NodeEndpoint,
            _current_db: &str,
            _prefix: &str,
            _format: &str,
            _settings: &[Setting],
        ) -> Result<Box<dyn RemoteInsertStream>> {
            Err(Error::new(ErrorCode::UnsupportedFeature, "unused"))
        }

        fn shuffle_abort(&self, _endpoint: &NodeEndpoint, _id: u128, _reason: &str) -> Result<()> {
            self.aborted.store(true, AtomicOrdering::SeqCst);
            Ok(())
        }
    }

    #[test]
    fn gather_unsorted_streams_with_offset_limit_and_early_drop() {
        let pulls_s1 = Arc::new(AtomicUsize::new(0));
        let pulls_s2 = Arc::new(AtomicUsize::new(0));
        let types = vec![DataType::Int64, DataType::Int64];

        let s1 = CountingStream::new(
            vec!["id", "__sort"],
            types.clone(),
            vec![
                vec![
                    vec![Value::Int64(1), Value::Int64(10)],
                    vec![Value::Int64(2), Value::Int64(20)],
                ],
                vec![
                    vec![Value::Int64(3), Value::Int64(30)],
                    vec![Value::Int64(4), Value::Int64(40)],
                ],
            ],
            Arc::clone(&pulls_s1),
        );
        let s2 = CountingStream::new(
            vec!["id", "__sort"],
            types.clone(),
            vec![vec![
                vec![Value::Int64(5), Value::Int64(50)],
                vec![Value::Int64(6), Value::Int64(60)],
            ]],
            Arc::clone(&pulls_s2),
        );

        let mut gather = GatherStream::new(
            vec!["id".into(), "__sort".into()],
            types,
            vec![Box::new(s1), Box::new(s2)],
            GatherSpec {
                sort_keys: Vec::new(),
                hidden_sort_count: 1,
                offset: 1,
                limit: Some(2),
            },
            None,
        );
        assert_eq!(gather.columns(), &["id"]);
        assert_eq!(gather.types(), &[DataType::Int64]);

        let mut rows = Vec::new();
        while let Some(block) = gather.next_block().unwrap() {
            rows.extend(block.to_rows().unwrap());
        }
        assert_eq!(gather.state(), GatherState::Exhausted);
        assert_eq!(rows, vec![vec![Value::Int64(2)], vec![Value::Int64(3)]]);
        // Second shard stream was never pulled because LIMIT 2 was satisfied by shard 1.
        assert_eq!(pulls_s2.load(AtomicOrdering::SeqCst), 0);
    }

    #[test]
    fn gather_sorted_kway_merge_matches_global_sort() {
        let types = vec![
            DataType::String,
            DataType::Int64.make_nullable(),
            DataType::Int64,
        ];
        // Three pre-sorted shard streams (by col 1 DESC NULLS FIRST, col 2 ASC).
        let s1 = CountingStream::new(
            vec!["name", "score", "__tie"],
            types.clone(),
            vec![
                vec![
                    vec![Value::string("n1"), Value::Null, Value::Int64(1)],
                    vec![Value::string("a"), Value::Int64(30), Value::Int64(2)],
                ],
                vec![vec![Value::string("c"), Value::Int64(10), Value::Int64(5)]],
            ],
            Arc::new(AtomicUsize::new(0)),
        );
        let s2 = CountingStream::new(
            vec!["name", "score", "__tie"],
            types.clone(),
            vec![vec![
                vec![Value::string("b"), Value::Int64(30), Value::Int64(1)],
                vec![Value::string("d"), Value::Int64(20), Value::Int64(4)],
            ]],
            Arc::new(AtomicUsize::new(0)),
        );
        let s3 = CountingStream::new(
            vec!["name", "score", "__tie"],
            types.clone(),
            vec![vec![
                vec![Value::string("n2"), Value::Null, Value::Int64(0)],
                vec![Value::string("e"), Value::Int64(20), Value::Int64(3)],
            ]],
            Arc::new(AtomicUsize::new(0)),
        );

        let gather = GatherStream::new(
            vec!["name".into(), "score".into(), "__tie".into()],
            types,
            vec![Box::new(s1), Box::new(s2), Box::new(s3)],
            GatherSpec {
                sort_keys: vec![
                    GatherSortKey {
                        col_index: 1,
                        order: SortOrder {
                            descending: true,
                            nulls_first: true,
                            collation: Collation::Binary,
                        },
                    },
                    GatherSortKey {
                        col_index: 2,
                        order: SortOrder {
                            descending: false,
                            nulls_first: false,
                            collation: Collation::Binary,
                        },
                    },
                ],
                hidden_sort_count: 1,
                offset: 1,
                limit: Some(4),
            },
            None,
        );
        let res = collect_local_stream(Box::new(gather)).unwrap();
        assert_eq!(res.columns, vec!["name", "score"]);
        // Full sorted order: (n2, NULL, 0), (n1, NULL, 1), (b, 30, 1), (a, 30, 2), (e, 20, 3), (d, 20, 4), (c, 10, 5)
        // After OFFSET 1 LIMIT 4: n1, b, a, e.
        assert_eq!(
            res.rows,
            vec![
                vec![Value::string("n1"), Value::Null],
                vec![Value::string("b"), Value::Int64(30)],
                vec![Value::string("a"), Value::Int64(30)],
                vec![Value::string("e"), Value::Int64(20)],
            ]
        );
    }

    #[test]
    fn gather_shuffle_cleanup_aborts_on_early_drop_and_removes_on_eof() {
        let hub = Arc::new(ExchangeHub::new());
        let aborted = Arc::new(AtomicBool::new(false));
        let transport: Arc<dyn NodeTransport> = Arc::new(AbortRecordingTransport {
            aborted: Arc::clone(&aborted),
        });
        let worker = NodeEndpoint {
            id: "w1".into(),
            address: "127.0.0.1:9999".into(),
            auth: NodeAuth::Anonymous,
            tls: NodeTls::default(),
            weight: 1,
            max_disk_usage_percent: 80,
            timeout_ms: 1000,
        };

        // Case 1: Early drop triggers shuffle_abort and removes exchange from hub.
        hub.prepare(
            101,
            &[crate::transport::ShuffleInputSpec {
                input_idx: 0,
                expected_senders: 1,
                types: vec![DataType::Int64],
            }],
            64 * 1024,
            Duration::from_secs(10),
        )
        .unwrap();
        {
            let cleanup = ShuffleStreamCleanup::new(
                Arc::clone(&hub),
                101,
                Arc::clone(&transport),
                vec![worker.clone()],
            );
            let s = CountingStream::new(
                vec!["x"],
                vec![DataType::Int64],
                vec![vec![vec![Value::Int64(1)], vec![Value::Int64(2)]]],
                Arc::new(AtomicUsize::new(0)),
            );
            let _gather = GatherStream::new(
                vec!["x".into()],
                vec![DataType::Int64],
                vec![Box::new(s)],
                GatherSpec {
                    sort_keys: Vec::new(),
                    hidden_sort_count: 0,
                    offset: 0,
                    limit: None,
                },
                Some(cleanup),
            );
        }
        assert!(aborted.load(AtomicOrdering::SeqCst));
        assert!(hub.inbox(101, 0).is_err());

        // Case 2: Clean EOF removes exchange from hub WITHOUT sending abort.
        aborted.store(false, AtomicOrdering::SeqCst);
        hub.prepare(
            102,
            &[crate::transport::ShuffleInputSpec {
                input_idx: 0,
                expected_senders: 1,
                types: vec![DataType::Int64],
            }],
            64 * 1024,
            Duration::from_secs(10),
        )
        .unwrap();
        let cleanup =
            ShuffleStreamCleanup::new(Arc::clone(&hub), 102, Arc::clone(&transport), vec![worker]);
        let s = CountingStream::new(
            vec!["x"],
            vec![DataType::Int64],
            vec![vec![vec![Value::Int64(42)]]],
            Arc::new(AtomicUsize::new(0)),
        );
        let gather = GatherStream::new(
            vec!["x".into()],
            vec![DataType::Int64],
            vec![Box::new(s)],
            GatherSpec {
                sort_keys: Vec::new(),
                hidden_sort_count: 0,
                offset: 0,
                limit: None,
            },
            Some(cleanup),
        );
        let res = collect_local_stream(Box::new(gather)).unwrap();
        assert_eq!(res.rows, vec![vec![Value::Int64(42)]]);
        assert!(!aborted.load(AtomicOrdering::SeqCst));
        assert!(hub.inbox(102, 0).is_err());
    }

    #[test]
    fn gather_unsorted_validates_schema_before_offset_and_fails_cleanly() {
        let hub = Arc::new(ExchangeHub::new());
        let aborted = Arc::new(AtomicBool::new(false));
        let transport: Arc<dyn NodeTransport> = Arc::new(AbortRecordingTransport {
            aborted: Arc::clone(&aborted),
        });
        let worker = NodeEndpoint {
            id: "w1".into(),
            address: "127.0.0.1:9999".into(),
            auth: NodeAuth::Anonymous,
            tls: NodeTls::default(),
            weight: 1,
            max_disk_usage_percent: 80,
            timeout_ms: 1000,
        };
        hub.prepare(
            103,
            &[crate::transport::ShuffleInputSpec {
                input_idx: 0,
                expected_senders: 1,
                types: vec![DataType::Int64],
            }],
            64 * 1024,
            Duration::from_secs(10),
        )
        .unwrap();
        let cleanup =
            ShuffleStreamCleanup::new(Arc::clone(&hub), 103, Arc::clone(&transport), vec![worker]);

        let pulls_s2 = Arc::new(AtomicUsize::new(0));
        // Shard 1 emits a schema-mismatched block whose row count is smaller than OFFSET.
        let bad_s1 = CountingStream::new(
            vec!["x"],
            vec![DataType::String],
            vec![vec![vec![Value::string("bad")], vec![Value::string("row")]]],
            Arc::new(AtomicUsize::new(0)),
        );
        let good_s2 = CountingStream::new(
            vec!["x"],
            vec![DataType::Int64],
            vec![vec![vec![Value::Int64(1)]]],
            Arc::clone(&pulls_s2),
        );

        let mut gather = GatherStream::new(
            vec!["x".into()],
            vec![DataType::Int64],
            vec![Box::new(bad_s1), Box::new(good_s2)],
            GatherSpec {
                sort_keys: Vec::new(),
                hidden_sort_count: 0,
                offset: 5,
                limit: None,
            },
            Some(cleanup),
        );

        let err = gather.next_block().unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ProtocolError);
        assert_eq!(gather.state(), GatherState::Failed);
        assert!(aborted.load(AtomicOrdering::SeqCst));
        assert!(hub.inbox(103, 0).is_err());
        assert!(gather.next_block().unwrap().is_none());
        assert_eq!(pulls_s2.load(AtomicOrdering::SeqCst), 0);
    }
}
