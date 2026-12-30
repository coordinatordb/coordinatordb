/*!
 * In-process shuffle inbox hub ([`ExchangeHub`]) and [`ExchangeSource`] adapter
 * ([`HubExchangeSource`]) powering distributed multi-stage DAG execution.
 *
 * Each active exchange input transitions through an explicit state machine
 * (`Prepared -> Receiving -> Completed | Aborted`), bounds RAM with per-input byte limits,
 * and spills overflow compressed wire blocks directly to a RAII-cleaned temporary file so
 * p2p scatter producers never deadlock waiting on consumers.
 */

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

use coordinator_columns::{
    Block, BlockSchema, Column, WireCompression, decode_block_wire, encode_block_wire,
};
use coordinator_memory::MemoryTracker;
use coordinator_storage::{ExchangeSource, ScanCursor};
use coordinator_types::{Error, ErrorCode, Result, Row, Value};

use crate::transport::ShuffleInputSpec;

static NEXT_SPILL_SEQ: AtomicU64 = AtomicU64::new(1);

/** Explicit lifecycle state of one prepared shuffle input inbox. */
#[derive(Debug, Clone)]
pub enum ExchangeState {
    /** Registered by `REQUEST_SHUFFLE_PREPARE`; awaiting first block or EOF. */
    Prepared,
    /** Actively receiving blocks from one or more shard producers. */
    Receiving,
    /** All `expected_senders` have reported EOF; no more blocks will arrive. */
    Completed,
    /** Aborted due to peer failure, cancellation, or expiration timeout. */
    Aborted(Error),
}

enum InboxItem {
    /** Already-materialized local block (zero serialization on local-to-local transfer). */
    Local(Block),
    /** Compressed columnar wire payload (`encode_block_wire`) decoded lazily by the consumer. */
    Wire(Vec<u8>),
}

impl InboxItem {
    fn byte_size(&self) -> u64 {
        match self {
            Self::Local(b) => b.allocated_bytes().max(64),
            Self::Wire(v) => v.len() as u64,
        }
    }
}

/** RAII temporary file storing spilled compressed wire frames (`u32 len + payload`). */
struct SpillFile {
    path: PathBuf,
    file: File,
    write_pos: u64,
    read_pos: u64,
    spilled_frames: usize,
}

impl SpillFile {
    fn create(exchange_id: u128, input_idx: u16) -> Result<Self> {
        let seq = NEXT_SPILL_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "cdb-shuffle-{}-{exchange_id:032x}-{input_idx}-{seq}.spill",
            std::process::id()
        ));
        let mut opts = OpenOptions::new();
        opts.read(true).write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let file = opts.open(&path).map_err(|e| {
            Error::new(
                ErrorCode::IoError,
                format!(
                    "failed to create shuffle spill file {}: {e}",
                    path.display()
                ),
            )
        })?;
        Ok(Self {
            path,
            file,
            write_pos: 0,
            read_pos: 0,
            spilled_frames: 0,
        })
    }

    fn append_wire(&mut self, wire_bytes: &[u8]) -> Result<()> {
        let len = u32::try_from(wire_bytes.len()).map_err(|_| {
            Error::new(
                ErrorCode::ResponseTooLarge,
                "spilled shuffle block exceeds 4 GiB frame limit",
            )
        })?;
        self.file
            .seek(SeekFrom::Start(self.write_pos))
            .map_err(|e| Error::new(ErrorCode::IoError, format!("spill seek write: {e}")))?;
        self.file
            .write_all(&len.to_le_bytes())
            .and_then(|()| self.file.write_all(wire_bytes))
            .map_err(|e| Error::new(ErrorCode::IoError, format!("spill write: {e}")))?;
        self.write_pos = self.write_pos.saturating_add(4 + wire_bytes.len() as u64);
        self.spilled_frames += 1;
        Ok(())
    }

    fn pop_wire(&mut self) -> Result<Option<Vec<u8>>> {
        if self.spilled_frames == 0 || self.read_pos >= self.write_pos {
            return Ok(None);
        }
        self.file
            .seek(SeekFrom::Start(self.read_pos))
            .map_err(|e| Error::new(ErrorCode::IoError, format!("spill seek read: {e}")))?;
        let mut len_buf = [0u8; 4];
        self.file
            .read_exact(&mut len_buf)
            .map_err(|e| Error::new(ErrorCode::IoError, format!("spill read len: {e}")))?;
        let len = u32::from_le_bytes(len_buf) as usize;
        let mut payload = vec![0u8; len];
        self.file
            .read_exact(&mut payload)
            .map_err(|e| Error::new(ErrorCode::IoError, format!("spill read payload: {e}")))?;
        self.read_pos = self.read_pos.saturating_add(4 + len as u64);
        self.spilled_frames -= 1;
        Ok(Some(payload))
    }
}

impl Drop for SpillFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

struct InboxInner {
    state: ExchangeState,
    expected_senders: usize,
    eof_senders: HashSet<String>,
    queue: VecDeque<InboxItem>,
    buffered_bytes: u64,
    total_wire_bytes: u64,
    buffer_limit: u64,
    spill: Option<SpillFile>,
    deadline: Option<Instant>,
    timeout: Duration,
}

/** Thread-safe bounded-RAM + spill-to-disk queue for one `(exchange_id, input_idx)` stream. */
pub struct ExchangeInbox {
    exchange_id: u128,
    input_idx: u16,
    schema: Arc<BlockSchema>,
    inner: Mutex<InboxInner>,
    ready: Condvar,
}

impl ExchangeInbox {
    fn new(
        exchange_id: u128,
        spec: &ShuffleInputSpec,
        buffer_limit: u64,
        timeout: Duration,
    ) -> Self {
        let initial_state = if spec.expected_senders == 0 {
            ExchangeState::Completed
        } else {
            ExchangeState::Prepared
        };
        Self {
            exchange_id,
            input_idx: spec.input_idx,
            schema: Arc::new(BlockSchema::new(spec.types.clone())),
            inner: Mutex::new(InboxInner {
                state: initial_state,
                expected_senders: spec.expected_senders,
                eof_senders: HashSet::new(),
                queue: VecDeque::new(),
                buffered_bytes: 0,
                total_wire_bytes: 0,
                buffer_limit: buffer_limit.max(64 * 1024),
                spill: None,
                deadline: Instant::now().checked_add(timeout),
                timeout,
            }),
            ready: Condvar::new(),
        }
    }

    /** Current lifecycle state (primarily for diagnostics and tests). */
    pub fn state(&self) -> ExchangeState {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .state
            .clone()
    }

    /** Cumulative compressed wire bytes received from remote peers into this inbox. */
    pub fn total_wire_bytes(&self) -> u64 {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .total_wire_bytes
    }

    /** Push a compressed wire frame from a remote peer; spills to disk if RAM buffer is full. */
    pub fn push_wire(&self, wire_bytes: Vec<u8>) -> Result<()> {
        if wire_bytes.is_empty() {
            return Ok(());
        }
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        match &guard.state {
            ExchangeState::Aborted(err) => return Err(err.clone()),
            ExchangeState::Completed => {
                return Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!(
                        "received shuffle block after EOF for exchange {:032x} input {}",
                        self.exchange_id, self.input_idx
                    ),
                ));
            }
            ExchangeState::Prepared => {
                guard.state = ExchangeState::Receiving;
            }
            ExchangeState::Receiving => {}
        }

        guard.deadline = Instant::now().checked_add(guard.timeout);
        let item_bytes = wire_bytes.len() as u64;
        guard.total_wire_bytes = guard.total_wire_bytes.saturating_add(item_bytes);
        if guard.buffered_bytes.saturating_add(item_bytes) <= guard.buffer_limit {
            guard.buffered_bytes = guard.buffered_bytes.saturating_add(item_bytes);
            guard.queue.push_back(InboxItem::Wire(wire_bytes));
        } else {
            if guard.spill.is_none() {
                guard.spill = Some(SpillFile::create(self.exchange_id, self.input_idx)?);
            }
            guard
                .spill
                .as_mut()
                .expect("spill initialized")
                .append_wire(&wire_bytes)?;
        }
        self.ready.notify_one();
        Ok(())
    }

    /** Push an in-memory local [`Block`] (zero-copy when in RAM, LZ4-spilled on overflow). */
    pub fn push_local(&self, block: Block) -> Result<()> {
        if block.rows() == 0 {
            return Ok(());
        }
        let item_bytes = block.allocated_bytes().max(64);
        let need_spill = {
            let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            match &guard.state {
                ExchangeState::Aborted(err) => return Err(err.clone()),
                ExchangeState::Completed => {
                    return Err(Error::new(
                        ErrorCode::ProtocolError,
                        format!(
                            "received local shuffle block after EOF for exchange {:032x} input {}",
                            self.exchange_id, self.input_idx
                        ),
                    ));
                }
                ExchangeState::Prepared => {
                    guard.state = ExchangeState::Receiving;
                }
                ExchangeState::Receiving => {}
            }
            guard.deadline = Instant::now().checked_add(guard.timeout);
            if guard.buffered_bytes.saturating_add(item_bytes) <= guard.buffer_limit {
                guard.buffered_bytes = guard.buffered_bytes.saturating_add(item_bytes);
                guard.queue.push_back(InboxItem::Local(block));
                self.ready.notify_one();
                return Ok(());
            }
            true
        };
        debug_assert!(need_spill);
        // Compress outside the inbox mutex so concurrent remote pushers are not stalled.
        let mut wire = Vec::new();
        encode_block_wire(&block, WireCompression::Lz4, &mut wire)?;
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        match &guard.state {
            ExchangeState::Aborted(err) => return Err(err.clone()),
            ExchangeState::Completed => {
                return Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!(
                        "received local shuffle block after EOF for exchange {:032x} input {}",
                        self.exchange_id, self.input_idx
                    ),
                ));
            }
            ExchangeState::Prepared => {
                guard.state = ExchangeState::Receiving;
            }
            ExchangeState::Receiving => {}
        }
        guard.deadline = Instant::now().checked_add(guard.timeout);
        if guard.spill.is_none() {
            guard.spill = Some(SpillFile::create(self.exchange_id, self.input_idx)?);
        }
        guard
            .spill
            .as_mut()
            .expect("spill initialized")
            .append_wire(&wire)?;
        self.ready.notify_one();
        Ok(())
    }

    /** Record clean EOF from `sender_id` (idempotent per sender). */
    pub fn mark_eof(&self, sender_id: &str) -> Result<()> {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let ExchangeState::Aborted(err) = &guard.state {
            return Err(err.clone());
        }
        if matches!(guard.state, ExchangeState::Prepared) {
            guard.state = ExchangeState::Receiving;
        }
        guard.deadline = Instant::now().checked_add(guard.timeout);
        guard.eof_senders.insert(sender_id.to_owned());
        if guard.eof_senders.len() >= guard.expected_senders {
            guard.state = ExchangeState::Completed;
            self.ready.notify_all();
        }
        Ok(())
    }

    /** Abort this inbox immediately and wake any blocked consumers. */
    pub fn abort(&self, err: Error) {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if !matches!(guard.state, ExchangeState::Aborted(_)) {
            guard.state = ExchangeState::Aborted(err);
        }
        guard.queue.clear();
        guard.buffered_bytes = 0;
        guard.spill = None;
        self.ready.notify_all();
    }

    /** Pull the next decoded [`Block`] from RAM or spill storage (`Ok(None)` on clean EOF). */
    pub fn next_block(&self, memory: &MemoryTracker) -> Result<Option<Block>> {
        loop {
            let popped = {
                let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
                loop {
                    if let ExchangeState::Aborted(err) = &guard.state {
                        return Err(err.clone());
                    }
                    if let Some(item) = guard.queue.pop_front() {
                        guard.buffered_bytes =
                            guard.buffered_bytes.saturating_sub(item.byte_size());
                        guard.deadline = Instant::now().checked_add(guard.timeout);
                        break Some(item);
                    }
                    if let Some(spill) = guard.spill.as_mut()
                        && let Some(wire) = spill.pop_wire()?
                    {
                        guard.deadline = Instant::now().checked_add(guard.timeout);
                        break Some(InboxItem::Wire(wire));
                    }
                    if matches!(guard.state, ExchangeState::Completed) {
                        guard.spill = None;
                        return Ok(None);
                    }
                    let wait_slice = if let Some(deadline) = guard.deadline {
                        let now = Instant::now();
                        if now >= deadline {
                            let err = Error::new(
                                ErrorCode::TimeoutExceeded,
                                format!(
                                    "distributed shuffle exchange {:032x} input {} timed out waiting for peer blocks",
                                    self.exchange_id, self.input_idx
                                ),
                            );
                            guard.state = ExchangeState::Aborted(err.clone());
                            guard.spill = None;
                            self.ready.notify_all();
                            return Err(err);
                        }
                        deadline
                            .saturating_duration_since(now)
                            .min(Duration::from_millis(250))
                    } else {
                        Duration::from_millis(250)
                    };
                    let (next_guard, _) = self
                        .ready
                        .wait_timeout(guard, wait_slice)
                        .unwrap_or_else(PoisonError::into_inner);
                    guard = next_guard;
                }
            };

            match popped {
                Some(InboxItem::Local(block)) => {
                    if block.rows() > 0 {
                        return Ok(Some(block));
                    }
                }
                Some(InboxItem::Wire(bytes)) => {
                    let block = decode_block_wire(&self.schema, &bytes, memory)?;
                    if block.rows() > 0 {
                        return Ok(Some(block));
                    }
                }
                None => return Ok(None),
            }
        }
    }

    fn is_expired(&self, now: Instant) -> bool {
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        guard.deadline.is_some_and(|deadline| now >= deadline)
    }
}

struct ExchangeEntry {
    inboxes: HashMap<u16, Arc<ExchangeInbox>>,
}

/**
 * Process-wide registry of active distributed shuffle exchanges owned by [`NodeCoordinator`](crate::NodeCoordinator).
 */
#[derive(Default)]
pub struct ExchangeHub {
    exchanges: Mutex<HashMap<u128, ExchangeEntry>>,
}

impl ExchangeHub {
    pub fn new() -> Self {
        Self::default()
    }

    /** Register all incoming shuffle inputs for `exchange_id` prior to scatter execution. */
    pub fn prepare(
        &self,
        exchange_id: u128,
        inputs: &[ShuffleInputSpec],
        buffer_bytes: u64,
        timeout: Duration,
    ) -> Result<()> {
        self.cleanup_expired();
        let timeout = timeout.max(Duration::from_secs(1));
        let mut inboxes = HashMap::with_capacity(inputs.len());
        for spec in inputs {
            inboxes.insert(
                spec.input_idx,
                Arc::new(ExchangeInbox::new(exchange_id, spec, buffer_bytes, timeout)),
            );
        }
        let displaced = {
            let mut map = self
                .exchanges
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            map.insert(exchange_id, ExchangeEntry { inboxes })
        };
        if let Some(old) = displaced {
            for inbox in old.inboxes.values() {
                inbox.abort(Error::new(
                    ErrorCode::ProtocolError,
                    "exchange_id replaced by new prepare",
                ));
            }
        }
        Ok(())
    }

    /** Look up one prepared inbox by `(exchange_id, input_idx)`. */
    pub fn inbox(&self, exchange_id: u128, input_idx: u16) -> Result<Arc<ExchangeInbox>> {
        let map = self
            .exchanges
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        map.get(&exchange_id)
            .and_then(|entry| entry.inboxes.get(&input_idx))
            .cloned()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::ProtocolError,
                    format!(
                        "unknown or expired shuffle exchange {:032x} input {input_idx}",
                        exchange_id
                    ),
                )
            })
    }

    /** Cumulative remote wire bytes received by `(exchange_id, input_idx)`, or `0` if absent. */
    pub fn inbox_wire_bytes(&self, exchange_id: u128, input_idx: u16) -> u64 {
        self.inbox(exchange_id, input_idx)
            .map_or(0, |inbox| inbox.total_wire_bytes())
    }

    /** Push one compressed wire frame from a remote peer into `(exchange_id, input_idx)`. */
    pub fn push_wire(&self, exchange_id: u128, input_idx: u16, wire_bytes: Vec<u8>) -> Result<()> {
        let inbox = self.inbox(exchange_id, input_idx)?;
        inbox.push_wire(wire_bytes)
    }

    /** Push one local [`Block`] directly into `(exchange_id, input_idx)` without wire overhead. */
    pub fn push_local(&self, exchange_id: u128, input_idx: u16, block: Block) -> Result<()> {
        let inbox = self.inbox(exchange_id, input_idx)?;
        inbox.push_local(block)
    }

    /** Record clean EOF from `sender_id` for `(exchange_id, input_idx)`. */
    pub fn mark_eof(&self, exchange_id: u128, input_idx: u16, sender_id: &str) -> Result<()> {
        let inbox = self.inbox(exchange_id, input_idx)?;
        inbox.mark_eof(sender_id)
    }

    /** Abort and remove `exchange_id`, releasing all RAM buffers and spill files. */
    pub fn abort(&self, exchange_id: u128, err: Error) {
        let entry = self
            .exchanges
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&exchange_id);
        if let Some(entry) = entry {
            for inbox in entry.inboxes.into_values() {
                inbox.abort(err.clone());
            }
        }
    }

    /** Remove `exchange_id` after successful stage completion. */
    pub fn remove(&self, exchange_id: u128) {
        self.exchanges
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&exchange_id);
    }

    /**
     * Release specific consumed inboxes (`input_idxs`) from `exchange_id` immediately after
     * a wave finishes reading them, freeing RAM buffers and RAII spill files early.
     */
    pub fn release_inputs(&self, exchange_id: u128, input_idxs: &[u16]) {
        if input_idxs.is_empty() {
            return;
        }
        let mut map = self
            .exchanges
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let remove_entry = if let Some(entry) = map.get_mut(&exchange_id) {
            for &idx in input_idxs {
                entry.inboxes.remove(&idx);
            }
            entry.inboxes.is_empty()
        } else {
            false
        };
        if remove_entry {
            map.remove(&exchange_id);
        }
    }

    /**
     * Build a statement-scoped [`ExchangeSource`] binding `exchange_id`'s prepared inboxes
     * directly to [`PlanNode::ExchangeScan`](coordinator_plan::PlanNode::ExchangeScan) leaves.
     */
    pub fn exchange_source(self: &Arc<Self>, exchange_id: u128) -> Result<Arc<dyn ExchangeSource>> {
        // Verify the exchange exists when opening a stage that consumes prepared inboxes.
        let exists = self
            .exchanges
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(&exchange_id);
        if !exists {
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!("unknown or aborted distributed DAG exchange {exchange_id:032x}"),
            ));
        }
        Ok(Arc::new(HubExchangeSource {
            hub: Arc::clone(self),
            exchange_id,
        }))
    }

    /** Sweep any expired exchanges left behind by crashed coordinators. */
    pub fn cleanup_expired(&self) {
        let now = Instant::now();
        let mut expired = Vec::new();
        {
            let mut map = self
                .exchanges
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let keys: Vec<u128> = map
                .iter()
                .filter_map(|(&id, entry)| {
                    (entry.inboxes.is_empty() || entry.inboxes.values().all(|i| i.is_expired(now)))
                        .then_some(id)
                })
                .collect();
            for key in keys {
                if let Some(entry) = map.remove(&key) {
                    expired.push((key, entry));
                }
            }
        }
        for (id, entry) in expired {
            let err = Error::new(
                ErrorCode::TimeoutExceeded,
                format!("shuffle exchange {id:032x} expired"),
            );
            for inbox in entry.inboxes.into_values() {
                inbox.abort(err.clone());
            }
        }
    }
}

/**
 * Zero-copy [`ExchangeSource`] pulling columnar blocks directly from prepared
 * [`ExchangeHub`] inboxes for `PlanNode::ExchangeScan` leaves.
 */
struct HubExchangeSource {
    hub: Arc<ExchangeHub>,
    exchange_id: u128,
}

impl ExchangeSource for HubExchangeSource {
    fn open_exchange(&self, input_idx: u16, memory: MemoryTracker) -> Result<Box<dyn ScanCursor>> {
        let inbox = self.hub.inbox(self.exchange_id, input_idx)?;
        Ok(Box::new(ExchangeInboxCursor {
            inbox,
            memory,
            pending_rows: VecDeque::new(),
        }))
    }
}

struct ExchangeInboxCursor {
    inbox: Arc<ExchangeInbox>,
    memory: MemoryTracker,
    pending_rows: VecDeque<Row>,
}

impl ScanCursor for ExchangeInboxCursor {
    fn next_row(&mut self) -> Result<Option<Row>> {
        if let Some(row) = self.pending_rows.pop_front() {
            return Ok(Some(row));
        }
        let Some(block) = self.inbox.next_block(&self.memory)? else {
            return Ok(None);
        };
        let width = block.columns().len();
        for row_idx in 0..block.rows() {
            let mut row = vec![Value::Null; width];
            block.fill_row(row_idx, &mut row)?;
            self.pending_rows.push_back(row);
        }
        Ok(self.pending_rows.pop_front())
    }

    fn next_block(&mut self, schema: &Arc<BlockSchema>) -> Result<Option<Block>> {
        if !self.pending_rows.is_empty() {
            let rows: Vec<Row> = self.pending_rows.drain(..).collect();
            return Ok(Some(Block::from_rows(Arc::clone(schema), rows)?));
        }
        loop {
            let Some(block) = self.inbox.next_block(&self.memory)? else {
                return Ok(None);
            };
            if block.rows() > 0 {
                return Ok(Some(block));
            }
        }
    }

    fn count(&mut self) -> Result<u64> {
        let mut total = self.pending_rows.len() as u64;
        self.pending_rows.clear();
        while let Some(block) = self.inbox.next_block(&self.memory)? {
            total = total.saturating_add(block.rows() as u64);
        }
        Ok(total)
    }
}

/**
 * Zero-copy placement of projected columns from an incoming shuffle/remote [`Block`] into a
 * full-width table [`Block`] matching `table_schema`.
 */
pub(crate) fn remap_block_to_table(
    table_schema: &Arc<BlockSchema>,
    projected_columns: &[usize],
    incoming: &Block,
) -> Result<Block> {
    let mut columns: Vec<Option<Column>> = vec![None; table_schema.len()];
    if incoming.columns().len() < projected_columns.len() {
        return Err(Error::new(
            ErrorCode::ProtocolError,
            format!(
                "incoming columnar block has {} columns, expected at least {}",
                incoming.columns().len(),
                projected_columns.len()
            ),
        ));
    }
    for (src_idx, &dst_col) in projected_columns.iter().enumerate() {
        if dst_col >= columns.len() {
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!(
                    "shuffle projected column index {dst_col} out of bounds for table with {} columns",
                    columns.len()
                ),
            ));
        }
        if let Some(col) = incoming.columns()[src_idx].clone() {
            columns[dst_col] = Some(col);
        }
    }
    Block::new(Arc::clone(table_schema), columns, incoming.rows())
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_types::DataType;

    #[test]
    fn inbox_spills_to_disk_and_cleans_up_on_completion() {
        let hub = ExchangeHub::new();
        let schema = Arc::new(BlockSchema::new(vec![DataType::UInt64, DataType::String]));
        hub.prepare(
            42,
            &[ShuffleInputSpec {
                input_idx: 0,
                expected_senders: 1,
                types: vec![DataType::UInt64, DataType::String],
            }],
            64 * 1024,
            Duration::from_secs(10),
        )
        .unwrap();

        let inbox = hub.inbox(42, 0).unwrap();
        assert!(matches!(inbox.state(), ExchangeState::Prepared));

        let mut expected_rows = 0usize;
        for batch_idx in 0..40u64 {
            let rows: Vec<Row> = (0..100u64)
                .map(|i| {
                    let id = batch_idx * 100 + i;
                    vec![
                        Value::UInt64(id),
                        Value::string(format!("payload-{id:064}")),
                    ]
                })
                .collect();
            expected_rows += rows.len();
            let block = Block::from_rows(Arc::clone(&schema), rows).unwrap();
            let mut wire = Vec::new();
            encode_block_wire(&block, WireCompression::Lz4, &mut wire).unwrap();
            hub.push_wire(42, 0, wire).unwrap();
        }
        assert!(matches!(inbox.state(), ExchangeState::Receiving));
        hub.mark_eof(42, 0, "shard-1").unwrap();
        assert!(matches!(inbox.state(), ExchangeState::Completed));

        let mut got_rows = 0usize;
        let mem = MemoryTracker::unlimited();
        while let Some(block) = inbox.next_block(&mem).unwrap() {
            got_rows += block.rows();
        }
        assert_eq!(got_rows, expected_rows);
    }

    #[test]
    fn inbox_abort_propagates_error_to_consumer() {
        let hub = ExchangeHub::new();
        hub.prepare(
            99,
            &[ShuffleInputSpec {
                input_idx: 0,
                expected_senders: 2,
                types: vec![DataType::UInt64],
            }],
            1024 * 1024,
            Duration::from_secs(10),
        )
        .unwrap();
        let inbox = hub.inbox(99, 0).unwrap();
        hub.abort(99, Error::new(ErrorCode::IoError, "peer disconnected"));
        let err = inbox.next_block(&MemoryTracker::unlimited()).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::IoError);
    }

    #[test]
    fn inbox_handles_extreme_timeout_without_panicking() {
        let hub = ExchangeHub::new();
        hub.prepare(
            123,
            &[ShuffleInputSpec {
                input_idx: 0,
                expected_senders: 1,
                types: vec![DataType::UInt64],
            }],
            64 * 1024,
            Duration::from_millis(u64::MAX),
        )
        .unwrap();
        let inbox = hub.inbox(123, 0).unwrap();
        hub.mark_eof(123, 0, "shard-1").unwrap();
        assert!(
            inbox
                .next_block(&MemoryTracker::unlimited())
                .unwrap()
                .is_none()
        );
    }
}
