/*! Bounded parallel reconstruction from an indexed base and consecutive physical deltas. */

use std::sync::Arc;

use coordinator_catalog::TableDef;
use coordinator_files::{FileStore, StoreFile};
use coordinator_types::{Error, Result, table_data_path};

use crate::block::BlockRef;
use crate::format::{self, Frame};
use crate::observer::{Observer, Point, RecoveredBlock};
use crate::persistence::{GroupCommit, Persistence, TEMP_FILE_NAME};
use crate::store::{MemTable, MemoryStoreRegistry};
use crate::version::{Version, VersionChange};

/** Recovery work queues are bounded independently of the restored RAM table. */
#[derive(Clone, Copy)]
struct Budget {
    workers: usize,
    encoded_bytes: usize,
    journal_frames: usize,
}

impl Default for Budget {
    fn default() -> Budget {
        Budget {
            workers: std::thread::available_parallelism()
                .map_or(1, usize::from)
                .min(4),
            encoded_bytes: 64 * 1024 * 1024,
            journal_frames: 64,
        }
    }
}

/** Decode indexed items on at most `workers` scoped threads and retain input order. */
fn parallel_map<T: Sync, R: Send>(
    items: &[T],
    workers: usize,
    decode: impl Fn(&T) -> Result<R> + Send + Sync,
) -> Result<Vec<R>> {
    if items.is_empty() {
        return Ok(Vec::new());
    }
    let workers = workers.max(1).min(items.len());
    let width = items.len().div_ceil(workers);
    let mut decoded = Vec::with_capacity(items.len());
    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(workers);
        for chunk in items.chunks(width) {
            let decode = &decode;
            handles.push(scope.spawn(move || chunk.iter().map(decode).collect::<Result<Vec<_>>>()));
        }
        for handle in handles {
            let part = handle
                .join()
                .map_err(|_| Error::internal("Memory recovery worker panicked"))??;
            decoded.extend(part);
        }
        Ok::<_, Error>(())
    })?;
    Ok(decoded)
}

/** A 4096-entry window over the fixed-width index, never a second whole-index allocation. */
struct BlockIndex<'a> {
    file: &'a dyn StoreFile,
    base: format::Base,
    next: u64,
    expected: u64,
    entries: Vec<(u64, u64)>,
    at: usize,
}

impl<'a> BlockIndex<'a> {
    fn new(file: &'a dyn StoreFile, base: format::Base) -> BlockIndex<'a> {
        BlockIndex {
            file,
            base,
            next: 0,
            expected: format::BASE_SIZE as u64 + base.blocks * format::INDEX_ENTRY_SIZE,
            entries: Vec::new(),
            at: 0,
        }
    }

    /** Return the next independently decodable range, reading at most 64 KiB of index. */
    fn next(&mut self) -> Result<Option<(u64, u64)>> {
        if self.at == self.entries.len() {
            if self.next == self.base.blocks {
                if self.expected != self.base.journal {
                    return Err(Error::format(
                        "MemoryStore snapshot index does not cover its base",
                    ));
                }
                return Ok(None);
            }
            self.entries.clear();
            self.at = 0;
            let count = (self.base.blocks - self.next).min(4096);
            let size = usize::try_from(count * format::INDEX_ENTRY_SIZE)
                .map_err(|_| Error::format("MemoryStore snapshot index window is too large"))?;
            let mut bytes = vec![0; size];
            self.file.read_exact_at(
                &mut bytes,
                format::BASE_SIZE as u64 + self.next * format::INDEX_ENTRY_SIZE,
            )?;
            let (entries, trailing) = bytes.as_chunks::<{ format::INDEX_ENTRY_SIZE as usize }>();
            if !trailing.is_empty() {
                return Err(Error::format(
                    "MemoryStore snapshot index has a partial entry",
                ));
            }
            for entry in entries {
                let offset = u64::from_le_bytes(entry[..8].try_into().unwrap_or_default());
                let len = u64::from_le_bytes(entry[8..16].try_into().unwrap_or_default());
                let end = offset
                    .checked_add(len)
                    .ok_or_else(|| Error::format("MemoryStore snapshot block range overflows"))?;
                if offset != self.expected || len == 0 || end > self.base.journal {
                    return Err(Error::format("MemoryStore snapshot block index is invalid"));
                }
                self.entries.push((offset, len));
                self.expected = end;
            }
            self.next += count;
        }
        let range = self.entries[self.at];
        self.at += 1;
        Ok(Some(range))
    }
}

/** Decode independent base blocks in bounded index and encoded-byte batches. */
fn recover_base(file: &dyn StoreFile, base: format::Base, budget: Budget) -> Result<Version> {
    let mut index = BlockIndex::new(file, base);
    let mut version = Version {
        next_block: base.next_block,
        ..Version::default()
    };
    let mut previous_id = 0;
    loop {
        let mut ranges = Vec::new();
        let mut bytes = 0u64;
        while let Some(range) = index.next()? {
            bytes += range.1;
            ranges.push(range);
            if bytes >= budget.encoded_bytes as u64 {
                break;
            }
        }
        if ranges.is_empty() {
            break;
        }
        let blocks = parallel_map(&ranges, budget.workers, |&(offset, len)| {
            let size = usize::try_from(len)
                .map_err(|_| Error::format("MemoryStore snapshot block is too large"))?;
            let mut encoded = vec![0; size];
            file.read_exact_at(&mut encoded, offset)?;
            format::decode_block(&encoded)
        })?;
        for block in blocks {
            validate_base_block(&block, &mut previous_id, base.next_block)?;
            version.blocks.push(block);
        }
    }
    version.recount()?;
    Ok(version)
}

fn validate_base_block(block: &BlockRef, previous: &mut u64, next_block: u64) -> Result<()> {
    if block.id() <= *previous || block.id() >= next_block {
        return Err(Error::format(
            "MemoryStore snapshot block IDs are not ordered",
        ));
    }
    *previous = block.id();
    Ok(())
}

#[derive(Clone, Copy)]
struct JournalFrame {
    offset: u64,
    len: u64,
    commit: u64,
}

/** Compute a framed commit without turning a corrupt base into an arithmetic panic. */
#[cfg(test)]
fn journal_commit(base: u64, ahead: usize) -> Result<u64> {
    base.checked_add(ahead as u64 + 1)
        .ok_or_else(|| Error::format("Memory journal commit sequence overflows"))
}

/** Decode one bounded journal look-ahead batch; deltas are applied by the caller in order. */
fn decode_journal(
    file: &dyn StoreFile,
    frames: &[JournalFrame],
    workers: usize,
) -> Result<Vec<VersionChange>> {
    parallel_map(frames, workers, |frame| {
        let size = usize::try_from(frame.len)
            .map_err(|_| Error::format("Memory frame length is out of range"))?;
        let mut bytes = vec![0; size];
        file.read_exact_at(&mut bytes, frame.offset)?;
        let Frame::Complete(change) = format::decode_frame(&bytes, frame.commit)? else {
            unreachable!("a complete frame was read")
        };
        Ok(change)
    })
}

/** Recover and install one table, failing rather than silently accepting corrupt state. */
pub fn recover_table(
    files: &dyn FileStore,
    table: &TableDef,
    observer: &Option<Arc<dyn Observer>>,
) -> Result<()> {
    recover_with_budget(files, table, observer, Budget::default())
}

fn recover_with_budget(
    files: &dyn FileStore,
    table: &TableDef,
    observer: &Option<Arc<dyn Observer>>,
    budget: Budget,
) -> Result<()> {
    let directory = table_data_path(table.storage.table_id);
    let path = format!("{directory}/memory.bin");
    let context = format!("MemoryStore table {} file {path}", table.name);
    let result = (|| {
        if let Some(observer) = observer {
            observer.reached(&table.name, Point::RecoveryStarted);
        }
        files.remove_file(&format!("{directory}/{TEMP_FILE_NAME}"))?;
        let file = files.open(&path)?;
        let len = file.len()?;
        if len < format::BASE_SIZE as u64 {
            return Err(Error::format("Memory base header is truncated"));
        }
        let mut header = vec![0; format::BASE_SIZE];
        file.read_exact_at(&mut header, 0)?;
        let base = format::read_base(&header, table.storage.table_id)?;
        if base.journal > len {
            return Err(Error::format("Memory base extends past the file"));
        }
        let version = recover_base(&*file, base, budget)?;
        let persistence = Persistence::recovered(
            file,
            path.clone(),
            base.journal,
            len,
            base.commit,
            files.caches().get::<GroupCommit>(),
        );
        let shared = MemTable::recovered(version, base.commit, persistence);
        files
            .caches()
            .get::<MemoryStoreRegistry>()
            .install(table.storage.table_id, shared);
        let _ = observer;
        Ok(())
    })();
    result.map_err(|error: Error| error.with_context(context))
}

/**
 * Incremental reader for one table's ordinary journal tail (`memory.bin`).
 *
 * Allows recovery to interleave per-table ordinary frames with shared constraint-group frames
 * in strict commit-sequence order, while preserving bounded parallel frame decoding and
 * incomplete-tail truncation.
 */
pub(crate) struct TailReader {
    name: String,
    context: String,
    file: Box<dyn StoreFile>,
    shared: Arc<MemTable>,
    len: u64,
    offset: u64,
    valid: u64,
    last_seen_commit: u64,
    budget: Budget,
    exhausted: bool,
}

impl TailReader {
    /** Open a table's journal tail immediately after its base snapshot was installed. */
    pub(crate) fn open(files: &dyn FileStore, table: &TableDef) -> Result<TailReader> {
        let directory = table_data_path(table.storage.table_id);
        let path = format!("{directory}/memory.bin");
        let context = format!("MemoryStore table {} journal {path}", table.name);
        let result = (|| {
            let file = files.open(&path)?;
            let mut header = vec![0; format::BASE_SIZE];
            file.read_exact_at(&mut header, 0)?;
            let base = format::read_base(&header, table.storage.table_id)?;
            let shared = files
                .caches()
                .get::<MemoryStoreRegistry>()
                .existing(table.storage.table_id)
                .ok_or_else(|| {
                    Error::internal("Memory base was not installed before tail recovery")
                })?;
            let len = file.len()?;
            Ok(TailReader {
                name: table.name.clone(),
                context: context.clone(),
                file,
                shared,
                len,
                offset: base.journal,
                valid: base.journal,
                last_seen_commit: base.commit,
                budget: Budget::default(),
                exhausted: false,
            })
        })();
        result.map_err(|error: Error| error.with_context(context))
    }

    /**
     * Replay complete ordinary frames whose commit is strictly less than `limit`, or every
     * remaining complete frame when `limit` is `None`.
     */
    pub(crate) fn replay_before(&mut self, limit: Option<u64>) -> Result<()> {
        let context = self.context.clone();
        let result = (|| {
            while !self.exhausted && self.offset < self.len {
                let mut frames = Vec::new();
                let mut encoded = 0u64;
                let mut hit_limit = false;
                while self.offset < self.len
                    && frames.len() < self.budget.journal_frames
                    && (frames.is_empty() || encoded < self.budget.encoded_bytes as u64)
                {
                    let remaining = self.len - self.offset;
                    if remaining < format::FRAME_HEADER_SIZE as u64 {
                        self.exhausted = true;
                        break;
                    }
                    let mut prefix = [0u8; format::FRAME_HEADER_SIZE];
                    self.file.read_exact_at(&mut prefix, self.offset)?;
                    let frame_len = format::frame_len(&prefix)?;
                    if frame_len < format::FRAME_HEADER_SIZE as u64 || frame_len > remaining {
                        self.exhausted = true;
                        break;
                    }
                    let commit =
                        u64::from_le_bytes(prefix[8..16].try_into().expect("frame header"));
                    if commit <= self.last_seen_commit {
                        return Err(Error::format(format!(
                            "Memory journal commit {commit} does not follow the recovered sequence"
                        )));
                    }
                    if let Some(limit) = limit
                        && commit >= limit
                    {
                        hit_limit = true;
                        break;
                    }
                    self.last_seen_commit = commit;
                    frames.push(JournalFrame {
                        offset: self.offset,
                        len: frame_len,
                        commit,
                    });
                    encoded += frame_len;
                    self.offset += frame_len;
                    self.valid = self.offset;
                }
                if frames.is_empty() {
                    break;
                }
                let changes = decode_journal(&*self.file, &frames, self.budget.workers)?;
                for (frame, change) in frames.iter().zip(changes) {
                    self.shared.recover_ordinary_change(frame.commit, &change)?;
                }
                if hit_limit {
                    break;
                }
            }
            Ok(())
        })();
        result.map_err(|error: Error| error.with_context(context))
    }

    /** Replay all remaining ordinary frames, truncate any incomplete tail, and notify the observer. */
    pub(crate) fn finish(mut self, observer: &Option<Arc<dyn Observer>>) -> Result<()> {
        self.replay_before(None)?;
        let context = self.context.clone();
        let result = (|| {
            if self.valid != self.len {
                self.file.set_len(self.valid)?;
                self.file.sync()?;
            }
            self.shared
                .set_recovered_offset(self.valid, self.last_seen_commit);
            let current = self.shared.current();
            if let Some(observer) = observer {
                let blocks = current
                    .blocks
                    .iter()
                    .map(|block| RecoveredBlock {
                        id: block.id(),
                        rows: block.block.rows,
                        removed: block
                            .removed
                            .as_ref()
                            .map(|mask| mask.iter().collect())
                            .unwrap_or_default(),
                    })
                    .collect::<Vec<_>>();
                observer.recovered(
                    &self.name,
                    self.shared.commit_sequence(),
                    current.next_block,
                    &blocks,
                );
                observer.reached(&self.name, Point::RecoveryFinished);
            }
            Ok(())
        })();
        result.map_err(|error: Error| error.with_context(context))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_parallel_decoding_matches_sequential_order() {
        let input = (0..257).collect::<Vec<_>>();
        let sequential = parallel_map(&input, 1, |value| Ok(value * 3)).unwrap();
        let parallel = parallel_map(&input, 4, |value| Ok(value * 3)).unwrap();
        assert_eq!(sequential, parallel);
    }

    #[test]
    fn journal_sequence_overflow_is_format_corruption() {
        assert_eq!(journal_commit(7, 0).unwrap(), 8);
        assert_eq!(journal_commit(7, 2).unwrap(), 10);
        assert_eq!(
            journal_commit(u64::MAX, 0).unwrap_err().error_code(),
            coordinator_types::ErrorCode::FormatError
        );
    }

    #[test]
    fn snapshot_index_rolls_over_its_bounded_window() {
        use coordinator_files::MemFiles;

        const BLOCKS: u64 = 5000;
        let files = MemFiles::new();
        files.create_dir("t").unwrap();
        let file = files.create("t/memory.bin").unwrap();
        let payload = format::BASE_SIZE as u64 + BLOCKS * format::INDEX_ENTRY_SIZE;
        let journal = payload + BLOCKS;
        let mut entries = Vec::new();
        for id in 0..BLOCKS {
            entries.extend_from_slice(&(payload + id).to_le_bytes());
            entries.extend_from_slice(&1u64.to_le_bytes());
        }
        file.write_all_at(&entries, format::BASE_SIZE as u64)
            .unwrap();
        file.set_len(journal).unwrap();
        let base = format::Base {
            journal,
            commit: 0,
            next_block: BLOCKS + 1,
            blocks: BLOCKS,
        };
        let mut index = BlockIndex::new(&*file, base);
        let mut restored = 0;
        while index.next().unwrap().is_some() {
            restored += 1;
            assert!(index.entries.len() <= 4096);
        }
        assert_eq!(restored, BLOCKS);
    }

    #[test]
    fn parallel_snapshot_blocks_equal_sequential_blocks_at_every_small_batch() {
        use coordinator_columns::ColumnBuffer;
        use coordinator_files::MemFiles;
        use coordinator_types::{DataType, Value};

        use crate::block::{Block, BlockRef, BlockSchema};

        const BLOCKS: u64 = 17;
        let files = MemFiles::new();
        files.create_dir("t").unwrap();
        let file = files.create("t/memory.bin").unwrap();
        let mut offset = format::BASE_SIZE as u64 + BLOCKS * format::INDEX_ENTRY_SIZE;
        file.set_len(offset).unwrap();
        for id in 1..=BLOCKS {
            let mut column = ColumnBuffer::new(&DataType::Int64);
            column.push(Value::Int64(id as i64)).unwrap();
            let block = BlockRef::whole(Block::new(
                id,
                Arc::new(BlockSchema {
                    names: vec!["k".into()],
                    types: vec![DataType::Int64],
                }),
                vec![column],
            ));
            let encoded = format::encode_block(&block).unwrap();
            file.write_all_at(&encoded, offset).unwrap();
            let mut entry = Vec::new();
            entry.extend_from_slice(&offset.to_le_bytes());
            entry.extend_from_slice(&(encoded.len() as u64).to_le_bytes());
            file.write_all_at(
                &entry,
                format::BASE_SIZE as u64 + (id - 1) * format::INDEX_ENTRY_SIZE,
            )
            .unwrap();
            offset += encoded.len() as u64;
        }
        let base = format::Base {
            journal: offset,
            commit: 9,
            next_block: BLOCKS + 1,
            blocks: BLOCKS,
        };
        let header =
            format::base_header(17, base.journal, base.commit, base.next_block, base.blocks);
        file.write_all_at(&header, 0).unwrap();
        let sequential = recover_base(
            &*file,
            base,
            Budget {
                workers: 1,
                encoded_bytes: 1,
                journal_frames: 1,
            },
        )
        .unwrap();
        let parallel = recover_base(
            &*file,
            base,
            Budget {
                workers: 4,
                encoded_bytes: 1,
                journal_frames: 1,
            },
        )
        .unwrap();
        assert_eq!(
            (sequential.rows, sequential.bytes, sequential.next_block),
            (parallel.rows, parallel.bytes, parallel.next_block)
        );
        for (left, right) in sequential.blocks.iter().zip(parallel.blocks.iter()) {
            assert_eq!(left.id(), right.id());
            assert_eq!(left.deleted, right.deleted);
            assert_eq!(
                left.block.value(0, 0).unwrap(),
                right.block.value(0, 0).unwrap()
            );
        }
    }

    #[test]
    fn recovery_interleaves_ordinary_and_group_commits_in_sequence_order() {
        use std::collections::BTreeMap;

        use coordinator_catalog::{
            Capabilities, ColumnDef, ConstraintDefs, StorageBinding, TableDef,
        };
        use coordinator_columns::ColumnBuffer;
        use coordinator_files::DiskFiles;
        use coordinator_types::{DataType, Value};

        use crate::block::BlockSchema;
        use crate::persistence::Persistence;
        use crate::store::MemTable;
        use crate::version::{Version, VersionChange};

        struct TempDir(std::path::PathBuf);
        impl Drop for TempDir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let dir = TempDir(std::env::temp_dir().join(format!(
            "coordinator-memory-interleaved-{}-{}",
            std::process::id(),
            coordinator_types::new_uuid().unwrap()
        )));
        let files: Arc<dyn FileStore> = Arc::new(DiskFiles::new(&dir.0));
        let table_def = TableDef {
            name: "t".into(),
            columns: vec![ColumnDef::new("k", DataType::Int64)],
            checks: Vec::new(),
            constraints: ConstraintDefs::default(),
            storage: StorageBinding {
                database_name: Arc::from("default"),
                metadata_revision: 1,
                engine: "MemoryStore".into(),
                capabilities: Capabilities::EMPTY,
                own_files: true,
                relational_constraints: true,
                merges_rows: false,
                table_id: 77,
                clause: None,
                partition_key: None,
                sorting_key: None,
                sample_key: None,
                key_error: None,
                skipping_indexes: Vec::new(),
                projections: None,
            },
        };
        files
            .create_dir(&table_data_path(table_def.storage.table_id))
            .unwrap();
        let persistence = Persistence::create(&*files, table_def.storage.table_id).unwrap();
        let shared = Arc::new(MemTable::recovered(Version::default(), 0, persistence));
        let schema = Arc::new(BlockSchema {
            names: vec!["k".into()],
            types: vec![DataType::Int64],
        });

        let make_add = |base: &Version, value: i64| {
            let mut next = base.clone();
            let mut col = ColumnBuffer::new(&DataType::Int64);
            col.push(Value::Int64(value)).unwrap();
            let id = next.next_block;
            next.append(Arc::clone(&schema), vec![col]);
            let mut change = VersionChange::new(base);
            change.next_block = next.next_block;
            change.adds.push(next.blocks.get(id).unwrap().clone());
            (next, change)
        };

        // Commit 1 (group): k = 10
        let base0 = shared.current();
        let (v1, c1) = make_add(&base0, 10);
        let mgr = crate::constraints::manager(&*files);
        MemTable::commit_group(
            vec![crate::store::GroupWrite {
                table_id: table_def.storage.table_id,
                name: table_def.name.clone(),
                table: Arc::clone(&shared),
                base: base0,
                version: Arc::new(v1),
                change: c1,
                observer: None,
            }],
            |records| mgr.append_for_test(&*files, records),
        )
        .unwrap();

        // Commit 2 (ordinary in `memory.bin`): k = 20
        shared
            .commit("t", &None, |base| {
                let (version, change) = make_add(base, 20);
                Ok(crate::store::Prepared {
                    version,
                    change,
                    value: (),
                })
            })
            .unwrap();

        // Commit 3 (group): k = 30
        let base2 = shared.current();
        let (v3, c3) = make_add(&base2, 30);
        MemTable::commit_group(
            vec![crate::store::GroupWrite {
                table_id: table_def.storage.table_id,
                name: table_def.name.clone(),
                table: Arc::clone(&shared),
                base: base2,
                version: Arc::new(v3),
                change: c3,
                observer: None,
            }],
            |records| mgr.append_for_test(&*files, records),
        )
        .unwrap();

        // Commit 4 (ordinary in `memory.bin`): k = 40
        shared
            .commit("t", &None, |base| {
                let (version, change) = make_add(base, 40);
                Ok(crate::store::Prepared {
                    version,
                    change,
                    value: (),
                })
            })
            .unwrap();

        // Reopen the same on-disk directory with fresh in-memory caches and recover.
        drop(shared);
        drop(mgr);
        drop(files);
        let fresh: Arc<dyn FileStore> = Arc::new(DiskFiles::new(&dir.0));
        recover_table(&*fresh, &table_def, &None).unwrap();
        let mut tails = BTreeMap::new();
        tails.insert(
            table_def.storage.table_id,
            TailReader::open(&*fresh, &table_def).unwrap(),
        );
        crate::constraints::recover_groups(&*fresh, |uuid, commit| {
            if let Some(tail) = tails.get_mut(&uuid) {
                tail.replay_before(Some(commit))?;
            }
            Ok(())
        })
        .unwrap();
        tails
            .remove(&table_def.storage.table_id)
            .unwrap()
            .finish(&None)
            .unwrap();

        let restored = fresh
            .caches()
            .get::<MemoryStoreRegistry>()
            .existing(table_def.storage.table_id)
            .unwrap();
        assert_eq!(restored.commit_sequence(), 4);
        let values: Vec<Value> = restored
            .current()
            .blocks
            .iter()
            .map(|block| block.block.value(0, 0).unwrap())
            .collect();
        assert_eq!(
            values,
            vec![
                Value::Int64(10),
                Value::Int64(20),
                Value::Int64(30),
                Value::Int64(40),
            ]
        );
    }
}
