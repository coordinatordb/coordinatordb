/*! Bounded parallel reconstruction from an indexed base and consecutive physical deltas. */

use std::sync::Arc;

use coordinator_catalog::TableDef;
use coordinator_files::{FileStore, StoreFile};
use coordinator_types::{Error, Result, table_data_path};

use crate::block::BlockRef;
use crate::format::{self, Frame};
use crate::observer::{Observer, Point, RecoveredBlock};
use crate::persistence::{GroupCommit, Persistence, TEMP_FILE_NAME};
use crate::store::{MemTable, MemoryStore};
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
                        "Memory snapshot index does not cover its base",
                    ));
                }
                return Ok(None);
            }
            self.entries.clear();
            self.at = 0;
            let count = (self.base.blocks - self.next).min(4096);
            let size = usize::try_from(count * format::INDEX_ENTRY_SIZE)
                .map_err(|_| Error::format("Memory snapshot index window is too large"))?;
            let mut bytes = vec![0; size];
            self.file.read_exact_at(
                &mut bytes,
                format::BASE_SIZE as u64 + self.next * format::INDEX_ENTRY_SIZE,
            )?;
            let (entries, trailing) = bytes.as_chunks::<{ format::INDEX_ENTRY_SIZE as usize }>();
            if !trailing.is_empty() {
                return Err(Error::format("Memory snapshot index has a partial entry"));
            }
            for entry in entries {
                let offset = u64::from_le_bytes(entry[..8].try_into().unwrap_or_default());
                let len = u64::from_le_bytes(entry[8..16].try_into().unwrap_or_default());
                let end = offset
                    .checked_add(len)
                    .ok_or_else(|| Error::format("Memory snapshot block range overflows"))?;
                if offset != self.expected || len == 0 || end > self.base.journal {
                    return Err(Error::format("Memory snapshot block index is invalid"));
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
                .map_err(|_| Error::format("Memory snapshot block is too large"))?;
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
        return Err(Error::format("Memory snapshot block IDs are not ordered"));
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
    let context = format!("Memory table {} file {path}", table.name);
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
            files.caches().get::<GroupCommit>(),
        );
        let shared = MemTable::recovered(version, base.commit, persistence);
        files
            .caches()
            .get::<MemoryStore>()
            .install(table.storage.table_id, shared);
        let _ = observer;
        Ok(())
    })();
    result.map_err(|error: Error| error.with_context(context))
}

/** Replay ordinary frames after the shared constraint-group recovery phase. */
pub fn recover_tail(
    files: &dyn FileStore,
    table: &TableDef,
    observer: &Option<Arc<dyn Observer>>,
) -> Result<()> {
    recover_tail_with_budget(files, table, observer, Budget::default())
}

fn recover_tail_with_budget(
    files: &dyn FileStore,
    table: &TableDef,
    observer: &Option<Arc<dyn Observer>>,
    budget: Budget,
) -> Result<()> {
    let directory = table_data_path(table.storage.table_id);
    let path = format!("{directory}/memory.bin");
    let context = format!("Memory table {} journal {path}", table.name);
    let result = (|| {
        let file = files.open(&path)?;
        let mut header = vec![0; format::BASE_SIZE];
        file.read_exact_at(&mut header, 0)?;
        let base = format::read_base(&header, table.storage.table_id)?;
        let shared = files
            .caches()
            .get::<MemoryStore>()
            .existing(table.storage.table_id)
            .ok_or_else(|| Error::internal("Memory base was not installed before tail recovery"))?;
        let len = file.len()?;
        let mut offset = base.journal;
        let mut valid = offset;
        let mut last_seen_commit = base.commit;
        while offset < len {
            let mut frames = Vec::new();
            let mut encoded = 0u64;
            while offset < len
                && frames.len() < budget.journal_frames
                && (frames.is_empty() || encoded < budget.encoded_bytes as u64)
            {
                let remaining = len - offset;
                if remaining < format::FRAME_HEADER_SIZE as u64 {
                    break;
                }
                let mut prefix = [0u8; format::FRAME_HEADER_SIZE];
                file.read_exact_at(&mut prefix, offset)?;
                let frame_len = format::frame_len(&prefix)?;
                if frame_len < format::FRAME_HEADER_SIZE as u64 || frame_len > remaining {
                    break;
                }
                let commit = u64::from_le_bytes(prefix[8..16].try_into().expect("frame header"));
                if commit <= last_seen_commit {
                    return Err(Error::format(format!(
                        "Memory journal commit {commit} does not follow the recovered sequence"
                    )));
                }
                last_seen_commit = commit;
                frames.push(JournalFrame {
                    offset,
                    len: frame_len,
                    commit,
                });
                encoded += frame_len;
                offset += frame_len;
                valid = offset;
            }
            let changes = decode_journal(&*file, &frames, budget.workers)?;
            for (frame, change) in frames.iter().zip(changes) {
                shared.recover_ordinary_change(frame.commit, &change)?;
            }
            if frames.is_empty() {
                break;
            }
        }
        if valid != len {
            file.set_len(valid)?;
            file.sync()?;
        }
        shared.set_recovered_offset(valid);
        let current = shared.current();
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
                &table.name,
                shared.commit_sequence(),
                current.next_block,
                &blocks,
            );
            observer.reached(&table.name, Point::RecoveryFinished);
        }
        Ok(())
    })();
    result.map_err(|error: Error| error.with_context(context))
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
}
