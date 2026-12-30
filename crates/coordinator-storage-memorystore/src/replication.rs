/*!
 * Replication helpers for persistent `MemoryStore` tables: applying single-table and
 * constraint-group delta frames, plus exporting/importing self-contained base snapshots
 * for Online Bootstrap.
 */

use coordinator_catalog::TableDef;
use coordinator_files::{FileStore, TxCommitLog};
use coordinator_types::{Error, Result, table_data_path};

use crate::format::{self, BASE_SIZE, INDEX_ENTRY_SIZE};
use crate::persistence::{FILE_NAME, TEMP_FILE_NAME};
use crate::store::{MemTable, MemoryStoreRegistry};

/** Apply one replicated delta frame to `table_id` (idempotent by `sequence`). */
pub fn apply_replicated_frame(
    files: &dyn FileStore,
    table_id: u128,
    sequence: u64,
    frame_bytes: &[u8],
) -> Result<bool> {
    let store = files.caches().get::<MemoryStoreRegistry>();
    store.bind_tx_log(TxCommitLog::of(files));
    let table = store.table(table_id);
    table.apply_replicated_frame(sequence, frame_bytes)
}

/** Apply an atomic multi-table replicated constraint-group commit. */
pub fn apply_replicated_group(
    files: &dyn FileStore,
    frames: &[(u128, u64, Vec<u8>)],
) -> Result<bool> {
    if frames.is_empty() {
        return Ok(false);
    }
    if frames.len() == 1 {
        let (table_id, sequence, frame_bytes) = &frames[0];
        return apply_replicated_frame(files, *table_id, *sequence, frame_bytes);
    }
    let store = files.caches().get::<MemoryStoreRegistry>();
    store.bind_tx_log(TxCommitLog::of(files));
    MemTable::apply_replicated_group(files, &store, frames)
}

/**
 * Serialize the current committed state of `table_id` as a self-contained `memory.bin` base
 * snapshot image for Online Bootstrap (blocks + index + header, zero journal tail).
 */
pub fn export_table_snapshot(files: &dyn FileStore, table_id: u128) -> Result<Vec<u8>> {
    let store = files.caches().get::<MemoryStoreRegistry>();
    let Some(table) = store.existing(table_id) else {
        return Ok(format::empty_base(table_id));
    };
    let (version, sequence) = {
        let state = table.lock_commit();
        (table.current(), state.sequence)
    };
    let blocks: Vec<_> = version.blocks.iter().collect();
    let count = blocks.len() as u64;
    let index_bytes = count
        .checked_mul(INDEX_ENTRY_SIZE)
        .ok_or_else(|| Error::internal("MemoryStore snapshot index overflow"))?;
    let mut data_offset = (BASE_SIZE as u64)
        .checked_add(index_bytes)
        .ok_or_else(|| Error::internal("MemoryStore snapshot offset overflow"))?;

    let mut index_buf = Vec::with_capacity(index_bytes as usize);
    let mut data_buf = Vec::new();
    for block in &blocks {
        let encoded = format::encode_block(block)?;
        let len = encoded.len() as u64;
        index_buf.extend_from_slice(&data_offset.to_le_bytes());
        index_buf.extend_from_slice(&len.to_le_bytes());
        data_buf.extend_from_slice(&encoded);
        data_offset = data_offset
            .checked_add(len)
            .ok_or_else(|| Error::internal("MemoryStore snapshot size overflow"))?;
    }

    let header = format::base_header(table_id, data_offset, sequence, version.next_block, count);
    let mut out = Vec::with_capacity(header.len() + index_buf.len() + data_buf.len());
    out.extend_from_slice(&header);
    out.extend_from_slice(&index_buf);
    out.extend_from_slice(&data_buf);
    Ok(out)
}

/**
 * Atomically replace `table_id`'s `memory.bin` with a bootstrapped snapshot image and
 * reload its in-memory `MemTable` + constraint indexes.
 */
pub fn import_table_snapshot(
    files: &dyn FileStore,
    table: &TableDef,
    snapshot_bytes: &[u8],
) -> Result<()> {
    let table_id = table.storage.table_id;
    let dir = table_data_path(table_id);
    files.create_dir(&dir)?;
    let tmp = format!("{dir}/{TEMP_FILE_NAME}");
    let live = format!("{dir}/{FILE_NAME}");
    let file = files.create(&tmp)?;
    file.write_all_at(snapshot_bytes, 0)?;
    file.sync()?;
    drop(file);
    files.rename(&tmp, &live)?;
    files.sync_dir(&dir)?;

    crate::recover::recover_table(files, table, &None)?;
    let shared = files.caches().get::<MemoryStoreRegistry>().table(table_id);
    shared.set_replication(
        table_id,
        coordinator_replication::ReplicationHookSlot::of(files),
    );
    crate::constraints::register(files, table, &shared);
    crate::constraints::sync_version(files, table_id, &shared);
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use coordinator_columns::ColumnBuffer;
    use coordinator_files::MemFiles;
    use coordinator_types::{DataType, ErrorCode, Value};

    use super::*;
    use crate::block::{Block, BlockRef, BlockSchema};
    use crate::version::{Version, VersionChange};

    fn make_add_frame(commit: u64, block_id: u64, val: i64) -> Vec<u8> {
        let base = Version {
            next_block: block_id,
            ..Version::default()
        };
        let mut change = VersionChange::new(&base);
        let mut col = ColumnBuffer::new(&DataType::Int64);
        col.push(Value::Int64(val)).unwrap();
        change.adds.push(BlockRef::whole(Block::new(
            block_id,
            Arc::new(BlockSchema {
                names: vec!["id".to_string()],
                types: vec![DataType::Int64],
            }),
            vec![col],
        )));
        change.next_block = block_id + 1;
        format::encode_frame(commit, &change).unwrap()
    }

    #[test]
    fn apply_replicated_frame_rejects_sequence_gap() {
        let files = MemFiles::new();
        let frame2 = make_add_frame(2, 1, 10);
        let err = apply_replicated_frame(&files, 101, 2, &frame2).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::FormatError);
        let store = files.caches().get::<MemoryStoreRegistry>();
        assert_eq!(store.table(101).commit_sequence(), 0);
        assert_eq!(store.table(101).current().rows, 0);
    }

    #[test]
    fn apply_replicated_group_is_atomic_on_validation_failure() {
        let files = MemFiles::new();
        let valid_t1 = make_add_frame(1, 1, 10);
        let gap_t2 = make_add_frame(2, 1, 20);
        let err = apply_replicated_group(&files, &[(201, 1, valid_t1.clone()), (202, 2, gap_t2)])
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::FormatError);

        // Table 201 must remain completely untouched because table 202 failed validation.
        let store = files.caches().get::<MemoryStoreRegistry>();
        assert_eq!(store.table(201).commit_sequence(), 0);
        assert_eq!(store.table(201).current().rows, 0);
        assert_eq!(store.table(202).commit_sequence(), 0);

        // Now apply a valid two-table group atomically.
        let valid_t2 = make_add_frame(1, 1, 20);
        assert!(apply_replicated_group(&files, &[(201, 1, valid_t1), (202, 1, valid_t2)]).unwrap());
        assert_eq!(store.table(201).current().rows, 1);
        assert_eq!(store.table(202).current().rows, 1);
    }
}
