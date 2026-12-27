/*!
 * Replication helpers for persistent `MemoryStore` tables: applying single-table and
 * constraint-group delta frames, plus exporting/importing self-contained base snapshots
 * for Online Bootstrap.
 */

use coordinator_catalog::TableDef;
use coordinator_files::FileStore;
use coordinator_types::{Error, Result, table_data_path};

use crate::format::{self, BASE_SIZE, INDEX_ENTRY_SIZE};
use crate::persistence::{FILE_NAME, TEMP_FILE_NAME};
use crate::store::MemoryStoreRegistry;

/** Apply one replicated delta frame to `table_id` (idempotent by `sequence`). */
pub fn apply_replicated_frame(
    files: &dyn FileStore,
    table_id: u128,
    sequence: u64,
    frame_bytes: &[u8],
) -> Result<bool> {
    let store = files.caches().get::<MemoryStoreRegistry>();
    let table = store.table(table_id);
    table.apply_replicated_frame(sequence, frame_bytes)
}

/** Apply an atomic multi-table replicated constraint-group commit. */
pub fn apply_replicated_group(
    files: &dyn FileStore,
    frames: &[(u128, u64, Vec<u8>)],
) -> Result<bool> {
    let mut applied_any = false;
    for (table_id, sequence, frame_bytes) in frames {
        if apply_replicated_frame(files, *table_id, *sequence, frame_bytes)? {
            applied_any = true;
        }
    }
    Ok(applied_any)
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
