use std::path::PathBuf;
use std::sync::Arc;

use coordinator_snapshot::SnapshotPins;
use coordinator_types::ErrorCode;

use super::format::{
    HEADER_SIZE, PRIMARY_DB_FILE, SYSTEM_DB_PREFIX, data_segment_file_name, head_file_name,
    is_container_file_name, parse_data_segment_file_name, parse_head_file_name, segment_file_name,
};
use super::{ContainerConfig, ContainerStore};
use crate::FileStore;

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "coordinator-container-{tag}-{}-{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open_store(dir: &PathBuf, prefix: &str, max_segment_size: u64) -> ContainerStore {
    ContainerStore::open_named(
        dir,
        prefix,
        ContainerConfig { max_segment_size },
        SnapshotPins::new(),
        Arc::default(),
    )
    .expect("open container")
}

#[test]
fn separates_catalog_and_rolling_data_segments_and_reopens() {
    let tmp = TempDir::new("rollover");
    let seg_limit = 64 * 1024;
    let store = open_store(&tmp.0, "test", seg_limit);
    store.create_dir("metadata/test").unwrap();
    let meta = store.create("metadata/test/t1.sql").unwrap();
    meta.write_all_at(b"CREATE TABLE t1(x Int64)", 0).unwrap();
    meta.sync().unwrap();
    drop(meta);

    // Metadata alone must NOT create any `test-data-1.cdb` file yet.
    assert_eq!(store.segment_files().unwrap(), vec!["test-head.cdb"]);

    store.create_dir("store/t1").unwrap();

    // Write 180 KiB across 3 table data files -> must create test-data-1.cdb, test-data-2.cdb, test-data-3.cdb.
    for i in 0..3u8 {
        let payload = vec![0x30 + i; 60 * 1024];
        let file = store.create(&format!("store/t1/col_{i}.bin")).unwrap();
        file.write_all_at(&payload, 0).unwrap();
        file.sync().unwrap();
    }
    store.sync_dir("store/t1").unwrap();

    let segments = store.segment_files().unwrap();
    assert!(
        segments.len() >= 4,
        "expected catalog + >= 3 data segments, got {segments:?}"
    );
    assert_eq!(segments[0], head_file_name("test"));
    assert_eq!(segments[1], data_segment_file_name("test", 1));
    assert_eq!(segments[2], data_segment_file_name("test", 2));
    assert_eq!(segments[3], data_segment_file_name("test", 3));
    for name in &segments[1..] {
        let size = std::fs::metadata(tmp.0.join(name)).unwrap().len();
        assert!(
            size <= seg_limit,
            "data segment {name} exceeded limit: {size} > {seg_limit}"
        );
    }
    drop(store);

    // Reopen fresh from disk and verify every byte via lock-free open_read.
    let reopened = open_store(&tmp.0, "test", seg_limit);
    assert!(reopened.exists("metadata/test/t1.sql").unwrap());
    for i in 0..3u8 {
        let reader = reopened
            .open_read(&format!("store/t1/col_{i}.bin"))
            .unwrap();
        assert_eq!(reader.len().unwrap(), 60 * 1024);
        let mut buf = vec![0u8; 60 * 1024];
        reader.read_exact_at(&mut buf, 0).unwrap();
        assert!(buf.iter().all(|&b| b == 0x30 + i));
    }
}

#[test]
fn catalog_file_grows_beyond_data_segment_limit_while_data_file_spans_segments() {
    let tmp = TempDir::new("oversized");
    let seg_limit = 64 * 1024;
    let store = open_store(&tmp.0, "test", seg_limit);
    store.create_dir("metadata/test").unwrap();
    store.create_dir("store/big").unwrap();

    // Head file larger than `seg_limit` stays inside `test-head.cdb` (no cap).
    let cat_payload: Vec<u8> = (0..100 * 1024).map(|i| (i % 239) as u8).collect();
    let cat_file = store.create("metadata/test/big_meta.sql").unwrap();
    cat_file.write_all_at(&cat_payload, 0).unwrap();
    cat_file.sync().unwrap();
    drop(cat_file);
    assert_eq!(store.segment_files().unwrap(), vec!["test-head.cdb"]);

    // Data file larger than `seg_limit` spans multiple `test-data-N.cdb` segments.
    let total = 150 * 1024;
    let payload: Vec<u8> = (0..total).map(|i| (i % 251) as u8).collect();
    let file = store.create("store/big/huge.bin").unwrap();
    file.write_all_at(&payload, 0).unwrap();
    file.sync().unwrap();
    drop(file);
    store.flush_and_checkpoint().unwrap();
    assert!(store.segment_files().unwrap().len() >= 4);
    drop(store);

    let reopened = open_store(&tmp.0, "test", seg_limit);
    let cat_reader = reopened.open_read("metadata/test/big_meta.sql").unwrap();
    let mut cat_got = vec![0u8; cat_payload.len()];
    cat_reader.read_exact_at(&mut cat_got, 0).unwrap();
    assert_eq!(cat_got, cat_payload);

    let reader = reopened.open_read("store/big/huge.bin").unwrap();
    assert_eq!(reader.len().unwrap(), total as u64);
    let mut got = vec![0u8; total];
    reader.read_exact_at(&mut got, 0).unwrap();
    assert_eq!(got, payload);
}

#[test]
fn checkpoint_flip_and_space_reclamation() {
    let tmp = TempDir::new("reclaim");
    let seg_limit = 64 * 1024;
    let store = open_store(&tmp.0, "test", seg_limit);
    store.create_dir("store/parts").unwrap();

    // Repeatedly create, sync, checkpoint, and remove files; space and empty data segments must be reclaimed.
    for round in 0..8u8 {
        let name = format!("store/parts/p_{round}.bin");
        let file = store.create(&name).unwrap();
        file.write_all_at(&vec![round; 40 * 1024], 0).unwrap();
        file.sync().unwrap();
        drop(file);
        store.remove_file(&name).unwrap();
        store.flush_and_checkpoint().unwrap();
    }
    let segments = store.segment_files().unwrap();
    assert_eq!(
        segments,
        vec!["test-head.cdb"],
        "expected all empty data segments to be reclaimed, got {segments:?}"
    );
    drop(store);

    // Reopen immediately after pruning `test-data-1.cdb` and verify writing fresh data
    // cleanly re-creates `test-data-1.cdb` instead of failing with ENOENT.
    let reopened = open_store(&tmp.0, "test", seg_limit);
    let file = reopened.create("store/parts/after_prune.bin").unwrap();
    file.write_all_at(&vec![0xAB; 32 * 1024], 0).unwrap();
    file.sync().unwrap();
    drop(file);
    assert_eq!(
        reopened.segment_files().unwrap(),
        vec!["test-head.cdb", "test-data-1.cdb"]
    );
    let reader = reopened.open_read("store/parts/after_prune.bin").unwrap();
    let mut buf = vec![0u8; 32 * 1024];
    reader.read_exact_at(&mut buf, 0).unwrap();
    assert!(buf.iter().all(|&b| b == 0xAB));
}

#[test]
fn corrupt_superblock_slot_falls_back_to_other_valid_slot() {
    let tmp = TempDir::new("superblock-fallback");
    let seg_limit = 64 * 1024;
    {
        let store = open_store(&tmp.0, SYSTEM_DB_PREFIX, seg_limit);
        store.create_dir("meta").unwrap();
        let file = store.create("meta/a.sql").unwrap();
        file.write_all_at(b"CREATE TABLE a(x Int64)", 0).unwrap();
        file.sync().unwrap();
        drop(file);
        store.flush_and_checkpoint().unwrap();
        // Second checkpoint writes to the opposite superblock slot.
        let file = store.create("meta/b.sql").unwrap();
        file.write_all_at(b"CREATE TABLE b(x Int64)", 0).unwrap();
        file.sync().unwrap();
        drop(file);
        store.flush_and_checkpoint().unwrap();
    }

    // Corrupt Slot B (at byte 4096); Slot A must still recover cleanly!
    use std::os::unix::fs::FileExt;
    let primary = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(tmp.0.join(PRIMARY_DB_FILE))
        .unwrap();
    primary.write_all_at(&[0xFF; 16], HEADER_SIZE).unwrap();
    drop(primary);

    let reopened = open_store(&tmp.0, SYSTEM_DB_PREFIX, seg_limit);
    assert!(reopened.exists("meta/a.sql").unwrap());
}

#[test]
fn rejects_corrupt_primary_db_file() {
    let tmp = TempDir::new("corrupt");
    std::fs::write(tmp.0.join(PRIMARY_DB_FILE), b"not a database file").unwrap();
    let err = ContainerStore::open(
        &tmp.0,
        ContainerConfig::default(),
        SnapshotPins::new(),
        Arc::default(),
    )
    .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::FormatError);
}

#[test]
fn formats_and_parses_cdb_head_and_data_filenames() {
    assert_eq!(PRIMARY_DB_FILE, "system-head.cdb");
    assert_eq!(head_file_name("test"), "test-head.cdb");
    assert_eq!(data_segment_file_name("test", 1), "test-data-1.cdb");
    assert_eq!(data_segment_file_name("test", 42), "test-data-42.cdb");
    assert_eq!(segment_file_name("test", 0), "test-head.cdb");
    assert_eq!(segment_file_name("test", 7), "test-data-7.cdb");

    assert_eq!(parse_head_file_name("test-head.cdb"), Some("test"));
    assert_eq!(parse_head_file_name("my%2Ddb-head.cdb"), Some("my%2Ddb"));
    assert_eq!(parse_head_file_name("-head.cdb"), None);
    assert_eq!(parse_head_file_name("bad-name-head.cdb"), None);
    assert_eq!(parse_head_file_name("test-data-1.cdb"), None);

    assert_eq!(
        parse_data_segment_file_name("test-data-1.cdb"),
        Some(("test", 1))
    );
    assert_eq!(
        parse_data_segment_file_name("test-data-42.cdb"),
        Some(("test", 42))
    );
    assert_eq!(parse_data_segment_file_name("test-data-1"), None);
    assert_eq!(parse_data_segment_file_name("test-data-0.cdb"), None);
    assert_eq!(parse_data_segment_file_name("test-data-01.cdb"), None);
    assert_eq!(parse_data_segment_file_name("test-data-1.cdb.tmp"), None);
    assert_eq!(parse_data_segment_file_name("data-1.cdb"), None);
    assert_eq!(parse_data_segment_file_name("other.cdb"), None);

    assert!(is_container_file_name("test-head.cdb"));
    assert!(is_container_file_name("test-data-1.cdb"));
    assert!(!is_container_file_name("data-1.cdb"));
    assert!(!is_container_file_name("config.xml"));
}

#[test]
fn corrupt_newer_checkpoint_falls_back_to_previous_superblock_slot() {
    use super::format::Superblock;
    use std::os::unix::fs::FileExt;

    let tmp = TempDir::new("checkpoint-fallback");
    let seg_limit = 64 * 1024;
    {
        let store = open_store(&tmp.0, SYSTEM_DB_PREFIX, seg_limit);
        store.create_dir("meta").unwrap();
        let file = store.create("meta/a.sql").unwrap();
        file.write_all_at(b"CREATE TABLE a(x Int64)", 0).unwrap();
        file.sync().unwrap();
        drop(file);
        store.flush_and_checkpoint().unwrap();

        let file = store.create("meta/b.sql").unwrap();
        file.write_all_at(b"CREATE TABLE b(x Int64)", 0).unwrap();
        file.sync().unwrap();
        drop(file);
        store.flush_and_checkpoint().unwrap();

        // Write `meta/c.sql` into the newer slot's WAL (generation 3).
        let file = store.create("meta/c.sql").unwrap();
        file.write_all_at(b"CREATE TABLE c(x Int64)", 0).unwrap();
        file.sync().unwrap();
        drop(file);
    }

    // Corrupt the checkpoint payload referenced by the newer superblock slot while keeping both
    // superblock pages valid; recovery must fall back to the older valid superblock slot.
    let primary = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(tmp.0.join(PRIMARY_DB_FILE))
        .unwrap();
    let mut slot_a = [0u8; HEADER_SIZE as usize];
    let mut slot_b = [0u8; HEADER_SIZE as usize];
    primary.read_exact_at(&mut slot_a, 0).unwrap();
    primary.read_exact_at(&mut slot_b, HEADER_SIZE).unwrap();
    let sb_a = Superblock::decode(&slot_a).unwrap();
    let sb_b = Superblock::decode(&slot_b).unwrap();
    let newer = if sb_b.generation > sb_a.generation {
        sb_b
    } else {
        sb_a
    };
    let ext = newer.checkpoint_extents[0];
    let seg_file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(
            tmp.0
                .join(segment_file_name(SYSTEM_DB_PREFIX, ext.segment_id)),
        )
        .unwrap();
    let mut first_byte = [0u8; 1];
    seg_file
        .read_exact_at(&mut first_byte, ext.phys_offset)
        .unwrap();
    first_byte[0] ^= 0xFF;
    seg_file.write_all_at(&first_byte, ext.phys_offset).unwrap();
    drop(seg_file);
    drop(primary);

    let reopened = open_store(&tmp.0, SYSTEM_DB_PREFIX, seg_limit);
    assert!(reopened.exists("meta/a.sql").unwrap());
    assert!(!reopened.exists("meta/c.sql").unwrap());
}

#[test]
fn next_checkpoint_generation_keeps_inactive_superblock_slot_after_sync_failure() {
    // Committed generation 2 lives in Slot A (even). Failed attempt 3 targeted Slot B (odd)
    // and advanced `min_next_checkpoint_gen` to 5 (or even if someone passed 4, parity keeps
    // targeting Slot B = odd instead of overwriting committed Slot A).
    assert_eq!(super::next_checkpoint_generation(2, 3), 3);
    assert_eq!(super::next_checkpoint_generation(2, 4), 5);
    assert_eq!(super::next_checkpoint_generation(2, 5), 5);

    // Committed generation 1 lives in Slot B (odd); retries must keep targeting Slot A (even).
    assert_eq!(super::next_checkpoint_generation(1, 2), 2);
    assert_eq!(super::next_checkpoint_generation(1, 3), 4);
    assert_eq!(super::next_checkpoint_generation(1, 4), 4);
}

#[test]
fn failed_data_segment_materialization_rolls_back_allocator_state() {
    let tmp = TempDir::new("seg-rollback");
    let seg_limit = 64 * 1024;
    let store = open_store(&tmp.0, "test", seg_limit);
    store.create_dir("store/t1").unwrap();

    // Block creation of `test-data-1.cdb` by placing a directory at its exact path.
    let seg1_path = tmp.0.join(data_segment_file_name("test", 1));
    std::fs::create_dir(&seg1_path).unwrap();

    let file = store.create("store/t1/a.bin").unwrap();
    let err = file.write_all_at(&[0x42; 8192], 0).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::IoError);

    // Removing the obstacle must allow the next write to materialize `test-data-1.cdb`
    // cleanly instead of leaving a phantom segment id in the allocator.
    std::fs::remove_dir(&seg1_path).unwrap();
    file.write_all_at(&[0x42; 8192], 0).unwrap();
    file.sync().unwrap();
    drop(file);

    assert_eq!(
        store.segment_files().unwrap(),
        vec!["test-head.cdb", "test-data-1.cdb"]
    );
    let reader = store.open_read("store/t1/a.bin").unwrap();
    let mut got = vec![0u8; 8192];
    reader.read_exact_at(&mut got, 0).unwrap();
    assert!(got.iter().all(|&b| b == 0x42));
}
