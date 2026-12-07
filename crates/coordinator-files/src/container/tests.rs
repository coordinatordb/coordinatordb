use std::path::PathBuf;
use std::sync::Arc;

use coordinator_snapshot::SnapshotPins;
use coordinator_types::ErrorCode;

use super::format::{HEADER_SIZE, PRIMARY_DB_FILE, parse_segment_file_name, segment_file_name};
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

fn open_store(dir: &PathBuf, max_segment_size: u64) -> ContainerStore {
    ContainerStore::open(
        dir,
        ContainerConfig { max_segment_size },
        SnapshotPins::new(),
        Arc::default(),
    )
    .expect("open container")
}

#[test]
fn rolls_over_to_second_and_third_db_segments_and_reopens() {
    let tmp = TempDir::new("rollover");
    let seg_limit = 64 * 1024;
    let store = open_store(&tmp.0, seg_limit);
    store.create_dir("store/t1").unwrap();

    // Write 180 KiB across 3 files -> must roll over into data-2.cdb and data-3.cdb.
    for i in 0..3u8 {
        let payload = vec![0x30 + i; 60 * 1024];
        let file = store.create(&format!("store/t1/col_{i}.bin")).unwrap();
        file.write_all_at(&payload, 0).unwrap();
        file.sync().unwrap();
    }
    store.sync_dir("store/t1").unwrap();

    let segments = store.segment_files().unwrap();
    assert!(
        segments.len() >= 3,
        "expected >= 3 segments, got {segments:?}"
    );
    assert_eq!(segments[0], PRIMARY_DB_FILE);
    assert_eq!(segments[1], segment_file_name(2));
    assert_eq!(segments[2], segment_file_name(3));
    for name in &segments {
        let size = std::fs::metadata(tmp.0.join(name)).unwrap().len();
        assert!(
            size <= seg_limit,
            "segment {name} exceeded limit: {size} > {seg_limit}"
        );
    }
    drop(store);

    // Reopen fresh from disk and verify every byte via lock-free open_read.
    let reopened = open_store(&tmp.0, seg_limit);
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
fn single_file_larger_than_segment_spans_multiple_segments() {
    let tmp = TempDir::new("oversized");
    let seg_limit = 64 * 1024;
    let store = open_store(&tmp.0, seg_limit);
    store.create_dir("big").unwrap();

    let total = 150 * 1024;
    let payload: Vec<u8> = (0..total).map(|i| (i % 251) as u8).collect();
    let file = store.create("big/huge.bin").unwrap();
    file.write_all_at(&payload, 0).unwrap();
    file.sync().unwrap();
    drop(file);
    store.flush_and_checkpoint().unwrap();
    drop(store);

    let reopened = open_store(&tmp.0, seg_limit);
    let reader = reopened.open_read("big/huge.bin").unwrap();
    assert_eq!(reader.len().unwrap(), total as u64);
    let mut got = vec![0u8; total];
    reader.read_exact_at(&mut got, 0).unwrap();
    assert_eq!(got, payload);
}

#[test]
fn checkpoint_flip_and_space_reclamation() {
    let tmp = TempDir::new("reclaim");
    let seg_limit = 64 * 1024;
    let store = open_store(&tmp.0, seg_limit);
    store.create_dir("parts").unwrap();

    // Repeatedly create, sync, checkpoint, and remove files; space must be reclaimed.
    for round in 0..8u8 {
        let name = format!("parts/p_{round}.bin");
        let file = store.create(&name).unwrap();
        file.write_all_at(&vec![round; 40 * 1024], 0).unwrap();
        file.sync().unwrap();
        drop(file);
        store.remove_file(&name).unwrap();
        store.flush_and_checkpoint().unwrap();
    }
    let segments = store.segment_files().unwrap();
    assert!(
        segments.len() <= 2,
        "expected freed extents and trailing empty segments to be reclaimed, got {segments:?}"
    );
}

#[test]
fn corrupt_superblock_slot_falls_back_to_other_valid_slot() {
    let tmp = TempDir::new("superblock-fallback");
    let seg_limit = 64 * 1024;
    {
        let store = open_store(&tmp.0, seg_limit);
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

    let reopened = open_store(&tmp.0, seg_limit);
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
fn formats_and_parses_cdb_segment_filenames() {
    assert_eq!(PRIMARY_DB_FILE, "data-1.cdb");
    assert_eq!(segment_file_name(1), "data-1.cdb");
    assert_eq!(segment_file_name(42), "data-42.cdb");

    assert_eq!(parse_segment_file_name("data-1.cdb"), Some(1));
    assert_eq!(parse_segment_file_name("data-42.cdb"), Some(42));
    assert_eq!(parse_segment_file_name("data-1"), None);
    assert_eq!(parse_segment_file_name("data-0.cdb"), None);
    assert_eq!(parse_segment_file_name("data-01.cdb"), None);
    assert_eq!(parse_segment_file_name("data-1.cdb.tmp"), None);
    assert_eq!(parse_segment_file_name("other.cdb"), None);
}

#[test]
fn corrupt_newer_checkpoint_falls_back_to_previous_superblock_slot() {
    use super::format::Superblock;
    use std::os::unix::fs::FileExt;

    let tmp = TempDir::new("checkpoint-fallback");
    let seg_limit = 64 * 1024;
    {
        let store = open_store(&tmp.0, seg_limit);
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
        .open(tmp.0.join(segment_file_name(ext.segment_id)))
        .unwrap();
    let mut first_byte = [0u8; 1];
    seg_file
        .read_exact_at(&mut first_byte, ext.phys_offset)
        .unwrap();
    first_byte[0] ^= 0xFF;
    seg_file.write_all_at(&first_byte, ext.phys_offset).unwrap();
    drop(seg_file);
    drop(primary);

    let reopened = open_store(&tmp.0, seg_limit);
    assert!(reopened.exists("meta/a.sql").unwrap());
    assert!(!reopened.exists("meta/c.sql").unwrap());
}
