/*! Process aborts, truncated tails, and complete-record corruption of Memory journals. */

mod test_paths;

use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use coordinator_engine::{Engine, EngineRegistry, builtin_registry};
use coordinator_storage_memory::{MemoryEngine, Observer, Point};
use coordinator_types::{ErrorCode, Value};

const DIR_VAR: &str = "COORDINATOR_MEMORY_CRASH_DIR";
const POINT_VAR: &str = "COORDINATOR_MEMORY_CRASH_POINT";

struct AbortAt {
    at: Point,
    dir: PathBuf,
    added_tail: AtomicBool,
}

impl Observer for AbortAt {
    fn reached(&self, table: &str, point: Point) {
        if table == "t"
            && point == Point::SnapshotBlockWritten
            && self.at != Point::SnapshotBlockWritten
            && !self.added_tail.swap(true, Ordering::Relaxed)
        {
            let mut db = coordinator_engine::open(&self.dir).expect("tail writer");
            db.execute("INSERT INTO t VALUES (5, 'tail')")
                .expect("tail insert");
        }
        if table == "t" && point == self.at {
            std::process::abort();
        }
    }
}

struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "coordinator_memory_crash_{}_{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        Dir(path)
    }

    fn open(&self) -> Box<dyn Engine> {
        coordinator_engine::open(&self.0).expect("open on disk")
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn point(name: &str) -> Point {
    match name {
        "before_append" => Point::BeforeAppend,
        "appended" => Point::Appended,
        "synced" => Point::Synced,
        "before_publish" => Point::BeforePublish,
        "published" => Point::Published,
        "snapshot_block" => Point::SnapshotBlockWritten,
        "snapshot_tail" => Point::SnapshotTailCopied,
        "snapshot_sync" => Point::SnapshotSynced,
        "snapshot_rename" => Point::SnapshotRenamed,
        "snapshot_directory" => Point::SnapshotDirectorySynced,
        other => panic!("unknown point {other}"),
    }
}

#[test]
fn crash_child() {
    let (Ok(dir), Ok(at)) = (std::env::var(DIR_VAR), std::env::var(POINT_VAR)) else {
        return;
    };
    let builtin = builtin_registry();
    let mut registry = EngineRegistry::new();
    registry
        .register(Arc::clone(
            builtin.engine("MergeColumns").expect("built in"),
        ))
        .expect("MergeColumns");
    registry
        .register(Arc::new(MemoryEngine::with_observer(Arc::new(AbortAt {
            at: point(&at),
            dir: PathBuf::from(&dir),
            added_tail: AtomicBool::new(false),
        }))))
        .expect("Memory");
    let mut db = coordinator_engine::open_with(PathBuf::from(dir).as_path(), Arc::new(registry))
        .expect("child open");
    if at.starts_with("snapshot_") {
        db.execute("OPTIMIZE TABLE t").expect("child snapshot");
    } else {
        db.execute("INSERT INTO t VALUES (3, 'c'), (4, 'd')")
            .expect("child insert");
    }
}

fn rows(db: &mut Box<dyn Engine>) -> Vec<Vec<Value>> {
    db.query("SELECT k, v FROM t ORDER BY k")
        .expect("rows")
        .rows
}

fn setup(dir: &Dir) {
    let mut db = dir.open();
    db.execute("CREATE TABLE t(k Int64, v String) ENGINE = Memory")
        .expect("create");
    db.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b')")
        .expect("seed");
}

fn abort(dir: &Dir, at: &str) {
    let status = Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", "crash_child", "--nocapture", "--test-threads=1"])
        .env(DIR_VAR, &dir.0)
        .env(POINT_VAR, at)
        .status()
        .expect("run child");
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(status.signal(), Some(6), "{at}: {status}");
    }
    #[cfg(not(unix))]
    assert!(!status.success(), "{at}");
}

fn expected(last: bool) -> Vec<Vec<Value>> {
    let mut rows = vec![
        vec![Value::Int64(1), Value::string("a")],
        vec![Value::Int64(2), Value::string("b")],
    ];
    if last {
        rows.extend([
            vec![Value::Int64(3), Value::string("c")],
            vec![Value::Int64(4), Value::string("d")],
        ]);
    }
    rows
}

#[test]
fn every_abort_boundary_recovers_exactly_the_complete_records() {
    for at in [
        "before_append",
        "appended",
        "synced",
        "before_publish",
        "published",
    ] {
        let dir = Dir::new();
        setup(&dir);
        abort(&dir, at);
        let mut db = dir.open();
        assert_eq!(rows(&mut db), expected(at != "before_append"), "{at}");
        db.execute("INSERT INTO t VALUES (5, 'e')")
            .expect("later write");
        assert_eq!(rows(&mut db).last().unwrap()[0], Value::Int64(5));
    }
}

#[test]
fn every_snapshot_abort_boundary_leaves_one_complete_authoritative_file() {
    for at in [
        "snapshot_block",
        "snapshot_tail",
        "snapshot_sync",
        "snapshot_rename",
        "snapshot_directory",
    ] {
        let dir = Dir::new();
        setup(&dir);
        abort(&dir, at);
        let path = journal(&dir);
        assert!(!path.with_file_name("memory.bin.tmp").exists(), "{at}");
        let mut db = dir.open();
        let mut wanted = expected(false);
        if at != "snapshot_block" {
            wanted.push(vec![Value::Int64(5), Value::string("tail")]);
        }
        assert_eq!(rows(&mut db), wanted, "{at}");
        db.execute("INSERT INTO t VALUES (7, 'later')")
            .expect("later write");
        db.execute("OPTIMIZE TABLE t").expect("next snapshot");
        drop(db);
        let mut db = dir.open();
        assert_eq!(rows(&mut db).last().unwrap()[0], Value::Int64(7), "{at}");
    }
}

fn journal(dir: &Dir) -> PathBuf {
    let mut db = dir.open();
    test_paths::table_path(&mut db, &dir.0, "t").join("memory.bin")
}

fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap())
}

#[test]
fn every_truncated_tail_offset_is_removed_and_the_journal_reused() {
    let dir = Dir::new();
    setup(&dir);
    {
        let mut db = dir.open();
        db.execute("INSERT INTO t VALUES (3, 'c')").expect("second");
    }
    let path = journal(&dir);
    let original = std::fs::read(&path).expect("journal");
    let second = 64 + u64_at(&original, 64) as usize;
    for cut in second..original.len() {
        std::fs::write(&path, &original).expect("restore");
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .expect("open tail")
            .set_len(cut as u64)
            .expect("truncate");
        let mut db = dir.open();
        assert_eq!(rows(&mut db), expected(false), "cut {cut}");
        assert_eq!(std::fs::metadata(&path).unwrap().len(), second as u64);
        db.execute("INSERT INTO t VALUES (5, 'e')")
            .unwrap_or_else(|e| panic!("cut {cut}: {e}"));
        drop(db);
        let mut db = dir.open();
        assert_eq!(rows(&mut db).last().unwrap()[0], Value::Int64(5));
    }

    let mut zeroed = original;
    zeroed[second..].fill(0);
    std::fs::write(&path, zeroed).expect("zero the unfinished frame header");
    let mut db = dir.open();
    assert_eq!(rows(&mut db), expected(false));
    assert_eq!(std::fs::metadata(&path).unwrap().len(), second as u64);
}

fn var(bytes: &[u8], at: &mut usize) -> u64 {
    let mut value = 0u64;
    for shift in (0..70).step_by(7) {
        let byte = bytes[*at];
        *at += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return value;
        }
    }
    panic!("VarUInt")
}

fn skip_string(bytes: &[u8], at: &mut usize) {
    let len = var(bytes, at) as usize;
    *at += len;
}

/** Offset of the first compressed stream in a one-block INSERT frame. */
fn first_stream(frame: &[u8]) -> usize {
    let mut at = 16 + 8;
    assert_eq!(var(frame, &mut at), 1, "adds");
    assert_eq!(var(frame, &mut at), 0, "replacements");
    assert_eq!(var(frame, &mut at), 0, "removals");
    let _id = var(frame, &mut at);
    let _rows = var(frame, &mut at);
    let columns = var(frame, &mut at);
    for _ in 0..columns {
        skip_string(frame, &mut at);
        skip_string(frame, &mut at);
    }
    assert_eq!(var(frame, &mut at), 0, "deletions");
    assert_eq!(var(frame, &mut at), columns, "column count");
    assert!(var(frame, &mut at) > 0, "streams");
    let _compressed_len = var(frame, &mut at);
    at
}

fn corruption(bytes: &[u8], second: usize, damage: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    let mut bad = bytes.to_vec();
    damage(&mut bad);
    let _ = second;
    bad
}

#[test]
fn complete_corruption_fails_with_its_exact_code() {
    let dir = Dir::new();
    setup(&dir);
    {
        let mut db = dir.open();
        db.execute("INSERT INTO t VALUES (3, 'c')").expect("second");
    }
    let path = journal(&dir);
    let original = std::fs::read(&path).expect("journal");
    let second = 64 + u64_at(&original, 64) as usize;
    let stream = second + first_stream(&original[second..]);
    let compressed =
        u32::from_le_bytes(original[stream + 5..stream + 9].try_into().unwrap()) as usize;
    let block_len = 13 + compressed;
    type Damage = Box<dyn Fn(&mut Vec<u8>)>;
    let cases: Vec<(&str, ErrorCode, Damage)> = vec![
        (
            "magic",
            ErrorCode::FormatError,
            Box::new(|bytes| bytes[0] ^= 1),
        ),
        (
            "version",
            ErrorCode::FormatError,
            Box::new(|bytes| bytes[8] ^= 1),
        ),
        (
            "uuid",
            ErrorCode::FormatError,
            Box::new(|bytes| bytes[16] ^= 1),
        ),
        (
            "sequence",
            ErrorCode::FormatError,
            Box::new(move |bytes| bytes[second + 8] ^= 1),
        ),
        (
            "delta",
            ErrorCode::FormatError,
            Box::new(move |bytes| bytes[second + 16..second + 24].fill(0)),
        ),
        (
            "checksum",
            ErrorCode::ChecksumDoesntMatch,
            Box::new(move |bytes| bytes[stream + 13] ^= 1),
        ),
        (
            "decompression",
            ErrorCode::CannotDecompress,
            Box::new(move |bytes| {
                bytes[stream + 4] = 0x90;
                let crc = crc32c::crc32c(&bytes[stream + 4..stream + block_len]);
                bytes[stream..stream + 4].copy_from_slice(&crc.to_le_bytes());
            }),
        ),
    ];
    for (name, code, damage) in cases {
        let bad = corruption(&original, second, damage);
        std::fs::write(&path, bad).expect("damage");
        let error = match coordinator_engine::open(&dir.0) {
            Ok(_) => panic!("{name}: corrupt database opened"),
            Err(error) => error,
        };
        assert_eq!(error.error_code(), code, "{name}: {error}");
        assert!(error.message().contains("memory.bin"), "{name}: {error}");
    }
}
