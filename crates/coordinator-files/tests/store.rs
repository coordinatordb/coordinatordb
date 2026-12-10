/*!
 * One suite for the file stores: every case runs over [`DiskFiles`] (a fresh temporary
 * directory), over the `tables/` store of a [`DatabaseDir`], and over [`MemFiles`], so an
 * engine sees the same behavior, errors included, on each. Then the database directory
 * and its lock, across threads and across processes.
 */

use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use coordinator_files::{
    ContainerConfig, ContainerStore, DatabaseDir, DirectoryLock, DiskFiles, FileStore,
    LOCK_FILE_NAME, MemFiles, PRIMARY_DB_FILE,
};
use coordinator_types::ErrorCode;

/** A fresh, empty temporary directory, removed when dropped. */
struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> TempDir {
        static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "coordinator-files-{tag}-{}-{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        TempDir(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/**
 * Run `case` over a disk store (rooted at a missing `tables/` dir), the store of a new
 * database directory, and a memory store.
 */
fn both(case: impl Fn(&dyn FileStore)) {
    let tmp = TempDir::new("suite");
    case(&DiskFiles::new(tmp.0.join("tables")));
    let container = ContainerStore::open(
        tmp.0.join("container"),
        ContainerConfig {
            max_segment_size: 256 * 1024,
        },
        coordinator_snapshot::SnapshotPins::new(),
        Arc::default(),
    )
    .expect("open container store");
    case(&container);
    case(&MemFiles::new());
}

#[test]
fn root_is_missing_until_created() {
    both(|files| {
        assert!(!files.exists("").unwrap());
        assert!(files.list("").unwrap().is_empty());
        let err = files.create("x").err().expect("no root directory yet");
        assert_eq!(err.error_code(), ErrorCode::IoError);
        files.create_dir("").unwrap();
        assert!(files.exists("").unwrap());
        files.create("x").unwrap();
        assert_eq!(files.list("").unwrap(), ["x"]);
    });
}

#[test]
fn disk_space_comes_from_the_file_system() {
    let tmp = TempDir::new("space");
    let missing = DiskFiles::new(tmp.0.join("missing"));
    assert_eq!(
        missing.space().unwrap_err().error_code(),
        ErrorCode::IoError
    );

    let direct = DiskFiles::new(&tmp.0).space().unwrap().expect("disk space");
    assert!(direct.total > 0 && direct.free <= direct.total);
    let database = DatabaseDir::open(&tmp.0.join("db")).unwrap();
    let delegated = database.space().unwrap().expect("database disk space");
    assert!(delegated.total > 0 && delegated.free <= delegated.total);
    assert_eq!(MemFiles::new().space().unwrap(), None);
}

#[test]
fn write_read_and_grow() {
    both(|files| {
        files.create_dir("1").unwrap();
        let f = files.create("1/data").unwrap();
        assert!(f.is_empty().unwrap());
        f.write_all_at(b"abc", 0).unwrap();
        f.write_all_at(b"xy", 5).unwrap(); // leaves a gap of zeros
        assert_eq!(f.len().unwrap(), 7);
        let mut buf = [0xffu8; 7];
        files
            .open("1/data")
            .unwrap()
            .read_exact_at(&mut buf, 0)
            .unwrap();
        assert_eq!(&buf, b"abc\0\0xy");
        f.set_len(2).unwrap();
        assert_eq!(f.len().unwrap(), 2);
        f.set_len(4).unwrap();
        let mut buf = [0xffu8; 4];
        f.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(&buf, b"ab\0\0");
        f.sync().unwrap();
        files.sync_dir("1").unwrap();
    });
}

#[test]
fn short_read_is_a_format_error() {
    both(|files| {
        files.create_dir("1").unwrap();
        let f = files.create("1/data").unwrap();
        f.write_all_at(b"abc", 0).unwrap();
        let mut buf = [0u8; 4];
        let err = f.read_exact_at(&mut buf, 0).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::FormatError);
        assert_eq!(
            err.message(),
            "file 1/data ends at byte 3, before the 4 bytes at 0 that were read"
        );
        let err = f.read_exact_at(&mut buf[..1], 3).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::FormatError);
        // An empty read at the end is fine.
        f.read_exact_at(&mut [], 3).unwrap();
    });
}

#[test]
fn create_replaces_and_open_needs_the_file() {
    both(|files| {
        files.create_dir("").unwrap();
        files.create("f").unwrap().write_all_at(b"old", 0).unwrap();
        let f = files.create("f").unwrap();
        assert_eq!(f.len().unwrap(), 0);
        let err = files.open("missing").err().expect("missing file");
        assert_eq!(err.error_code(), ErrorCode::IoError);
    });
}

#[test]
fn directories_nest_list_and_remove() {
    both(|files| {
        files.create_dir("a/b/c").unwrap();
        files.create("a/b/f2").unwrap();
        files.create("a/f1").unwrap();
        assert_eq!(files.list("").unwrap(), ["a"]);
        assert_eq!(files.list("a").unwrap(), ["b", "f1"]);
        assert_eq!(files.list("a/b").unwrap(), ["c", "f2"]);
        assert!(files.list("a/missing").unwrap().is_empty());
        assert_eq!(
            files.list("a/f1").unwrap_err().error_code(),
            ErrorCode::IoError
        );
        assert!(files.exists("a/b/c").unwrap());

        files.remove_file("a/f1").unwrap();
        files.remove_file("a/f1").unwrap(); // idempotent
        assert_eq!(
            files.remove_file("a/b").unwrap_err().error_code(),
            ErrorCode::IoError
        );
        files.remove_dir("a/b").unwrap();
        files.remove_dir("a/b").unwrap(); // idempotent
        assert!(!files.exists("a/b/f2").unwrap());
        assert!(files.list("a").unwrap().is_empty());
        assert_eq!(
            files.remove_dir("").unwrap_err().error_code(),
            ErrorCode::InternalError
        );
    });
}

#[test]
fn is_dir_tells_a_directory_from_a_file_and_from_nothing() {
    both(|files| {
        assert!(
            !files.is_dir("").unwrap(),
            "the root is missing until created"
        );
        files.create_dir("d/sub").unwrap();
        files.create("d/f").unwrap();
        assert!(files.is_dir("").unwrap());
        assert!(files.is_dir("d").unwrap());
        assert!(files.is_dir("d/sub").unwrap());
        assert!(!files.is_dir("d/f").unwrap());
        assert!(!files.is_dir("d/missing").unwrap());
        files.remove_dir("d/sub").unwrap();
        assert!(!files.is_dir("d/sub").unwrap());
    });
}

#[test]
fn remove_after_readers_waits_for_the_readers_that_pinned_before() {
    both(|files| {
        files.create_dir("d/sub").unwrap();
        files.create("d/sub/f").unwrap();
        files.create("d/g").unwrap();
        let reader = files.snapshots().pin();
        files
            .remove_after_readers(vec![
                "d/sub".to_string(),
                "d/g".to_string(),
                "d/missing".to_string(),
            ])
            .unwrap();
        let later = files.snapshots().pin();
        assert_eq!(
            files.list("d").unwrap(),
            ["g", "sub"],
            "a reader that pinned before may still read them"
        );
        drop(reader);
        assert!(
            files.list("d").unwrap().is_empty(),
            "removed with the last such reader; a later one holds nothing back"
        );
        drop(later);

        files.create("d/h").unwrap();
        files.remove_after_readers(vec!["d/h".to_string()]).unwrap();
        assert!(
            !files.exists("d/h").unwrap(),
            "removed at once when no reader pins"
        );
        for path in ["", "/abs", "d/../x"] {
            let err = files
                .remove_after_readers(vec!["d".to_string(), path.to_string()])
                .unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::InternalError, "{path:?}");
        }
        assert!(
            files.exists("d").unwrap(),
            "nothing is scheduled when a path is invalid"
        );
    });
}

#[test]
fn create_dir_through_a_file_fails() {
    both(|files| {
        files.create_dir("").unwrap();
        files.create("f").unwrap();
        assert_eq!(
            files.create_dir("f/sub").unwrap_err().error_code(),
            ErrorCode::IoError
        );
        assert_eq!(
            files.create_dir("f").unwrap_err().error_code(),
            ErrorCode::IoError
        );
    });
}

#[test]
fn rename_replaces_atomically() {
    both(|files| {
        files.create_dir("t").unwrap();
        files
            .create("t/new")
            .unwrap()
            .write_all_at(b"new", 0)
            .unwrap();
        files
            .create("t/cur")
            .unwrap()
            .write_all_at(b"current", 0)
            .unwrap();
        files.rename("t/new", "t/cur").unwrap();
        assert_eq!(files.list("t").unwrap(), ["cur"]);
        assert_eq!(files.open("t/cur").unwrap().len().unwrap(), 3);
        assert_eq!(
            files.rename("t/new", "t/x").unwrap_err().error_code(),
            ErrorCode::IoError
        );
        assert_eq!(
            files.rename("t/cur", "missing/x").unwrap_err().error_code(),
            ErrorCode::IoError
        );
    });
}

#[test]
fn rename_dir_moves_a_whole_directory() {
    both(|files| {
        files.create_dir("t/tmp_p/sub").unwrap();
        let open = files.create("t/tmp_p/a.bin").unwrap();
        open.write_all_at(b"abc", 0).unwrap();
        files
            .create("t/tmp_p/sub/b.bin")
            .unwrap()
            .write_all_at(b"b", 0)
            .unwrap();
        files.rename_dir("t/tmp_p", "t/p").unwrap();
        assert_eq!(files.list("t").unwrap(), ["p"]);
        assert_eq!(files.list("t/p").unwrap(), ["a.bin", "sub"]);
        assert_eq!(files.list("t/p/sub").unwrap(), ["b.bin"]);
        assert!(files.is_dir("t/p/sub").unwrap());
        assert_eq!(files.open("t/p/a.bin").unwrap().len().unwrap(), 3);
        assert!(!files.exists("t/tmp_p").unwrap() && !files.exists("t/tmp_p/a.bin").unwrap());
        // A file open before the move keeps writing into the moved file.
        open.write_all_at(b"d", 3).unwrap();
        assert_eq!(files.open("t/p/a.bin").unwrap().len().unwrap(), 4);
        files.sync_dir("t").unwrap();
        // A sibling whose name starts with the moved name is not part of the move.
        files.create_dir("t/q").unwrap();
        files.create_dir("t/q2").unwrap();
        files.rename_dir("t/q", "t/r").unwrap();
        assert_eq!(files.list("t").unwrap(), ["p", "q2", "r"]);
    });
}

#[test]
fn rename_dir_refuses_what_the_contract_refuses() {
    both(|files| {
        files.create_dir("t/a").unwrap();
        files.create_dir("t/empty").unwrap();
        files.create("t/f").unwrap();
        let code = |r: coordinator_types::Result<()>| r.unwrap_err().error_code();
        // The target exists: an empty directory or a file.
        assert_eq!(code(files.rename_dir("t/a", "t/empty")), ErrorCode::IoError);
        assert_eq!(code(files.rename_dir("t/a", "t/f")), ErrorCode::IoError);
        // The source is missing or a file; the target's directory is missing.
        assert_eq!(
            code(files.rename_dir("t/missing", "t/b")),
            ErrorCode::IoError
        );
        assert_eq!(code(files.rename_dir("t/f", "t/b")), ErrorCode::IoError);
        assert_eq!(
            code(files.rename_dir("t/a", "nowhere/b")),
            ErrorCode::IoError
        );
        // The root and invalid paths are engine bugs.
        assert_eq!(code(files.rename_dir("", "t/b")), ErrorCode::InternalError);
        assert_eq!(
            code(files.rename_dir("t/a", "../b")),
            ErrorCode::InternalError
        );
        assert_eq!(files.list("t").unwrap(), ["a", "empty", "f"]);
    });
}

#[test]
fn rename_new_refuses_a_name_that_exists() {
    both(|files| {
        files.create_dir("t").unwrap();
        files
            .create("t/a.tmp")
            .unwrap()
            .write_all_at(b"new", 0)
            .unwrap();
        files
            .create("t/b")
            .unwrap()
            .write_all_at(b"old!", 0)
            .unwrap();
        let code = |r: coordinator_types::Result<()>| r.unwrap_err().error_code();
        assert_eq!(code(files.rename_new("t/a.tmp", "t/b")), ErrorCode::IoError);
        assert_eq!(
            files.open("t/b").unwrap().len().unwrap(),
            4,
            "what had the name stays"
        );
        assert_eq!(files.list("t").unwrap(), ["a.tmp", "b"]);
        files.rename_new("t/a.tmp", "t/a").unwrap();
        assert_eq!(files.open("t/a").unwrap().len().unwrap(), 3);
        assert_eq!(files.list("t").unwrap(), ["a", "b"]);
        // The source is missing; the target's directory is missing.
        assert_eq!(
            code(files.rename_new("t/missing", "t/c")),
            ErrorCode::IoError
        );
        assert_eq!(
            code(files.rename_new("t/a", "nowhere/a")),
            ErrorCode::IoError
        );
        // Invalid paths are engine bugs.
        assert_eq!(
            code(files.rename_new("t/a", "../a")),
            ErrorCode::InternalError
        );
        assert_eq!(
            code(files.rename_new("../a", "t/c")),
            ErrorCode::InternalError
        );
    });
}

#[test]
fn a_hard_link_shares_the_content_until_its_last_name_goes() {
    both(|files| {
        files.create_dir("t/v1").unwrap();
        files.create_dir("t/v2").unwrap();
        files
            .create("t/v1/a")
            .unwrap()
            .write_all_at(b"rows", 0)
            .unwrap();
        files.hard_link("t/v1/a", "t/v2/a").unwrap();
        assert_eq!(files.open("t/v2/a").unwrap().len().unwrap(), 4);
        // One content: a write through either name shows through the other.
        files
            .open("t/v1/a")
            .unwrap()
            .write_all_at(b"ROWS!", 0)
            .unwrap();
        let mut read = [0u8; 5];
        files
            .open("t/v2/a")
            .unwrap()
            .read_exact_at(&mut read, 0)
            .unwrap();
        assert_eq!(&read, b"ROWS!");
        // Removing a name leaves the other, the removal of a directory included.
        files.remove_dir("t/v1").unwrap();
        assert_eq!(files.open("t/v2/a").unwrap().len().unwrap(), 5);
        files.remove_file("t/v2/a").unwrap();
        assert!(!files.exists("t/v2/a").unwrap());
    });
}

#[test]
fn a_hard_link_refuses_what_the_contract_refuses() {
    both(|files| {
        files.create_dir("t/d").unwrap();
        files.create("t/f").unwrap();
        files.create("t/g").unwrap();
        let code = |r: coordinator_types::Result<()>| r.unwrap_err().error_code();
        // The source is missing or a directory; the target exists; its directory is missing.
        assert_eq!(
            code(files.hard_link("t/missing", "t/h")),
            ErrorCode::IoError
        );
        assert_eq!(code(files.hard_link("t/d", "t/h")), ErrorCode::IoError);
        assert_eq!(code(files.hard_link("t/f", "t/g")), ErrorCode::IoError);
        assert_eq!(
            code(files.hard_link("t/f", "nowhere/f")),
            ErrorCode::IoError
        );
        // Invalid paths are engine bugs.
        assert_eq!(
            code(files.hard_link("t/f", "../f")),
            ErrorCode::InternalError
        );
        assert_eq!(
            code(files.hard_link("../f", "t/h")),
            ErrorCode::InternalError
        );
        assert_eq!(files.list("t").unwrap(), ["d", "f", "g"]);
    });
}

#[test]
fn an_open_file_outlives_its_path() {
    both(|files| {
        files.create_dir("d").unwrap();
        let f = files.create("d/f").unwrap();
        f.write_all_at(b"kept", 0).unwrap();
        files.remove_dir("d").unwrap();
        let mut buf = [0u8; 4];
        f.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(&buf, b"kept");
    });
}

#[test]
fn invalid_paths_are_engine_bugs() {
    both(|files| {
        for path in ["/abs", "a//b", "../up", "a/./b", "trailing/"] {
            assert_eq!(
                files.create(path).err().expect(path).error_code(),
                ErrorCode::InternalError,
                "{path}"
            );
            assert_eq!(
                files.exists(path).unwrap_err().error_code(),
                ErrorCode::InternalError,
                "{path}"
            );
            assert_eq!(
                files.is_dir(path).unwrap_err().error_code(),
                ErrorCode::InternalError,
                "{path}"
            );
            assert_eq!(
                files.create_dir(path).unwrap_err().error_code(),
                ErrorCode::InternalError,
                "{path}"
            );
        }
    });
}

#[test]
fn memory_clones_share_one_tree() {
    let files = MemFiles::new();
    let clone = files.clone();
    files.create_dir("x").unwrap();
    assert!(clone.exists("x").unwrap());
}

#[test]
fn lock_is_shared_in_the_process_and_released_with_the_last_holder() {
    let tmp = TempDir::new("lock");
    let first = DirectoryLock::acquire(&tmp.0).unwrap();
    assert!(tmp.0.join(LOCK_FILE_NAME).exists());
    let threads: Vec<_> = (0..4)
        .map(|_| {
            let dir = tmp.0.clone();
            std::thread::spawn(move || DirectoryLock::acquire(&dir).unwrap())
        })
        .collect();
    for t in threads {
        assert!(Arc::ptr_eq(&first, &t.join().unwrap()));
    }
    drop(first);
    // Released: a fresh open of the file can take the OS lock now.
    let file = std::fs::File::open(tmp.0.join(LOCK_FILE_NAME)).unwrap();
    file.try_lock()
        .expect("the lock is released with its last holder");
    file.unlock().unwrap();
    drop(file);
    // And the process can lock the directory again.
    let again = DirectoryLock::acquire(&tmp.0).unwrap();
    assert_eq!(again.dir(), tmp.0.canonicalize().unwrap());
}

#[test]
fn lock_of_a_missing_directory_is_an_io_error() {
    let tmp = TempDir::new("missing");
    let err = DirectoryLock::acquire(&tmp.0.join("nope")).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::IoError);
}

/** The variable that tells the child process which directory to try. */
const CHILD_DIR: &str = "COORDINATOR_FILES_LOCK_CHILD_DIR";

#[test]
fn a_second_process_gets_database_in_use() {
    let tmp = TempDir::new("process");
    let _held = DirectoryLock::acquire(&tmp.0).unwrap();
    let out = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "child_tries_the_lock",
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD_DIR, &tmp.0)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    let expected = format!(
        "child: DATABASE_IN_USE database is in use by another process: {}",
        tmp.0.canonicalize().unwrap().display()
    );
    assert!(
        stderr.lines().any(|l| l == expected),
        "child output:\n{stderr}"
    );
    drop(_held);
    // Once the parent lets go, the child takes the lock.
    let out = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "child_tries_the_lock",
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD_DIR, &tmp.0)
        .output()
        .unwrap();
    assert!(
        String::from_utf8_lossy(&out.stderr)
            .lines()
            .any(|l| l == "child: locked")
    );
}

/**
 * The child half of [`a_second_process_gets_database_in_use`]; does nothing on its own.
 * It reports on stderr, whose lines the test harness leaves whole (it writes its own
 * `test ... ok` on stdout, on the same line as the test's output).
 */
#[test]
#[ignore = "run by a_second_process_gets_database_in_use in a child process"]
fn child_tries_the_lock() {
    let Some(dir) = std::env::var_os(CHILD_DIR) else {
        return;
    };
    match DirectoryLock::acquire(std::path::Path::new(&dir)) {
        Ok(_) => eprintln!("child: locked"),
        Err(e) => eprintln!("child: {} {}", e.name(), e.message()),
    }
}

#[test]
fn a_database_directory_is_created_and_reopened() {
    let tmp = TempDir::new("dbdir");
    let path = tmp.0.join("db");
    let db = DatabaseDir::open(&path).unwrap();
    assert!(path.is_dir(), "a missing directory is created");
    assert_eq!(db.dir(), path.canonicalize().unwrap());
    assert!(
        path.join(PRIMARY_DB_FILE).is_file(),
        "the container stores system catalog inside system-head.cdb"
    );
    db.create_dir("7").unwrap();
    assert!(
        !path.join("7").exists(),
        "virtual directories live inside system-head.cdb, not loose on the filesystem"
    );
    drop(db);
    let again = DatabaseDir::open(&path).unwrap();
    assert_eq!(
        again.list("").unwrap(),
        ["7", "metadata", "metadata_dropped", "store"]
    );
}

#[test]
fn a_directory_with_only_an_empty_primary_file_is_a_new_database() {
    let tmp = TempDir::new("dbdir-lock");
    std::fs::write(tmp.0.join(LOCK_FILE_NAME), b"").unwrap();
    DatabaseDir::open(&tmp.0).unwrap();
}

#[test]
fn a_database_directory_needs_its_parent() {
    let tmp = TempDir::new("dbdir-parent");
    let err = DatabaseDir::open(&tmp.0.join("missing/db")).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::IoError);
    assert!(
        err.message().starts_with("Cannot create data directory:"),
        "{}",
        err.message()
    );
}

#[test]
fn a_file_or_corrupt_primary_db_is_not_a_database() {
    let tmp = TempDir::new("dbdir-foreign");
    let file = tmp.0.join("file.db");
    std::fs::write(&file, b"unrelated file").unwrap();
    let err = DatabaseDir::open(&file).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::FormatError);
    assert_eq!(err.message(), "Not a server data directory");

    // Sibling files (like coordinator-db or cdb-client-history) may coexist in the database dir.
    let dir = tmp.0.join("coexist");
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(dir.join("coordinator-db"), b"binary").unwrap();
    let db = DatabaseDir::open(&dir).unwrap();
    assert!(dir.join(PRIMARY_DB_FILE).is_file());
    drop(db);

    // A corrupt `system-head.cdb` is rejected with FORMAT_ERROR.
    let bad = tmp.0.join("corrupt");
    std::fs::create_dir(&bad).unwrap();
    std::fs::write(bad.join(PRIMARY_DB_FILE), b"not a valid coordinator db").unwrap();
    let err = DatabaseDir::open(&bad).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::FormatError);
}

#[test]
fn connections_of_one_process_share_a_database_directory() {
    let tmp = TempDir::new("dbdir-share");
    let first = DatabaseDir::open(&tmp.0).unwrap();
    let second = DatabaseDir::open(&tmp.0).unwrap();
    assert_eq!(first.dir(), second.dir());
    drop(first);
    drop(second);
    let file = std::fs::File::open(tmp.0.join(LOCK_FILE_NAME)).unwrap();
    file.try_lock()
        .expect("the lock is released with the last DatabaseDir");
}

#[test]
fn the_connections_of_a_database_share_its_snapshot_pins() {
    let tmp = TempDir::new("dbdir-snapshots");
    let first = DatabaseDir::open(&tmp.0.join("a")).unwrap();
    let second = DatabaseDir::open(&tmp.0.join("a")).unwrap();
    let other = DatabaseDir::open(&tmp.0.join("b")).unwrap();
    assert!(Arc::ptr_eq(first.snapshots(), second.snapshots()));
    assert!(
        !Arc::ptr_eq(first.snapshots(), other.snapshots()),
        "each database has its own"
    );

    // A cleanup one connection retires waits for a reader of the other.
    let reader = first.snapshots().pin();
    let removed = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&removed);
    second
        .snapshots()
        .retire_after_readers(move || flag.store(true, Ordering::SeqCst));
    assert!(!removed.load(Ordering::SeqCst));
    drop(reader);
    assert!(removed.load(Ordering::SeqCst));

    // So does a removal one connection schedules.
    first.create_dir("7").unwrap();
    let reader = first.snapshots().pin();
    second.remove_after_readers(vec!["7".to_string()]).unwrap();
    assert!(first.exists("7").unwrap());
    drop(reader);
    assert!(!first.exists("7").unwrap());

    let memory = MemFiles::new();
    assert!(
        Arc::ptr_eq(memory.snapshots(), memory.clone().snapshots()),
        "clones of a memory store share its set"
    );
    assert!(!Arc::ptr_eq(
        memory.snapshots(),
        MemFiles::new().snapshots()
    ));
}

#[test]
fn the_connections_of_a_database_share_its_caches_while_it_is_open() {
    let tmp = TempDir::new("dbdir-caches");
    let first = DatabaseDir::open(&tmp.0.join("a")).unwrap();
    let second = DatabaseDir::open(&tmp.0.join("a")).unwrap();
    let other = DatabaseDir::open(&tmp.0.join("b")).unwrap();
    first.caches().get::<AtomicU32>().store(7, Ordering::SeqCst);
    assert_eq!(second.caches().get::<AtomicU32>().load(Ordering::SeqCst), 7);
    assert_eq!(
        other.caches().get::<AtomicU32>().load(Ordering::SeqCst),
        0,
        "each database has its own"
    );
    // Once the last connection is gone, the database opens with empty caches.
    drop((first, second));
    let again = DatabaseDir::open(&tmp.0.join("a")).unwrap();
    assert_eq!(again.caches().get::<AtomicU32>().load(Ordering::SeqCst), 0);

    let memory = MemFiles::new();
    memory
        .caches()
        .get::<AtomicU32>()
        .store(3, Ordering::SeqCst);
    assert_eq!(
        memory
            .clone()
            .caches()
            .get::<AtomicU32>()
            .load(Ordering::SeqCst),
        3,
        "clones of a memory store share them"
    );
    assert_eq!(
        MemFiles::new()
            .caches()
            .get::<AtomicU32>()
            .load(Ordering::SeqCst),
        0
    );
}

#[test]
fn a_directory_created_again_gets_a_lock_of_its_own() {
    let tmp = TempDir::new("dbdir-again");
    let path = tmp.0.join("db");
    let old = DatabaseDir::open(&path).unwrap();
    std::fs::remove_dir_all(&path).unwrap();
    // The old database's directory is gone while the old lock is still held.
    let new = DatabaseDir::open(&path).unwrap();
    assert!(
        path.join(LOCK_FILE_NAME).is_file(),
        "the new directory has its own LOCK file"
    );
    let file = std::fs::File::open(path.join(LOCK_FILE_NAME)).unwrap();
    assert!(file.try_lock().is_err(), "the new LOCK file is locked");
    drop(old);
    assert!(
        file.try_lock().is_err(),
        "dropping the old lock keeps the new one"
    );
    drop(new);
    file.try_lock()
        .expect("released with the new database's last holder");
}

#[test]
fn per_database_head_and_data_files_are_isolated_reopened_and_cleaned_up() {
    let tmp = TempDir::new("dbdir-per-db");
    let path = tmp.0.join("db");
    {
        let db = DatabaseDir::open(&path).unwrap();
        assert!(path.join("system-head.cdb").is_file());
        assert!(!path.join("system-data-1.cdb").exists());

        // Create SQL database `test` metadata -> only `test-head.cdb` is created.
        db.create_dir("metadata/test").unwrap();
        let meta = db.create("metadata/test.sql").unwrap();
        meta.write_all_at(
            b"CREATE DATABASE _ UUID '00000000-0000-0000-0000-000000000010'",
            0,
        )
        .unwrap();
        meta.sync().unwrap();
        drop(meta);
        assert!(path.join("test-head.cdb").is_file());
        assert!(!path.join("test-data-1.cdb").exists());

        // Assign table directory to `test` and write table data -> `test-data-1.cdb` appears lazily.
        let table_dir = "store/000/00000000-0000-0000-0000-000000000099";
        db.assign_path_owner(table_dir, "test").unwrap();
        db.create_dir(table_dir).unwrap();
        let data = db.create(&format!("{table_dir}/col.bin")).unwrap();
        data.write_all_at(b"table-bytes", 0).unwrap();
        data.sync().unwrap();
        drop(data);

        assert!(path.join("test-data-1.cdb").is_file());
        assert!(!path.join("system-data-1.cdb").exists());
    }

    // Reopen fresh from disk: routes and files for `test` are automatically rediscovered.
    {
        let db = DatabaseDir::open(&path).unwrap();
        let table_dir = "store/000/00000000-0000-0000-0000-000000000099";
        assert_eq!(db.path_owner(table_dir).as_deref(), Some("test"));
        assert!(
            db.list("metadata")
                .unwrap()
                .contains(&"test.sql".to_string())
        );
        let reader = db.open_read(&format!("{table_dir}/col.bin")).unwrap();
        let mut buf = [0u8; 11];
        reader.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(&buf, b"table-bytes");
        drop(reader);

        // Removing all metadata and table directories of `test` unlinks `test-head.cdb` and `test-data-1.cdb`.
        db.remove_dir("metadata/test").unwrap();
        db.remove_file("metadata/test.sql").unwrap();
        assert!(
            path.join("test-head.cdb").is_file(),
            "files remain while table data still lives in store/"
        );
        db.remove_dir(table_dir).unwrap();
        assert!(!path.join("test-head.cdb").exists());
        assert!(!path.join("test-data-1.cdb").exists());
        assert!(path.join("system-head.cdb").is_file());
    }
}
