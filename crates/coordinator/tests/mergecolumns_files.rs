/*!
 * The files of a `MergeColumns` part (Phase 2.2) and of its delete masks (Phase 3): each
 * is a run of checksummed blocks and nothing more, each stream's blocks hold exactly the
 * column encoding of its granules, the marks point at each granule, and a mask holds
 * exactly the removed rows' numbers, in the `mask` file of the part's new version, whose
 * other files are hard links to the old part's. A byte changed in a file fails the read
 * that meets it with `CHECKSUM_DOESNT_MATCH`, but in `meta`, which is read at load: that
 * part goes to `detached/` and what it covered is active again.
 */

mod test_paths;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use coordinator::ErrorCode;
use coordinator_blocks::{BlockHeader, Method, read_block, write_block};
use coordinator_engine::Engine;
use coordinator_types::{DataType, Value};
use roaring::RoaringTreemap;

/** A new, empty directory for a database on disk, removed by [`Dir`]'s drop. */
struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "coordinator_mergecolumns_files_{}_{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        Dir(path)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/** The columns of `t`, by position. */
const COLUMNS: [(&str, &str); 3] = [
    ("k", "Int64"),
    ("s", "Nullable(String)"),
    ("a", "Array(UInt16)"),
];

/** The rows of `t`, in no key order. */
const ROWS: &str = "(5, 'e', [5]), (1, NULL, []), (9, 'i', [9, 99]), (3, '', [3]), (7, NULL, [7, 77, 777]), \
    (2, 'b', []), (8, 'h', [8]), (0, 'zero', [0]), (6, NULL, [6]), (4, 'd', [4, 44])";

/** Rows per granule. */
const GRANULE: usize = 4;

/**
 * A database in `dir` with `t(k, s, a)` sorted by `k`, four rows a granule, and the ten
 * rows of [`ROWS`] in one part; and the directory of that part.
 */
fn one_part(dir: &Dir) -> (Box<dyn Engine>, PathBuf) {
    let mut db = coordinator_engine::open(&dir.0).expect("open on disk");
    let columns: Vec<String> = COLUMNS
        .iter()
        .map(|(name, ty)| format!("{name} {ty}"))
        .collect();
    for sql in [
        format!(
            "CREATE TABLE t({}) ENGINE = MergeColumns ORDER BY k SETTINGS index_step = {GRANULE}",
            columns.join(", ")
        ),
        format!("INSERT INTO t VALUES {ROWS}"),
    ] {
        db.execute(&sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let tables: Vec<PathBuf> = test_paths::table_directories(&dir.0);
    assert_eq!(tables.len(), 1, "{tables:?}");
    let part = tables[0].join("all_1_1_0");
    assert!(part.is_dir(), "{part:?}");
    (db, part)
}

/**
 * The data of the blocks `bytes` is made of, concatenated. Every block's length comes from
 * its header, and the blocks must fill `bytes` exactly.
 */
fn blocks(file: &Path) -> Vec<u8> {
    let bytes = std::fs::read(file).unwrap_or_else(|e| panic!("{file:?}: {e}"));
    let mut data = Vec::new();
    let mut at = 0;
    while at < bytes.len() {
        let len = BlockHeader::read(&bytes[at..])
            .unwrap_or_else(|e| panic!("{file:?} at {at}: {e}"))
            .block_len();
        assert_eq!(
            read_block(&bytes[at..], &mut data).unwrap_or_else(|e| panic!("{file:?} at {at}: {e}")),
            len,
            "{file:?}"
        );
        at += len;
    }
    assert_eq!(at, bytes.len(), "{file:?}: the blocks fill the file");
    data
}

/** The file of the stream `path` of the column `column`. */
fn stream_file(part: &Path, column: &str, path: &str) -> PathBuf {
    part.join(if path.is_empty() {
        format!("{column}.bin")
    } else {
        format!("{column}.{path}.bin")
    })
}

#[test]
fn a_part_s_files_hold_exactly_the_encoded_granules() {
    let dir = Dir::new();
    let (mut db, part) = one_part(&dir);
    let rows = db
        .query("SELECT k, s, a FROM t ORDER BY k")
        .expect("select")
        .rows;
    let granules: Vec<&[Vec<Value>]> = rows.chunks(GRANULE).collect();
    assert_eq!(granules.len(), 3);
    let mut files = vec!["meta".to_string(), "primary.idx".to_string()];
    for (position, (name, type_name)) in COLUMNS.iter().enumerate() {
        let ty = DataType::from_name(type_name).expect("a type");
        let paths = coordinator_columns::streams(&ty);
        let mut want = vec![Vec::new(); paths.len()];
        let mut want_marks = Vec::new();
        for granule in &granules {
            for stream in &want {
                // One block holds the whole part: a granule starts where the one before ended.
                want_marks.extend_from_slice(&0u64.to_le_bytes());
                want_marks.extend_from_slice(&(stream.len() as u64).to_le_bytes());
            }
            coordinator_columns::encode_streams(
                &ty,
                granule.iter().map(|row| &row[position]),
                &mut want,
            )
            .expect("encode");
        }
        for (path, want) in paths.iter().zip(&want) {
            assert_eq!(
                blocks(&stream_file(&part, name, path)),
                *want,
                "column {name} stream {path:?}"
            );
            files.push(
                stream_file(&part, name, path)
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .into_owned(),
            );
        }
        assert_eq!(
            blocks(&part.join(format!("{name}.mrk"))),
            want_marks,
            "column {name} marks"
        );
        files.push(format!("{name}.mrk"));
    }
    // The primary index: the key of each granule's first row.
    let first_keys: Vec<u8> = granules
        .iter()
        .flat_map(|g| g[0][0].as_i64().expect("a key").to_le_bytes())
        .collect();
    assert_eq!(blocks(&part.join("primary.idx")), first_keys);
    assert!(!blocks(&part.join("meta")).is_empty());
    // Nothing else is in the part.
    files.sort();
    let mut on_disk: Vec<String> = std::fs::read_dir(&part)
        .expect("part")
        .map(|e| e.expect("file").file_name().to_string_lossy().into_owned())
        .collect();
    on_disk.sort();
    assert_eq!(on_disk, files);
}

/** Flip a bit of the last byte of `file`: a change no reader of its blocks can miss. */
fn flip_last_byte(file: &Path) {
    let mut bytes = std::fs::read(file).unwrap_or_else(|e| panic!("{file:?}: {e}"));
    *bytes.last_mut().expect("a byte") ^= 0x20;
    std::fs::write(file, bytes).expect("write");
}

#[test]
fn a_flipped_byte_in_a_part_s_data_is_a_checksum_error() {
    for file in [
        "primary.idx",
        "k.mrk",
        "k.bin",
        "s.null.bin",
        "s.bin",
        "a.size0.bin",
        "a.bin",
    ] {
        let dir = Dir::new();
        let (db, part) = one_part(&dir);
        drop(db);
        flip_last_byte(&part.join(file));
        let mut db = coordinator_engine::open(&dir.0).expect("reopen");
        let err = db.query("SELECT * FROM t WHERE k >= 2").expect_err(file);
        assert_eq!(
            err.error_code(),
            ErrorCode::ChecksumDoesntMatch,
            "{file}: {err}"
        );
        assert!(
            err.message().contains(file),
            "{file}: the error names the file: {err}"
        );
    }
}

/** The names of the active parts of `t`, in block order. */
fn active_parts(db: &mut Box<dyn Engine>) -> Vec<String> {
    let parts = db
        .query("SELECT data_part_name FROM system.data_parts WHERE is_active AND table_name = 't'")
        .expect("parts")
        .rows;
    parts
        .iter()
        .map(|row| match &row[0] {
            Value::String(name) => String::from_utf8_lossy(name).into_owned(),
            other => panic!("a part's name: {other:?}"),
        })
        .collect()
}

/** The names in `detached` of the directory of `part`'s table, sorted. */
fn detached(part: &Path) -> Vec<String> {
    let dir = part.with_file_name("detached");
    let mut names: Vec<String> = std::fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("{dir:?}: {e}"))
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/**
 * A part whose `meta` file does not read goes to `detached/` at load: it is
 * not lost, a read does not fail, and the read does not see it.
 */
#[test]
fn a_flipped_byte_in_meta_detaches_the_part_at_load() {
    let dir = Dir::new();
    let (db, part) = one_part(&dir);
    drop(db);
    flip_last_byte(&part.join("meta"));
    let mut db = coordinator_engine::open(&dir.0).expect("reopen");
    assert_eq!(db.query("SELECT k FROM t").expect("select").rows.len(), 0);
    assert_eq!(
        db.query("SELECT count() FROM t").expect("count").rows,
        [[Value::UInt64(0)]]
    );
    assert_eq!(
        db.query("SELECT count() FROM system.data_parts WHERE table_name = 't'")
            .expect("parts")
            .rows,
        [[Value::UInt64(0)]]
    );
    assert_eq!(table_entries(&part), ["detached"]);
    assert_eq!(detached(&part), ["broken-on-start_all_1_1_0"]);
    assert!(
        part.with_file_name("detached/broken-on-start_all_1_1_0/k.bin")
            .is_file(),
        "its files moved with it"
    );
    // The load counted the part's number: the next block goes past it.
    db.execute("INSERT INTO t VALUES (100, 'x', [])")
        .expect("insert");
    assert_eq!(active_parts(&mut db), ["all_2_2_0"]);
    assert_eq!(
        db.query("SELECT k FROM t").expect("select").rows,
        [[Value::Int64(100)]]
    );
}

/**
 * The parts a broken merged part covered are still on disk, for `old_parts_retention`, and
 * become active again: the table has the rows they hold. A merge takes the name again; when
 * that part breaks too it goes under `_try1`.
 */
#[test]
fn the_parts_a_broken_part_covered_become_active_again() {
    let dir = Dir::new();
    let (mut db, part) = one_part(&dir);
    let count = |db: &mut Box<dyn Engine>| db.query("SELECT count() FROM t").expect("count").rows;
    db.execute("INSERT INTO t VALUES (10, 'x', [])")
        .expect("insert");
    db.execute("OPTIMIZE TABLE t FINAL").expect("merge");
    assert_eq!(active_parts(&mut db), ["all_1_2_1"]);
    let rounds: [&[&str]; 2] = [
        &["broken-on-start_all_1_2_1"],
        &[
            "broken-on-start_all_1_2_1",
            "broken-on-start_all_1_2_1_try1",
        ],
    ];
    for moved in rounds {
        drop(db);
        flip_last_byte(&part.with_file_name("all_1_2_1").join("meta"));
        db = coordinator_engine::open(&dir.0).expect("reopen");
        assert_eq!(
            active_parts(&mut db),
            ["all_1_1_0", "all_2_2_0"],
            "{moved:?}"
        );
        assert_eq!(count(&mut db), [[Value::UInt64(11)]], "{moved:?}");
        assert_eq!(detached(&part), moved);
        db.execute("OPTIMIZE TABLE t FINAL").expect("merge");
        assert_eq!(active_parts(&mut db), ["all_1_2_1"], "{moved:?}");
        assert_eq!(count(&mut db), [[Value::UInt64(11)]], "{moved:?}");
    }
}

/**
 * More broken parts than the settings take for a crash's move nowhere: every statement that
 * loads the table says so, the rest of the database works, and a higher limit lets the load go
 * on as usual.
 */
#[test]
fn too_many_broken_parts_refuse_the_table_until_a_setting_lets_it_load() {
    let dir = Dir::new();
    let (mut db, part) = one_part(&dir);
    for sql in [
        "CHANGE TABLE t MODIFY SETTING max_broken_parts = 1",
        "SYSTEM STOP MERGES t",
        "INSERT INTO t VALUES (10, 'x', [])",
        "CREATE TABLE other(k Int64) ENGINE = MergeColumns ORDER BY k",
        "INSERT INTO other VALUES (1)",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    drop(db);
    let second = part.with_file_name("all_2_2_0");
    flip_last_byte(&part.join("meta"));
    flip_last_byte(&second.join("meta"));
    let mut db = coordinator_engine::open(&dir.0).expect("the rest of the database opens");
    for sql in [
        "SELECT k FROM t",
        "SELECT count() FROM t",
        "INSERT INTO t VALUES (11, 'y', [])",
    ] {
        let err = db.execute(sql).unwrap_err();
        assert_eq!(
            err.error_code(),
            ErrorCode::TooManyUnexpectedDataParts,
            "{sql}: {err}"
        );
    }
    assert!(
        part.join("meta").is_file() && second.join("meta").is_file(),
        "nothing moved"
    );
    assert_eq!(
        db.query("SELECT k FROM other").expect("other").rows,
        [[Value::Int64(1)]]
    );
    db.execute("CHANGE TABLE t MODIFY SETTING max_broken_parts = 2")
        .expect("raise the limit");
    assert_eq!(
        db.query("SELECT count() FROM t").expect("count").rows,
        [[Value::UInt64(0)]]
    );
    assert_eq!(
        detached(&part),
        ["broken-on-start_all_1_1_0", "broken-on-start_all_2_2_0"]
    );
}

/** The sorted names in the directory of `part`'s table. */
fn table_entries(part: &Path) -> Vec<String> {
    let table = part.parent().expect("the table's directory");
    let mut names: Vec<String> = std::fs::read_dir(table)
        .expect("table")
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/** The rows of a part's `mask` file: its version byte (1) and the bitmap after it. */
fn mask_rows(file: &Path) -> RoaringTreemap {
    let data = blocks(file);
    assert_eq!(data.first(), Some(&1), "{file:?}: the mask's version");
    let mut input = &data[1..];
    let rows =
        RoaringTreemap::deserialize_from(&mut input).unwrap_or_else(|e| panic!("{file:?}: {e}"));
    assert!(input.is_empty(), "{file:?}: nothing follows the bitmap");
    rows
}

/** Replace the mask file `file` by one block of `data`. */
fn write_mask_data(file: &Path, data: &[u8]) {
    let mut bytes = Vec::new();
    write_block(Method::Lz4, data, &mut bytes).expect("a block");
    std::fs::write(file, bytes).expect("write");
}

/**
 * A `DELETE FROM` writes a new version of each part it touches: hard links to the old part's
 * files, and its own `mask` and `meta`. An `CHANGE TABLE ... UPDATE` writes the files of the
 * column it changes as well, and a mask of the same rows. The old part stays as it was, until
 * cleanup removes it, and each mutation leaves its file in the table's directory.
 */
#[test]
fn a_delete_writes_a_new_version_of_the_part_with_its_mask() {
    use std::os::unix::fs::MetadataExt;

    let dir = Dir::new();
    let (mut db, part) = one_part(&dir);
    let inode = |file: PathBuf| {
        std::fs::metadata(&file)
            .unwrap_or_else(|e| panic!("{file:?}: {e}"))
            .ino()
    };
    let meta_before = std::fs::read(part.join("meta")).expect("meta");
    // The part holds its rows in key order: row `n` is `k = n`.
    db.execute("DELETE FROM t WHERE k IN (1, 6)")
        .expect("delete");
    let version = part.with_file_name("all_1_1_0_2");
    assert_eq!(
        table_entries(&part),
        ["all_1_1_0", "all_1_1_0_2", "mutation_2.txt"]
    );
    assert_eq!(
        mask_rows(&version.join("mask")),
        RoaringTreemap::from_iter([1u64, 6])
    );
    assert!(!part.join("mask").exists(), "the old part has no mask");
    assert_eq!(
        std::fs::read(part.join("meta")).expect("meta"),
        meta_before,
        "the old part stays as it was"
    );
    let mut linked = 0;
    for entry in std::fs::read_dir(&part).expect("part") {
        let file = entry.expect("file").path();
        let name = file.file_name().expect("a name").to_owned();
        if name == "meta" {
            assert_ne!(inode(file), inode(version.join(&name)), "a new meta");
        } else {
            assert_eq!(
                inode(file),
                inode(version.join(&name)),
                "{name:?} is a hard link"
            );
            linked += 1;
        }
    }
    assert!(linked > 0);
    // An UPDATE takes the next number of the counter. It writes the column it changes, every
    // row of it, and removes no row: its mask holds what the version before removed.
    db.execute(
        "CHANGE TABLE t UPDATE s = 'x' WHERE k BETWEEN 2 AND 4 SETTINGS wait_for_mutations = 2",
    )
    .expect("update");
    let updated = part.with_file_name("all_1_1_0_3");
    assert_eq!(
        table_entries(&part),
        [
            "all_1_1_0",
            "all_1_1_0_2",
            "all_1_1_0_3",
            "mutation_2.txt",
            "mutation_3.txt"
        ]
    );
    assert_eq!(
        mask_rows(&updated.join("mask")),
        RoaringTreemap::from_iter([1u64, 6])
    );
    let mut linked = 0;
    for entry in std::fs::read_dir(&version).expect("version") {
        let file = entry.expect("file").path();
        let name = file
            .file_name()
            .expect("a name")
            .to_string_lossy()
            .into_owned();
        if name == "meta" || name.starts_with("s.") {
            assert_ne!(inode(file), inode(updated.join(&name)), "a new {name}");
        } else {
            assert_eq!(
                inode(file),
                inode(updated.join(&name)),
                "{name} is a hard link"
            );
            linked += 1;
        }
    }
    assert!(linked > 0);
    let got = db
        .query("SELECT k FROM t WHERE s = 'x' ORDER BY k")
        .expect("select")
        .rows;
    assert_eq!(
        got,
        [[Value::Int64(2)], [Value::Int64(3)], [Value::Int64(4)]]
    );
}

/**
 * A mask is read when a read first needs it, once the part was loaded, and its damage fails
 * that read with the code of what is wrong. Each case damages the file after the load: a load
 * that finds a file of another length than `meta` says takes the whole part for broken.
 */
#[test]
fn a_damaged_mask_fails_the_reads_that_need_it() {
    let rows = |set: &[u64]| {
        let mut data = vec![1u8];
        RoaringTreemap::from_iter(set.iter().copied())
            .serialize_into(&mut data)
            .expect("serialize");
        data
    };
    // (what, the mask file's data, or `None` to flip its last byte, the code).
    let cases: [(&str, Option<Vec<u8>>, ErrorCode); 4] = [
        ("a flipped byte", None, ErrorCode::ChecksumDoesntMatch),
        (
            "a row past the part",
            Some(rows(&[1, 10])),
            ErrorCode::FormatError,
        ),
        (
            "another number of rows than the record's",
            Some(rows(&[1])),
            ErrorCode::FormatError,
        ),
        (
            "another version",
            Some([&[2u8][..], &rows(&[1, 6])[1..]].concat()),
            ErrorCode::FormatError,
        ),
    ];
    for (what, data, code) in cases {
        let dir = Dir::new();
        let (mut db, part) = one_part(&dir);
        db.execute("DELETE FROM t WHERE k IN (1, 6)")
            .expect("delete");
        drop(db);
        let mut db = coordinator_engine::open(&dir.0).expect("reopen");
        let file = part.with_file_name("all_1_1_0_2").join("mask");
        match data {
            Some(data) => write_mask_data(&file, &data),
            None => flip_last_byte(&file),
        }
        let err = db.query("SELECT k FROM t").expect_err(what);
        assert_eq!(err.error_code(), code, "{what}: {err}");
        assert!(
            err.message().contains("all_1_1_0_2/mask"),
            "{what}: the error names the file: {err}"
        );
        // A count of the whole table takes the removed rows from the part's `meta`.
        assert_eq!(
            db.query("SELECT count() FROM t").expect("count").rows,
            [[Value::UInt64(8)]],
            "{what}"
        );
    }
}
