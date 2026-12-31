/*!
 * `ColumnStore` takes memory by the part, not by the table (Phase 2.3, 2.6, 3): the peak
 * heap of an `INSERT ... SELECT` holds at most `max_insert_batch_rows` rows however many
 * the source gives, a merge holds a granule and a block per input part however many rows
 * the parts hold, and a mutation (`ALTER TABLE ... UPDATE`, `DELETE FROM`) streams its part a
 * granule at a time, holding a `DELETE`'s removals in compressed bitmaps. A counting
 * allocator measures the peak; this binary has one test, so nothing else allocates while
 * it measures.
 */

use std::alloc::{GlobalAlloc, Layout, System};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use coordinator_engine::Engine;
use coordinator_types::Value;

/** Heap bytes allocated and not freed. */
static LIVE: AtomicUsize = AtomicUsize::new(0);
/** The most [`LIVE`] has been since the last [`peak_of`] began. */
static PEAK: AtomicUsize = AtomicUsize::new(0);

/** The system allocator, counting. */
struct Counting;

// SAFETY: every call is forwarded to the system allocator unchanged; the counters only
// observe the sizes.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: Caller upholds `GlobalAlloc::alloc`'s layout preconditions for `System`.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            let live = LIVE.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
            PEAK.fetch_max(live, Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: Caller upholds `GlobalAlloc::dealloc`'s pointer/layout preconditions for `System`.
        unsafe { System.dealloc(ptr, layout) };
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: Caller upholds `GlobalAlloc::realloc`'s preconditions for `System`.
        let new = unsafe { System.realloc(ptr, layout, new_size) };
        if !new.is_null() {
            if new_size >= layout.size() {
                let live = LIVE.fetch_add(new_size - layout.size(), Ordering::Relaxed) + new_size
                    - layout.size();
                PEAK.fetch_max(live, Ordering::Relaxed);
            } else {
                LIVE.fetch_sub(layout.size() - new_size, Ordering::Relaxed);
            }
        }
        new
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

/** The most heap `f` holds above what was live when it began. */
fn peak_of(f: impl FnOnce()) -> usize {
    let base = LIVE.load(Ordering::Relaxed);
    PEAK.store(base, Ordering::Relaxed);
    f();
    PEAK.load(Ordering::Relaxed).saturating_sub(base)
}

/** A new, empty directory for a database on disk, removed by [`Dir`]'s drop. */
struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "coordinator_columnstore_memory_{}_{n}",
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

fn run(db: &mut Box<dyn Engine>, sql: &str) {
    db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/** The peaks of one size of table. */
#[derive(Debug, Clone, Copy)]
struct Peaks {
    /** `INSERT INTO m SELECT * FROM src`, `max_insert_batch_rows` rows a part. */
    insert: usize,
    /**
     * `OPTIMIZE TABLE g FINAL` over four parts of a quarter of the rows each, 1000 rows a
     * granule. The blocks are small, so that the parts of both sizes measured are of
     * many blocks: a part smaller than a block is read in one, and the block a merge holds
     * grows with such a part up to the block size.
     */
    merge: usize,
    /**
     * `ALTER TABLE g UPDATE s = 'updated' WHERE 1` after the merge: every row of its one part.
     * One part at both sizes: the pool mutates parts side by side, so a mutation of a table
     * holds as much as the parts it runs on at once do.
     */
    update: usize,
    /** `DELETE FROM g WHERE k >= 1` after the update: every row of its one part but the first. */
    delete: usize,
}

/** Rows a part of an `INSERT` holds at most in [`measure`]. */
const BLOCK: u64 = 5_000;

/**
 * The peaks for `rows` rows: a columnar source table on disk (a CTE would be held in
 * memory whole), copied into a `ColumnStore` table by `INSERT ... SELECT`, and into another
 * that is then merged, updated, and deleted from.
 */
fn measure(rows: u64) -> Peaks {
    let dir = Dir::new();
    let mut db = coordinator_engine::open(&dir.0).expect("open on disk");
    run(&mut db, "CREATE TABLE src(k Int64, s String)");
    // Keep background merges of `src` out of the global heap peak measured for `m` and `g`.
    run(&mut db, "SYSTEM STOP MERGES src");
    // Ten thousand rows a statement: the numbers 0..9999 as a product of 0..99 with itself
    // (a recursive CTE stops at a depth of 1000). The keys are the row numbers shuffled.
    assert_eq!(rows % 10_000, 0);
    for at in (0..rows).step_by(10_000) {
        run(
            &mut db,
            &format!(
                "INSERT INTO src SELECT ({at} + n) * 7919 % {rows}, 'value ' || to_string(n) FROM \
             (WITH RECURSIVE c(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM c WHERE n < 99) SELECT a.n * 100 + b.n AS n FROM c AS a, c AS b)"
            ),
        );
    }
    // Bound source-scan worker count so peak reflects one INSERT block rather than `src` part count.
    run(&mut db, "SET max_workers = 1");
    run(
        &mut db,
        &format!(
            "CREATE TABLE m(k Int64, s String) ENGINE = ColumnStore ORDER BY k \
         SETTINGS max_insert_batch_rows = {BLOCK}, part_limit = 100000"
        ),
    );
    // The parts of `m` would merge in the background, beside the statements measured.
    run(&mut db, "SYSTEM STOP MERGES m");
    // Four equal parts: fewer than a background merge takes, so only `OPTIMIZE` merges them.
    run(
        &mut db,
        &format!(
            "CREATE TABLE g(k Int64, s String) ENGINE = ColumnStore ORDER BY k \
         SETTINGS max_insert_batch_rows = {}, index_step = 1000, min_compression_block_size = 4096, \
         max_compression_block_size = 16384",
            rows / 4
        ),
    );
    run(&mut db, "INSERT INTO g SELECT * FROM src");
    let insert = peak_of(|| run(&mut db, "INSERT INTO m SELECT * FROM src"));
    let merge = peak_of(|| run(&mut db, "OPTIMIZE TABLE g FINAL"));
    let count = db.query("SELECT count() FROM g").expect("count").rows;
    assert_eq!(count, [[Value::UInt64(rows)]]);
    let update = peak_of(|| {
        run(
            &mut db,
            "ALTER TABLE g UPDATE s = 'updated' WHERE 1 SETTINGS wait_for_mutations = 2",
        )
    });
    let delete = peak_of(|| run(&mut db, "DELETE FROM g WHERE k >= 1"));
    let count = |db: &mut Box<dyn Engine>, sql: &str| match db
        .query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .rows
        .as_slice()
    {
        [row] => row.clone(),
        other => panic!("{sql}: {other:?}"),
    };
    assert_eq!(
        count(&mut db, "SELECT count(), min(k), min(s), max(s) FROM g"),
        [
            Value::UInt64(1),
            Value::Int64(0),
            Value::String(b"updated".to_vec().into()),
            Value::String(b"updated".to_vec().into()),
        ]
    );
    Peaks {
        insert,
        merge,
        update,
        delete,
    }
}

#[test]
fn inserts_merges_deletes_and_updates_hold_memory_by_the_part_not_by_the_table() {
    let small = measure(20_000);
    let large = measure(80_000);
    eprintln!("peak heap: 20000 rows {small:?}, 80000 rows {large:?}");
    // Four times the rows: an INSERT holds the same block, a merge the same granules and
    // blocks. A quarter more covers what does grow a little (the state record, a
    // vector's doubling) and stays far below the fourfold a buffered table would show.
    assert!(
        large.insert <= small.insert * 5 / 4,
        "INSERT: {small:?} -> {large:?}"
    );
    assert!(
        large.merge <= small.merge * 5 / 4,
        "merge: {small:?} -> {large:?}"
    );
    // An UPDATE holds a granule of the column it writes (its WHERE reads no other); a DELETE
    // a granule of the key (its WHERE reads no other column) and its removals, one bitmap
    // container uncompressed at a time.
    assert!(
        large.update <= small.update * 5 / 4,
        "UPDATE: {small:?} -> {large:?}"
    );
    assert!(
        large.delete <= small.delete * 5 / 4,
        "DELETE: {small:?} -> {large:?}"
    );
}
