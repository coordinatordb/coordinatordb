/*!
 * The heap a `MemoryStore` table holds (Phase 4, 5.2): its rows take the memory of their
 * columns' encoding, the background compaction gives back the memory of the rows an
 * `ALTER TABLE ... DELETE` removed, and `DROP TABLE` gives back all of it once it commits.
 * A counting allocator measures the heap of every thread, the maintenance pool's too; this
 * binary has one test, so nothing else allocates while it measures.
 */

use std::alloc::{GlobalAlloc, Layout, System};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use coordinator_engine::Engine;
use coordinator_types::Value;

/** Heap bytes allocated and not freed. */
static LIVE: AtomicUsize = AtomicUsize::new(0);

/** The system allocator, counting. */
struct Counting;

// SAFETY: every call is forwarded to the system allocator unchanged; the counter only
// observes the sizes.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: Caller upholds `GlobalAlloc::alloc`'s layout preconditions for `System`.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            LIVE.fetch_add(layout.size(), Ordering::Relaxed);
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
            LIVE.fetch_add(new_size, Ordering::Relaxed);
            LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        }
        new
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

/** A new, empty directory for a database on disk, removed by [`Dir`]'s drop. */
struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "coordinator_memory_memory_{}_{n}",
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

/** The one row of `sql`. */
fn row(db: &mut Box<dyn Engine>, sql: &str) -> Vec<Value> {
    match db
        .query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .rows
        .as_slice()
    {
        [row] => row.clone(),
        other => panic!("{sql}: {other:?}"),
    }
}

/** The rows of the measured table. */
const ROWS: u64 = 200_000;

#[test]
fn a_table_holds_its_columns_compaction_frees_removed_rows_and_drop_frees_all() {
    let dir = Dir::new();
    let mut db = coordinator_engine::open(&dir.0).expect("open on disk");
    run(
        &mut db,
        "CREATE TABLE m(k Int64, s String) ENGINE = MemoryStore",
    );
    run(&mut db, "SELECT count() FROM m");
    let before = LIVE.load(Ordering::Relaxed);
    // Seed literal blocks so their columns are owned only by the measured table.
    for at in (0..ROWS).step_by(10_000) {
        let values = (0..10_000)
            .map(|n| format!("({}, 'value {n}')", at + n))
            .collect::<Vec<_>>()
            .join(",");
        run(&mut db, &format!("INSERT INTO m VALUES {values}"));
    }
    let full = LIVE.load(Ordering::Relaxed);
    // `k` takes 8 bytes a row, `s` its bytes ('value ' and 1 to 4 digits) and a 4-byte `u32` end offset.
    let columns = ROWS * 8
        + ROWS * 4
        + (0..ROWS)
            .map(|n| 6 + (n % 10_000).to_string().len() as u64)
            .sum::<u64>();
    let held = (full - before) as u64;
    assert_eq!(
        row(&mut db, "SELECT count(), sum(k) FROM m"),
        [
            Value::UInt64(ROWS),
            Value::Int64((ROWS * (ROWS - 1) / 2) as i64)
        ]
    );
    // The block holds its columns' bytes and little more: no row is kept as values.
    assert!(
        held >= columns && held <= columns * 5 / 4,
        "held {held}, columns {columns}"
    );
    // Half the rows go; the mutation leaves the block half removed, and plans the
    // compaction that rewrites the block without them on the maintenance pool. The block
    // it replaces is freed once the compaction publishes.
    run(&mut db, "ALTER TABLE m DELETE WHERE k % 2 = 0");
    assert_eq!(
        row(&mut db, "SELECT count() FROM m"),
        [Value::UInt64(ROWS / 2)]
    );
    let deadline = Instant::now() + Duration::from_secs(60);
    let kept = loop {
        let kept = LIVE.load(Ordering::Relaxed).saturating_sub(before) as u64;
        if kept <= held * 6 / 10 {
            break kept;
        }
        assert!(
            Instant::now() < deadline,
            "after the DELETE: held {kept} of {held}"
        );
        std::thread::sleep(Duration::from_millis(5));
    };
    run(&mut db, "DROP TABLE m SYNC");
    let dropped = LIVE.load(Ordering::Relaxed);
    let left = dropped.saturating_sub(before) as u64;
    eprintln!(
        "heap of a MemoryStore table of {ROWS} rows (columns {columns} bytes): {held} bytes; \
         after DELETE of half and compaction {kept}; after DROP {left}"
    );
    assert!(left <= held / 50, "after the DROP: {left} of {held} left");
}
