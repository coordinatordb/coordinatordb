/*! Performance, peak-memory and restart benchmarks for ColumnStore and MemoryStore. */

use coordinator::{Connection, Value};
use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

/**
 * Sizes the scalability sweep. The top size is where an O(n^2) plan or a
 * per-statement whole-database copy separates from a streaming, index-aware one.
 */
const SIZES: &[usize] = &[1_000, 10_000, 100_000, 1_000_000];

// --- heap-allocation probe (counts live and peak bytes) ----------------------

/**
 * Global allocator that forwards to [`System`] and, while [`COUNTING`], tracks live and
 * peak heap bytes.
 */
struct CountingAlloc;
/**
 * Whether [`CountingAlloc`] counts: from the start of the process until [`run_rows`]
 * turns it off for the timing pass. It is never turned on again, so no block allocated
 * uncounted is subtracted from [`LIVE`].
 */
static COUNTING: AtomicBool = AtomicBool::new(true);
/** Heap bytes currently allocated through [`CountingAlloc`]. */
static LIVE: AtomicUsize = AtomicUsize::new(0);
/** Highest [`LIVE`] value since the last [`reset_peak_heap`]. */
static PEAK: AtomicUsize = AtomicUsize::new(0);

// SAFETY: Every allocation call is delegated unchanged to `System`; atomic counters only track sizes.
unsafe impl GlobalAlloc for CountingAlloc {
    /**
     * Allocate through [`System`] and, while [`COUNTING`], add `layout.size()` to
     * [`LIVE`], raising [`PEAK`] if needed. A failed (null) allocation is not counted.
     *
     * # Safety
     *
     * Same contract as [`GlobalAlloc::alloc`]: `layout` must have a non-zero size.
     */
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: Caller upholds `GlobalAlloc::alloc`'s layout preconditions for `System`.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() && COUNTING.load(Ordering::Relaxed) {
            let now = LIVE.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
            PEAK.fetch_max(now, Ordering::Relaxed);
        }
        ptr
    }
    /**
     * While [`COUNTING`], subtract `layout.size()` from [`LIVE`]; free the block through
     * [`System`].
     *
     * # Safety
     *
     * Same contract as [`GlobalAlloc::dealloc`]: `ptr` must have been returned by
     * [`alloc`](CountingAlloc::alloc) on this allocator with this same `layout`, and
     * not freed already.
     */
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        if COUNTING.load(Ordering::Relaxed) {
            LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        }
        // SAFETY: Caller upholds `GlobalAlloc::dealloc`'s pointer/layout preconditions for `System`.
        unsafe { System.dealloc(ptr, layout) };
    }
}

/** Installs [`CountingAlloc`] for the whole bench process. */
#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

/** Restart peak tracking from the current live heap size. */
fn reset_peak_heap() {
    PEAK.store(LIVE.load(Ordering::Relaxed), Ordering::Relaxed);
}
/** Peak heap bytes since the last [`reset_peak_heap`]. */
fn peak_heap_bytes() -> usize {
    PEAK.load(Ordering::Relaxed)
}

/**
 * Process peak resident set, in KiB, from `/proc/self/status` (`VmHWM`), or 0 when
 * that file or line is missing. It is process-monotonic, so it reads as "peak so
 * far"; isolate per-workload peaks by running each in controlled conditions.
 */
fn peak_rss_kib() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmHWM:") {
            return rest
                .split_whitespace()
                .next()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
        }
    }
    0
}

// --- workload construction + queries -----------------------------------------

/**
 * Build a table of `n` rows: `t(id Int64, k Int64, v String, g Int64)`
 * inserted in batches so data-gen itself stays linear.
 */
fn build(db: &mut Connection, n: usize) {
    db.execute(
        "CREATE TABLE t(id Int64, k Int64 NULL, v String NULL, g Int64 NULL) ENGINE = MemoryStore",
    )
    .unwrap();
    let mut i = 0usize;
    while i < n {
        let batch = (n - i).min(1_000);
        let mut sql = String::from("INSERT INTO t(id, k, v, g) VALUES ");
        for j in 0..batch {
            let id = i + j;
            if j > 0 {
                sql.push(',');
            }
            sql.push_str(&format!("({id},{},'r{id}',{})", id % 977, id % 10));
        }
        db.execute(&sql).unwrap();
        i += batch;
    }
}

/**
 * Build a table of `n` rows with a `LowCardinality(String)` column of 100 distinct
 * values, inserted in batches of 1000, so every insert goes through the column's
 * dictionary.
 */
fn build_low_cardinality(db: &mut Connection, n: usize) {
    db.execute("CREATE TABLE lc(id Int64 PRIMARY KEY, s LowCardinality(String))")
        .unwrap();
    let mut i = 0usize;
    while i < n {
        let batch = (n - i).min(1_000);
        let mut sql = String::from("INSERT INTO lc(id, s) VALUES ");
        for j in 0..batch {
            let id = i + j;
            if j > 0 {
                sql.push(',');
            }
            sql.push_str(&format!("({id},'s{}')", id % 100));
        }
        db.execute(&sql).unwrap();
        i += batch;
    }
}

/**
 * The `ColumnStore` table of [`build`]'s columns, sorted by `id`. A `{settings}` in the
 * text stands for the `SETTINGS` clause, empty for the defaults.
 */
const MC_TABLE: &str = "CREATE TABLE mc(id Int64, k Int64 NULL, v String NULL, g Int64 NULL) ENGINE = ColumnStore ORDER BY id {settings}";

/**
 * Build a `ColumnStore` table `mc` of the `n` rows of [`build`], in batches of 1000
 * rows, each an autocommit statement and a part, merged in the background meanwhile as
 * the table's defaults ask.
 */
fn build_columnstore_batches(db: &mut Connection, n: usize) {
    db.execute(&MC_TABLE.replace("{settings}", "")).unwrap();
    let mut i = 0usize;
    while i < n {
        let batch = (n - i).min(1_000);
        let mut sql = String::from("INSERT INTO mc(id, k, v, g) VALUES ");
        for j in 0..batch {
            let id = i + j;
            if j > 0 {
                sql.push(',');
            }
            sql.push_str(&format!("({id},{},'r{id}',{})", id % 977, id % 10));
        }
        db.execute(&sql).unwrap();
        i += batch;
    }
}

/** The `MemoryStore` table of [`build`]'s columns. */
const MEM_TABLE: &str =
    "CREATE TABLE mem(id Int64, k Int64 NULL, v String NULL, g Int64 NULL) ENGINE = MemoryStore";

/**
 * Build a `MemoryStore` table `mem` of the `n` rows of [`build`], in batches of 1000 rows,
 * each an autocommit statement and a block.
 */
fn build_memory_batches(db: &mut Connection, n: usize) {
    db.execute(MEM_TABLE).unwrap();
    let mut i = 0usize;
    while i < n {
        let batch = (n - i).min(1_000);
        let mut sql = String::from("INSERT INTO mem(id, k, v, g) VALUES ");
        for j in 0..batch {
            let id = i + j;
            if j > 0 {
                sql.push(',');
            }
            sql.push_str(&format!("({id},{},'r{id}',{})", id % 977, id % 10));
        }
        db.execute(&sql).unwrap();
        i += batch;
    }
}

/** Fill a table with the requested number of rows. */
type TableBuilder = fn(&mut Connection, usize);

/** The insert shapes: the build of each table, timed as a whole. */
const INSERTS: &[(&str, TableBuilder)] = &[
    ("mc_insert_low_cardinality", build_low_cardinality),
    ("mc_insert_batches", build_columnstore_batches),
    ("mem_insert_batches", build_memory_batches),
];

/**
 * Build the `n` rows of [`build`] as the `ColumnStore` table `mc`, one part (an
 * `INSERT ... SELECT`, of fewer rows than `max_insert_batch_rows`), and drop the source table
 * they came from.
 */
fn build_columnstore(db: &mut Connection, n: usize) {
    build(db, n);
    db.execute(&MC_TABLE.replace("{settings}", "")).unwrap();
    db.execute("INSERT INTO mc SELECT id, k, v, g FROM t")
        .unwrap();
    db.execute("DROP TABLE t SYNC").unwrap();
}

/**
 * Build the `n` rows of [`build`] as the `MemoryStore` table `mem`, one block (an
 * `INSERT ... SELECT`), and drop the source table they came from.
 */
fn build_memory(db: &mut Connection, n: usize) {
    build(db, n);
    db.execute(MEM_TABLE).unwrap();
    db.execute("INSERT INTO mem SELECT id, k, v, g FROM t")
        .unwrap();
    db.execute("DROP TABLE t SYNC").unwrap();
}

/**
 * The read shapes measured on every engine, `{t}` standing for the table: [`build`]'s
 * [`build_columnstore`]'s `ColumnStore` table `mc` and
 * [`build_memory`]'s `MemoryStore` table `mem`, of the same rows. Whole columns, groups, and
 * the sorting key (`id`; a `MemoryStore` table has no sorting key, so it scans).
 */
const COMPARED: &[(&str, &str)] = &[
    ("full_scan", "SELECT sum(g), count(v) FROM {t}"),
    ("group_by", "SELECT g, count(*) FROM {t} GROUP BY g"),
    ("key_point", "SELECT v FROM {t} WHERE id = 500"),
    (
        "key_range",
        "SELECT count(*), sum(g) FROM {t} WHERE id BETWEEN 400 AND 1400",
    ),
    (
        "filter",
        "SELECT count(*) FROM {t} WHERE k BETWEEN 100 AND 200",
    ),
    (
        "equi_join",
        "SELECT count(*) FROM {t} a JOIN {t} b ON a.k = b.k",
    ),
    (
        "correlated_subquery",
        "SELECT count(*) FROM {t} a WHERE a.k = (SELECT max(k) FROM {t} b WHERE b.g = a.g)",
    ),
];

/** Measure the build of an `n`-row table by `build` into a new in-memory database. */
fn measure_build(build: TableBuilder, n: usize) -> Option<(f64, usize)> {
    catch_unwind(AssertUnwindSafe(|| {
        let mut db = Connection::open_in_memory().expect("open_in_memory");
        reset_peak_heap();
        let start = Instant::now();
        build(&mut db, n);
        (start.elapsed().as_secs_f64() * 1000.0, peak_heap_bytes())
    }))
    .ok()
}

/** Measure one query over the `n`-row table `build` makes, excluding the setup. */
fn measure_built(build: TableBuilder, query: &str, n: usize) -> Option<(f64, usize)> {
    catch_unwind(AssertUnwindSafe(|| {
        let mut db = Connection::open_in_memory().expect("open_in_memory");
        build(&mut db, n);
        reset_peak_heap();
        let start = Instant::now();
        let result = db.query(query).expect("query");
        let elapsed = start.elapsed().as_secs_f64() * 1000.0;
        std::hint::black_box(result.rows.len());
        (elapsed, peak_heap_bytes())
    }))
    .ok()
}

/**
 * Mutations on [`build_columnstore`]'s table: 10% of the rows changed through a
 * non-key column or deleted, and a lightweight delete of a range of the key. The update
 * waits for its mutation so the measured time and peak heap cover the work itself.
 */
const MC_WRITES: &[(&str, &str)] = &[
    (
        "mc_update_10pct",
        "ALTER TABLE mc UPDATE v = 'u' WHERE g = 3 SETTINGS wait_for_mutations = 2",
    ),
    ("mc_delete_10pct", "DELETE FROM mc WHERE g = 5"),
    (
        "mc_delete_key_range",
        "DELETE FROM mc WHERE id BETWEEN 400 AND 1400",
    ),
];

/**
 * The write shapes on [`build_memory`]'s table: 10% of the rows changed or
 * deleted, and half of them deleted, which leaves the block half removed, so the commit
 * plans the compaction that rewrites it without them on the maintenance pool; the
 * compaction is not part of the statement's time, and the connection closes before it
 * is published.
 */
const MEM_WRITES: &[(&str, &str)] = &[
    (
        "mem_update_10pct",
        "ALTER TABLE mem UPDATE v = 'u' WHERE g = 3",
    ),
    ("mem_delete_10pct", "ALTER TABLE mem DELETE WHERE g = 5"),
    ("mem_delete_half", "ALTER TABLE mem DELETE WHERE g < 5"),
];

/** Measure one write statement over the `n`-row table `build` makes, excluding the setup. */
fn measure_built_write(build: TableBuilder, statement: &str, n: usize) -> Option<(f64, usize)> {
    catch_unwind(AssertUnwindSafe(|| {
        let mut db = Connection::open_in_memory().expect("open_in_memory");
        build(&mut db, n);
        reset_peak_heap();
        let start = Instant::now();
        db.execute(statement).expect("statement");
        (start.elapsed().as_secs_f64() * 1000.0, peak_heap_bytes())
    }))
    .ok()
}

/**
 * Measure `INSERT INTO mc SELECT ... FROM t` of [`build`]'s `n` rows into a `ColumnStore`
 * table: the source is streamed into parts of `max_insert_batch_rows` rows.
 */
fn measure_columnstore_insert_select(n: usize) -> Option<(f64, usize)> {
    catch_unwind(AssertUnwindSafe(|| {
        let mut db = Connection::open_in_memory().expect("open_in_memory");
        build(&mut db, n);
        db.execute(&MC_TABLE.replace("{settings}", "")).unwrap();
        reset_peak_heap();
        let start = Instant::now();
        db.execute("INSERT INTO mc SELECT id, k, v, g FROM t")
            .expect("insert");
        (start.elapsed().as_secs_f64() * 1000.0, peak_heap_bytes())
    }))
    .ok()
}

/**
 * Measure `INSERT INTO mem SELECT ... FROM t` of [`build`]'s `n` rows into a `MemoryStore`
 * table: one block, made at the end of the statement.
 */
fn measure_memory_insert_select(n: usize) -> Option<(f64, usize)> {
    catch_unwind(AssertUnwindSafe(|| {
        let mut db = Connection::open_in_memory().expect("open_in_memory");
        build(&mut db, n);
        db.execute(MEM_TABLE).unwrap();
        reset_peak_heap();
        let start = Instant::now();
        db.execute("INSERT INTO mem SELECT id, k, v, g FROM t")
            .expect("insert");
        (start.elapsed().as_secs_f64() * 1000.0, peak_heap_bytes())
    }))
    .ok()
}

/** Measure one Memory INSERT SELECT whose destination belongs to an on-disk database. */
fn measure_persistent_memory_insert_select(n: usize) -> Option<(f64, usize)> {
    catch_unwind(AssertUnwindSafe(|| {
        let path = std::env::temp_dir().join(format!(
            "coordinator-workloads-persistent-memory-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        let mut db = Connection::open(&path).expect("open");
        db.execute(
            "CREATE TEMPORARY TABLE t(id Int64, k Int64 NULL, v String NULL, g Int64 NULL) ENGINE = MemoryStore",
        )
        .unwrap();
        let mut i = 0usize;
        while i < n {
            let batch = (n - i).min(1_000);
            let mut sql = String::from("INSERT INTO t(id, k, v, g) VALUES ");
            for j in 0..batch {
                let id = i + j;
                if j > 0 {
                    sql.push(',');
                }
                sql.push_str(&format!("({id},{},'r{id}',{})", id % 977, id % 10));
            }
            db.execute(&sql).unwrap();
            i += batch;
        }
        db.execute(MEM_TABLE).unwrap();
        reset_peak_heap();
        let start = Instant::now();
        db.execute("INSERT INTO mem SELECT id, k, v, g FROM t")
            .expect("insert");
        let measured = (start.elapsed().as_secs_f64() * 1000.0, peak_heap_bytes());
        drop(db);
        let _ = std::fs::remove_dir_all(&path);
        measured
    }))
    .ok()
}

/** Encoded sizes of the two reopen representations, keyed by row count and snapshot use. */
fn reopen_sizes() -> &'static Mutex<BTreeMap<(usize, bool), u64>> {
    static SIZES: OnceLock<Mutex<BTreeMap<(usize, bool), u64>>> = OnceLock::new();
    SIZES.get_or_init(|| Mutex::new(BTreeMap::new()))
}

/** Locate the one Memory persistence file made by a reopen benchmark. */
fn reopen_file(path: &std::path::Path) -> std::path::PathBuf {
    for prefix in std::fs::read_dir(path.join("store")).expect("store") {
        for table in std::fs::read_dir(prefix.expect("prefix").path()).expect("table directory") {
            let file = table.expect("table").path().join("memory.bin");
            if file.exists() {
                return file;
            }
        }
    }
    panic!("memory.bin not found")
}

/** Measure recovery of the same rows from an uncompacted journal or a snapshot plus one delta. */
fn measure_memory_reopen(n: usize, snapshot: bool) -> Option<(f64, usize)> {
    catch_unwind(AssertUnwindSafe(|| {
        let path = std::env::temp_dir().join(format!(
            "coordinator-workloads-reopen-{}-{n}-{snapshot}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        let mut db = Connection::open(&path).expect("open");
        build_memory_batches(&mut db, n);
        if snapshot {
            db.execute("OPTIMIZE TABLE mem FINAL").expect("snapshot");
        }
        db.execute("INSERT INTO mem SELECT * FROM mem LIMIT 1")
            .expect("tail delta");
        let file_bytes = std::fs::metadata(reopen_file(&path))
            .expect("file size")
            .len();
        reopen_sizes()
            .lock()
            .unwrap()
            .insert((n, snapshot), file_bytes);
        drop(db);
        reset_peak_heap();
        let start = Instant::now();
        let mut reopened = Connection::open(&path).expect("reopen");
        let elapsed = start.elapsed().as_secs_f64() * 1000.0;
        std::hint::black_box(
            reopened
                .query("SELECT count() FROM mem")
                .expect("recovered rows")
                .rows
                .len(),
        );
        let measured = (elapsed, peak_heap_bytes());
        drop(reopened);
        let _ = std::fs::remove_dir_all(&path);
        measured
    }))
    .ok()
}

/**
 * Measure a background merge: `mc` holds [`build`]'s `n` rows as ten parts of interleaved
 * keys, written with its merges stopped; the time is from `SYSTEM START MERGES mc`, which
 * plans the merge of the ten, until the database (in memory, so the connection publishes
 * after a statement of its own) has one part. The heap peak counts the pool's thread too.
 */
fn measure_columnstore_background_merge(n: usize) -> Option<(f64, usize)> {
    catch_unwind(AssertUnwindSafe(|| {
        let mut db = Connection::open_in_memory().expect("open_in_memory");
        build(&mut db, n);
        db.execute(&MC_TABLE.replace("{settings}", "")).unwrap();
        db.execute("SYSTEM STOP MERGES mc").unwrap();
        for part in 0..10 {
            db.execute(&format!(
                "INSERT INTO mc SELECT id, k, v, g FROM t WHERE id % 10 = {part}"
            ))
            .unwrap();
        }
        db.execute("DROP TABLE t SYNC").unwrap();
        reset_peak_heap();
        let start = Instant::now();
        db.execute("SYSTEM START MERGES mc").expect("start merges");
        let one_part = [vec![Value::UInt64(1)]];
        while db
            .query("SELECT count() FROM system.data_parts WHERE table_name = 'mc' AND is_active")
            .expect("parts")
            .rows
            != one_part
        {
            assert!(
                start.elapsed().as_secs() < 300,
                "the background merge did not publish"
            );
            std::thread::yield_now();
        }
        (start.elapsed().as_secs_f64() * 1000.0, peak_heap_bytes())
    }))
    .ok()
}

/**
 * One cell's measurement at a size: `(elapsed_ms, peak_heap_bytes)`, or `None` if it
 * panicked.
 */
type Cell = Box<dyn Fn(usize) -> Option<(f64, usize)>>;

/** Add the row `name` when the optional workload filter matches it. */
fn add_row(
    rows: &mut Vec<(String, Cell)>,
    name: &str,
    run: impl Fn(usize) -> Option<(f64, usize)> + 'static,
) {
    if let Ok(filter) = std::env::var("COORDINATOR_BENCH_FILTER")
        && !name.contains(&filter)
    {
        return;
    }
    rows.push((name.to_owned(), Box::new(run)));
}

/**
 * Measure every row of `rows` at every size and print the table, a row as soon as its
 * cells are measured: one pass over the whole table keeps each cell's peak heap, then
 * [`COUNTING`] goes off and a second pass keeps each cell's time. A cell reads
 * `unimplemented` when either of its runs panicked.
 */
fn run_rows(rows: &[(String, Cell)]) {
    let heaps: Vec<Vec<Option<usize>>> = rows
        .iter()
        .map(|(_, run)| {
            SIZES
                .iter()
                .map(|&n| run(n).map(|(_, heap)| heap))
                .collect()
        })
        .collect();
    COUNTING.store(false, Ordering::Relaxed);
    for ((name, run), heaps) in rows.iter().zip(heaps) {
        print!("{name:<24}");
        for (&n, heap) in SIZES.iter().zip(heaps) {
            match (run(n), heap) {
                (Some((ms, _)), Some(heap)) => {
                    print!("{:>18}", format!("{ms:.1}ms/{}K", heap / 1024))
                }
                _ => print!("{:>18}", "unimplemented"),
            }
        }
        println!();
    }
}

/**
 * Durability round-trip: published data survives a reopen; a rejected block
 * leaves no trace. This check covers a clean restart. Returns `Ok(true)` when the reopened table holds the 3
 * committed rows, `Ok(false)` when it does not, and `Err(())` if the check panicked.
 */
fn durability_roundtrip() -> Result<bool, ()> {
    catch_unwind(AssertUnwindSafe(|| {
        let path = std::env::temp_dir().join(format!("coordinator-bench-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);

        {
            let mut db = Connection::open(&path).expect("open");
            db.execute("CREATE TABLE t(id Int64, v String, CONSTRAINT valid CHECK v != 'dup')")
                .unwrap();
            db.execute("INSERT INTO t VALUES (1,'a'),(2,'b'),(3,'c')")
                .unwrap();
            // The second row violates the constraint before its block is published.
            db.execute("INSERT INTO t VALUES (4,'d'),(1,'dup')")
                .unwrap_err();
        }

        let mut db = Connection::open(&path).expect("reopen");
        let rows = db.query("SELECT count(*) FROM t").expect("query").rows;
        drop(db);
        let _ = std::fs::remove_dir_all(&path);
        // `count(*)` is a UInt64.
        matches!(rows.first().and_then(|r| r.first()), Some(Value::UInt64(3)))
    }))
    .map_err(|_| ())
}

/** Print the scalability table, the durability result, and the process peak RSS. */
fn main() {
    // Silence the default panic message: a panicking workload is already reported as
    // an `unimplemented` cell, so the message would only clutter the table.
    std::panic::set_hook(Box::new(|_| {}));

    println!("scalability (wall-clock ms / peak heap KiB), sizes {SIZES:?}");
    println!(
        "{:<24}{}",
        "workload",
        SIZES.iter().map(|n| format!("{n:>18}")).collect::<String>()
    );
    let mut rows = Vec::new();
    for (name, build) in INSERTS {
        add_row(&mut rows, name, move |n| measure_build(*build, n));
    }
    for (name, query) in COMPARED {
        add_row(&mut rows, &format!("mc_{name}"), move |n| {
            measure_built(build_columnstore, &query.replace("{t}", "mc"), n)
        });
        add_row(&mut rows, &format!("mem_{name}"), move |n| {
            measure_built(build_memory, &query.replace("{t}", "mem"), n)
        });
    }
    add_row(
        &mut rows,
        "mc_insert_select",
        measure_columnstore_insert_select,
    );
    add_row(
        &mut rows,
        "mc_background_merge",
        measure_columnstore_background_merge,
    );
    for (name, statement) in MC_WRITES {
        add_row(&mut rows, name, move |n| {
            measure_built_write(build_columnstore, statement, n)
        });
    }
    add_row(&mut rows, "mem_insert_select", measure_memory_insert_select);
    add_row(
        &mut rows,
        "mem_persistent_insert_select",
        measure_persistent_memory_insert_select,
    );
    for (name, statement) in MEM_WRITES {
        add_row(&mut rows, name, move |n| {
            measure_built_write(build_memory, statement, n)
        });
    }
    add_row(&mut rows, "mem_reopen_journal", |n| {
        measure_memory_reopen(n, false)
    });
    add_row(&mut rows, "mem_reopen_snapshot", |n| {
        measure_memory_reopen(n, true)
    });
    run_rows(&rows);
    println!("\nMemory reopen encoded files (rows: journal bytes, snapshot+tail bytes):");
    for (&n, sizes) in SIZES.iter().map(|n| {
        let sizes = reopen_sizes().lock().unwrap();
        let journal = sizes.get(&(*n, false)).copied();
        let snapshot = sizes.get(&(*n, true)).copied();
        (n, (journal, snapshot))
    }) {
        if let (Some(journal), Some(snapshot)) = sizes {
            println!("{n}: {journal}, {snapshot}");
        }
    }

    print!(
        "\ndurability round-trip (published data survives reopen, rejected block leaves no trace): "
    );
    match durability_roundtrip() {
        Ok(true) => println!("ok"),
        Ok(false) => println!("FAIL (recovered state wrong)"),
        Err(()) => println!("unimplemented"),
    }

    let _ = std::panic::take_hook();
    println!("\nprocess peak RSS: {} KiB", peak_rss_kib());
}
