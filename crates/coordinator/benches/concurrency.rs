/*! Parallel-reader throughput and query latency on ColumnStore and MemoryStore. */

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use coordinator::Connection;

/** How long each cell runs. */
const SECONDS: f64 = 2.0;

/** The reader thread counts measured. */
const THREADS: &[usize] = &[1, 2, 4, 8, 12];

/** The rows of each table. */
const ROWS: u64 = 200_000;

/** The rows of each table of the one-query table. */
const QUERY_ROWS: u64 = 1_000_000;

/** The runs of each cell of the one-query table, of which it reports the median. */
const RUNS: usize = 5;

/** The statements of the one-query table. */
const QUERIES: &[(&str, &str)] = &[
    ("mc_full_scan", "SELECT sum(g), count(v) FROM mc"),
    ("mc_filter", "SELECT count(), sum(g) FROM mc WHERE k < 100"),
    (
        "mc_group_by",
        "SELECT k, count(), sum(id) FROM mc GROUP BY k",
    ),
    ("mc_rows", "SELECT id, v FROM mc WHERE k = 5"),
    ("mc_top_10", "SELECT id, v FROM mc ORDER BY v DESC LIMIT 10"),
    ("mem_full_scan", "SELECT sum(g), count(v) FROM mem"),
    (
        "mem_group_by",
        "SELECT k, count(), sum(id) FROM mem GROUP BY k",
    ),
    (
        "mem_top_10",
        "SELECT id, v FROM mem ORDER BY v DESC LIMIT 10",
    ),
];

/**
 * The query shapes, `{id}` standing for a key each query draws: a point read by key of
 * each engine, and a scan with a filter and an aggregate of each engine.
 */
const SHAPES: &[(&str, &str)] = &[
    ("mc_point", "SELECT v FROM mc WHERE id = {id}"),
    ("mem_point", "SELECT v FROM mem WHERE id = {id}"),
    ("mc_scan", "SELECT count(), sum(g) FROM mc WHERE k < 100"),
    ("mem_scan", "SELECT count(), sum(g) FROM mem WHERE k < 100"),
];

/**
 * Create the database at `path` with [`ROWS`] rows in `mc` and `mem`.
 *
 * # Returns
 *
 * A connection the caller keeps open: the rows of `mem` live while one does.
 */
fn build(path: &Path) -> Connection {
    let mut db = Connection::open(path).expect("open");
    fill(&mut db, ROWS);
    db
}

/** Create `mc` (one part) and `mem` in `db`, each with `rows` rows. */
fn fill(db: &mut Connection, rows: u64) {
    db.execute("CREATE TEMPORARY TABLE t(id Int64, k Int64, v String, g Int64)")
        .expect("t");
    let mut id = 0u64;
    while id < rows {
        let batch = (rows - id).min(5_000);
        let rows: Vec<String> = (id..id + batch)
            .map(|i| format!("({i}, {}, 'r{i}', {})", i % 977, i % 10))
            .collect();
        db.execute(&format!("INSERT INTO t VALUES {}", rows.join(",")))
            .expect("rows");
        id += batch;
    }
    db.execute(
        "CREATE TABLE mc(id Int64, k Int64, v String, g Int64) ENGINE = ColumnStore ORDER BY id",
    )
    .expect("mc");
    // One part: fewer rows than `max_insert_batch_rows`.
    db.execute("INSERT INTO mc SELECT * FROM t")
        .expect("mc rows");
    db.execute("CREATE TABLE mem(id Int64, k Int64, v String, g Int64) ENGINE = MemoryStore")
        .expect("mem");
    db.execute("INSERT INTO mem SELECT * FROM t")
        .expect("mem rows");
    db.execute("DROP TEMPORARY TABLE t")
        .expect("source removed");
}

/** The median time of [`RUNS`] runs of `query` on `db` with `threads` threads, in ms. */
fn time_query(db: &mut Connection, query: &str, threads: usize) -> f64 {
    let sql = format!("{query} SETTINGS max_workers = {threads}");
    let mut times: Vec<f64> = (0..RUNS)
        .map(|_| {
            let start = Instant::now();
            std::hint::black_box(db.query(&sql).expect("query").rows.len());
            start.elapsed().as_secs_f64() * 1000.0
        })
        .collect();
    times.sort_by(f64::total_cmp);
    times[RUNS / 2]
}

/** A small deterministic generator of keys, one per thread. */
fn next_key(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state % ROWS
}

/**
 * Run `query` on `threads` reader threads for [`SECONDS`], with one writer thread too
 * when `writer` is set.
 *
 * # Returns
 *
 * The readers' queries per second, and the writer's completed two-table steps per second (0 without
 * one).
 */
fn measure(
    path: &Path,
    query: &str,
    threads: usize,
    writer: bool,
    next_id: &AtomicU64,
) -> (f64, f64) {
    let stop = AtomicBool::new(false);
    let reads = AtomicU64::new(0);
    let writes = AtomicU64::new(0);
    let start = Instant::now();
    std::thread::scope(|scope| {
        for thread in 0..threads {
            let (stop, reads) = (&stop, &reads);
            scope.spawn(move || {
                let mut db = Connection::open(path).expect("reader");
                let mut state = 0x9E37_79B9_7F4A_7C15u64 ^ (thread as u64 + 1);
                let mut n = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let sql = query.replace("{id}", &next_key(&mut state).to_string());
                    std::hint::black_box(db.query(&sql).expect("read").rows.len());
                    n += 1;
                }
                reads.fetch_add(n, Ordering::Relaxed);
            });
        }
        if writer {
            let (stop, writes) = (&stop, &writes);
            scope.spawn(move || {
                let mut db = Connection::open(path).expect("writer");
                while !stop.load(Ordering::Relaxed) {
                    let id = next_id.fetch_add(1, Ordering::Relaxed);
                    let row = format!("({id}, {}, 'w{id}', {})", id % 977, id % 10);
                    db.execute(&format!(
                        "INSERT INTO mc VALUES {row}; INSERT INTO mem VALUES {row}"
                    ))
                    .expect("write");
                    writes.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        std::thread::sleep(Duration::from_secs_f64(SECONDS));
        stop.store(true, Ordering::Relaxed);
    });
    let elapsed = start.elapsed().as_secs_f64();
    (
        reads.load(Ordering::Relaxed) as f64 / elapsed,
        writes.load(Ordering::Relaxed) as f64 / elapsed,
    )
}

/** Measure independent Memory writers sharing the database group-commit queue. */
fn grouped_memory_writes(path: &Path) {
    let mut setup = Connection::open(path).expect("group setup");
    for table in 0..4 {
        setup
            .execute(&format!(
                "CREATE TABLE IF NOT EXISTS g{table}(id Int64, k Int64, v String, g Int64) ENGINE = MemoryStore"
            ))
            .expect("group table");
    }
    drop(setup);
    let stop = AtomicBool::new(false);
    let writes = AtomicU64::new(0);
    let start = Instant::now();
    std::thread::scope(|scope| {
        for table in 0..4 {
            let (stop, writes) = (&stop, &writes);
            scope.spawn(move || {
                let mut db = Connection::open(path).expect("group writer");
                let mut id = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    db.execute(&format!(
                        "INSERT INTO g{table} VALUES ({id}, {}, 'w{id}', {})",
                        id % 977,
                        id % 10
                    ))
                    .expect("group insert");
                    id += 1;
                    writes.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        std::thread::sleep(Duration::from_secs_f64(SECONDS));
        stop.store(true, Ordering::Relaxed);
    });
    println!(
        "\nMemory grouped sync: {:.1} independent inserts/s across 4 writers",
        writes.load(Ordering::Relaxed) as f64 / start.elapsed().as_secs_f64()
    );
}

/** Measure reader latency while OPTIMIZE repeatedly replaces the MemoryStore snapshot. */
fn snapshot_reader_latency(path: &Path) {
    let stop = AtomicBool::new(false);
    let compactions = AtomicU64::new(0);
    let latencies = (0..4)
        .map(|_| std::sync::Mutex::new(Vec::new()))
        .collect::<Vec<_>>();
    std::thread::scope(|scope| {
        for samples in &latencies {
            let stop = &stop;
            scope.spawn(move || {
                let mut db = Connection::open(path).expect("snapshot reader");
                while !stop.load(Ordering::Relaxed) {
                    let start = Instant::now();
                    std::hint::black_box(
                        db.query("SELECT count(), sum(g) FROM mem WHERE k < 100")
                            .expect("snapshot read")
                            .rows
                            .len(),
                    );
                    samples
                        .lock()
                        .unwrap()
                        .push(start.elapsed().as_secs_f64() * 1000.0);
                }
            });
        }
        let (stop, compactions) = (&stop, &compactions);
        scope.spawn(move || {
            let mut db = Connection::open(path).expect("snapshot writer");
            while !stop.load(Ordering::Relaxed) {
                db.execute("OPTIMIZE TABLE mem FINAL").expect("snapshot");
                compactions.fetch_add(1, Ordering::Relaxed);
            }
        });
        std::thread::sleep(Duration::from_secs_f64(SECONDS));
        stop.store(true, Ordering::Relaxed);
    });
    let mut samples = latencies
        .into_iter()
        .flat_map(|samples| samples.into_inner().unwrap())
        .collect::<Vec<_>>();
    samples.sort_by(f64::total_cmp);
    let percentile = |p: f64| samples[((samples.len() - 1) as f64 * p) as usize];
    println!(
        "Memory readers during compaction: {:.3} ms median, {:.3} ms p95, {:.3} ms max; {} compactions",
        percentile(0.5),
        percentile(0.95),
        samples[samples.len() - 1],
        compactions.load(Ordering::Relaxed)
    );
}

/** Print the table: per shape and writer mode, the readers' queries per second by threads. */
fn main() {
    let path: PathBuf =
        std::env::temp_dir().join(format!("coordinator-concurrency-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    let keep = build(&path);
    let next_id = AtomicU64::new(ROWS);
    println!("parallel readers: queries/s of all readers ({ROWS} rows, {SECONDS} s per cell)");
    println!(
        "{:<24}{}{:>12}",
        "shape",
        THREADS
            .iter()
            .map(|n| format!("{n:>12}"))
            .collect::<String>(),
        "writer steps/s"
    );
    for (name, query) in SHAPES {
        for writer in [false, true] {
            let label = if writer {
                format!("{name}+writer")
            } else {
                name.to_string()
            };
            print!("{label:<24}");
            let mut writer_rate = Vec::new();
            for &threads in THREADS {
                let (reads, writes) = measure(&path, query, threads, writer, &next_id);
                print!("{reads:>12.0}");
                writer_rate.push(writes);
            }
            if writer {
                let mean = writer_rate.iter().sum::<f64>() / writer_rate.len() as f64;
                print!("{mean:>12.1}");
            }
            println!();
        }
    }
    grouped_memory_writes(&path);
    snapshot_reader_latency(&path);
    drop(keep);
    let _ = std::fs::remove_dir_all(&path);

    let mut db = Connection::open_in_memory().expect("in memory");
    fill(&mut db, QUERY_ROWS);
    println!();
    println!(
        "one query on many threads: ms per statement by max_workers ({QUERY_ROWS} rows, median of {RUNS})"
    );
    println!(
        "{:<24}{}",
        "query",
        THREADS
            .iter()
            .map(|n| format!("{n:>12}"))
            .collect::<String>()
    );
    for (name, query) in QUERIES {
        print!("{name:<24}");
        for &threads in THREADS {
            print!("{:>12.1}", time_query(&mut db, query, threads));
        }
        println!();
    }
}
