/*! Correlated cache on the supported analytical engines. */

mod conformance;

use conformance::*;
use coordinator::Connection;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

fn fixture() -> Connection {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE o(id Int64 NULL,   g Int64 NULL,   h Int64 NULL)",
    );
    exec(
        &mut db,
        "INSERT INTO o VALUES (1,1,100),(2,1,100),(3,2,200),(4,NULL,300),(5,NULL,300),(6,2,200)",
    );
    exec(&mut db, "CREATE TABLE dim(g Int64 NULL,   val Int64 NULL)");
    exec(
        &mut db,
        "INSERT INTO dim VALUES (1,10),(1,11),(2,20),(NULL,99)",
    );
    db
}

#[test]
fn correlated_scalar_count_shared_key_and_null_key() {
    let mut db = fixture();
    assert_rows(
        &mut db,
        "SELECT id, (SELECT count(*) FROM dim d WHERE d.g = o.g) FROM o ORDER BY id",
        &[
            vec![int(1), int(2)],
            vec![int(2), int(2)],
            vec![int(3), int(1)],
            vec![int(4), int(0)],
            vec![int(5), int(0)],
            vec![int(6), int(1)],
        ],
    );
}

#[test]
fn correlated_scalar_reads_outer_column_per_row() {
    let mut db = fixture();
    assert_rows(
        &mut db,
        "SELECT id, (SELECT o.g * 100) FROM o ORDER BY id",
        &[
            vec![int(1), int(100)],
            vec![int(2), int(100)],
            vec![int(3), int(200)],
            vec![int(4), null()],
            vec![int(5), null()],
            vec![int(6), int(200)],
        ],
    );
}

#[test]
fn correlated_exists_shared_key_and_null_key() {
    let mut db = fixture();
    assert_rows(
        &mut db,
        "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM dim d WHERE d.g = o.g) ORDER BY id",
        &[vec![int(1)], vec![int(2)], vec![int(3)], vec![int(6)]],
    );
}

#[test]
fn correlated_in_shares_set_but_probes_fresh() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE items(cat Int64 NULL,   price Int64 NULL)",
    );
    exec(&mut db, "INSERT INTO items VALUES (1,10),(1,20),(2,30)");
    exec(
        &mut db,
        "CREATE TABLE ord(id Int64 NULL,   cat Int64 NULL,   p Int64 NULL)",
    );
    exec(
        &mut db,
        "INSERT INTO ord VALUES (1,1,10),(2,1,99),(3,1,20),(4,2,30)",
    );
    assert_rows(
        &mut db,
        "SELECT id FROM ord o WHERE o.p IN (SELECT price FROM items i WHERE i.cat = o.cat) ORDER BY id",
        &[vec![int(1)], vec![int(3)], vec![int(4)]],
    );
}

#[test]
fn correlated_multicolumn_key() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE mc(id Int64 NULL,   g Int64 NULL,   h Int64 NULL)",
    );
    exec(&mut db, "INSERT INTO mc VALUES (1,1,1),(2,1,1),(3,1,2)");
    assert_rows(
        &mut db,
        "SELECT id, (SELECT count(*) FROM mc x WHERE x.g = mc.g AND x.h = mc.h) FROM mc ORDER BY id",
        &[
            vec![int(1), int(2)],
            vec![int(2), int(2)],
            vec![int(3), int(1)],
        ],
    );
}

#[test]
fn correlated_key_is_type_exact() {
    let mut db = mem();

    exec(&mut db, "CREATE TABLE sc(id Int64 NULL,   k Dynamic)");
    exec(&mut db, "INSERT INTO sc VALUES (1, 2), (2, 2.0)");

    assert_rows(
        &mut db,
        "SELECT dynamic_type(k) FROM sc ORDER BY id",
        &[vec![text("UInt8")], vec![text("Float64")]],
    );

    assert_rows(
        &mut db,
        "SELECT id, (SELECT dynamic_type(sc.k)) FROM sc ORDER BY id",
        &[vec![int(1), text("UInt8")], vec![int(2), text("Float64")]],
    );
}

#[test]
fn correlated_nested_subquery_key_threads_grandparent_column() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE o(id Int64 NULL,   g Int64 NULL,   h Int64 NULL)",
    );
    exec(&mut db, "INSERT INTO o VALUES (1,1,10),(2,1,20),(3,1,10)");
    exec(&mut db, "CREATE TABLE d(g Int64 NULL,   v Int64 NULL)");
    exec(&mut db, "INSERT INTO d VALUES (1,10),(1,10),(1,20)");
    assert_rows(
        &mut db,
        "SELECT id, (SELECT count(*) FROM d WHERE d.g = o.g AND d.v = (SELECT o.h)) \
         FROM o ORDER BY id",
        &[
            vec![int(1), int(2)],
            vec![int(2), int(1)],
            vec![int(3), int(2)],
        ],
    );
}

const PERF_QUERY: &str =
    "SELECT count(*) FROM t a WHERE a.k = (SELECT max(k) FROM t b WHERE b.g = a.g)";

fn build_perf_table(db: &mut Connection, n: usize) {
    exec(
        db,
        "CREATE TABLE t(id Int64 PRIMARY KEY,   k Int64 NULL,   g Int64 NULL)",
    );
    let mut i = 0usize;
    while i < n {
        let batch = (n - i).min(1_000);
        let mut sql = String::from("INSERT INTO t(id, k, g) VALUES ");
        for j in 0..batch {
            let id = i + j;
            if j > 0 {
                sql.push(',');
            }
            sql.push_str(&format!("({id},{id},{})", id % 10));
        }
        exec(db, &sql);
        i += batch;
    }
}

fn time_perf_query(n: usize, timeout: Duration) -> Option<Duration> {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let mut db = mem();
        build_perf_table(&mut db, n);
        let start = Instant::now();
        let qr = query(&mut db, PERF_QUERY);
        let elapsed = start.elapsed();
        std::hint::black_box(qr.rows.len());
        let _ = tx.send(elapsed);
    });
    rx.recv_timeout(timeout).ok()
}

#[test]
fn correlated_subquery_completes_and_scales_subquadratically() {
    let timeout = Duration::from_secs(20);
    let sizes = [6_250usize, 12_500, 25_000];
    let mut timings = Vec::new();
    for &n in &sizes {
        let elapsed = time_perf_query(n, timeout).unwrap_or_else(|| {
            panic!(
                "correlated_subquery did NOT finish within {timeout:?} at n={n}: this is the \
                 O(n^2) regression the memo exists to prevent (a low-cardinality correlation \
                 must stay ~linear). Check that context::correlated_memo_eligible still \
                 engages for a read-only, deterministic, correlated subquery."
            )
        });
        eprintln!(
            "correlated_subquery n={n:>6}: {:>8.1} ms",
            elapsed.as_secs_f64() * 1000.0
        );
        timings.push(elapsed.as_secs_f64());
    }

    let base = timings[0].max(0.010);
    let ratio = timings[2] / base;
    eprintln!("correlated_subquery scaling (25_000 / 6_250): {ratio:.1}x (linear ~4x)");
    assert!(
        ratio <= 12.0,
        "correlated_subquery scaling looks quadratic: n x4 but time x{ratio:.1} \
         ({:.1} ms -> {:.1} ms); the memo should keep it ~linear",
        timings[0] * 1000.0,
        timings[2] * 1000.0,
    );
}
