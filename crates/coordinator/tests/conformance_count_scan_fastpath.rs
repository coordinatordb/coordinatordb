/*! Counts equal independently materialized scans across engine, key and block shapes. */

use coordinator::{Connection, Value};

fn count_of(db: &mut Connection, sql: &str) -> i64 {
    let rows = db.query(sql).expect("count query runs").rows;
    assert_eq!(
        rows.len(),
        1,
        "a scalar count(*) yields exactly one row: {sql}"
    );
    match rows[0][0] {
        Value::UInt64(n) => i64::try_from(n).expect("a count within i64"),
        ref other => panic!("count(*) must be a UInt64, got {other:?} for {sql}"),
    }
}

fn rowcount(db: &mut Connection, sql: &str) -> i64 {
    db.query(sql).expect("row query runs").rows.len() as i64
}

#[derive(Clone, Copy)]
enum Kind {
    Unsorted,

    Sorted,

    Memory,
}

fn create(kind: Kind) -> Connection {
    let mut db = Connection::open_in_memory().unwrap();
    let ddl = match kind {
        Kind::Unsorted => "CREATE TABLE t(id Int64 NULL,   pad String NULL)",
        Kind::Sorted => "CREATE TABLE t(id Int64 PRIMARY KEY,   pad String NULL)",
        Kind::Memory => "CREATE TABLE t(id Int64,   pad String NULL) ENGINE = MemoryStore",
    };
    db.execute("SET wait_for_mutations = 2").unwrap();
    db.execute(ddl).unwrap();
    db
}

fn fill(db: &mut Connection, n: i64, pad: &str) {
    const CHUNK: i64 = 400;
    let mut lo = 1;
    while lo <= n {
        let hi = (lo + CHUNK - 1).min(n);
        let mut sql = String::from("INSERT INTO t(id,pad) VALUES ");
        for id in lo..=hi {
            if id > lo {
                sql.push(',');
            }
            sql.push_str(&format!("({id},'{pad}')"));
        }
        db.execute(&sql).expect("bulk insert runs");
        lo = hi + 1;
    }
}

fn assert_full_count(db: &mut Connection, expected: i64) {
    let fast = count_of(db, "SELECT count(*) FROM t");
    let materialized = rowcount(db, "SELECT id FROM t");
    assert_eq!(
        fast, expected,
        "fast count(*) must equal the known row count"
    );
    assert_eq!(
        fast, materialized,
        "fast count(*) must equal the materialized drain"
    );
}

fn wide_pad() -> String {
    "x".repeat(80)
}

#[test]
fn unsorted_full_scan_count_matches_across_sizes() {
    let pad = wide_pad();
    for n in [0i64, 1, 5, 37, 2000] {
        let mut db = create(Kind::Unsorted);
        fill(&mut db, n, &pad);
        assert_full_count(&mut db, n);
    }
}

#[test]
fn sorted_full_scan_count_matches_across_sizes() {
    let pad = wide_pad();
    for n in [0i64, 1, 5, 37, 2000] {
        let mut db = create(Kind::Sorted);
        fill(&mut db, n, &pad);
        assert_full_count(&mut db, n);
    }
}

#[test]
fn memory_full_scan_count_matches_across_sizes() {
    let pad = wide_pad();
    for n in [0i64, 1, 5, 37, 2000] {
        let mut db = create(Kind::Memory);
        fill(&mut db, n, &pad);
        assert_full_count(&mut db, n);
    }
}

fn assert_deletes_leave_350(mut db: Connection) {
    fill(&mut db, 500, &wide_pad());
    db.execute("ALTER TABLE t DELETE WHERE id BETWEEN 100 AND 199")
        .unwrap();
    db.execute("ALTER TABLE t DELETE WHERE id > 450").unwrap();
    let survivors = 500 - 100 - 50;
    let fast = count_of(&mut db, "SELECT count(*) FROM t");
    let materialized = rowcount(&mut db, "SELECT id FROM t");
    assert_eq!(
        fast, survivors,
        "fast count must equal the exact survivor count"
    );
    assert_eq!(
        fast, materialized,
        "fast count must equal the materialized drain"
    );
}

#[test]
fn unsorted_count_after_deletes_matches_survivors() {
    assert_deletes_leave_350(create(Kind::Unsorted));
}

#[test]
fn sorted_count_after_deletes_matches_survivors() {
    assert_deletes_leave_350(create(Kind::Sorted));
}

#[test]
fn memory_count_after_deletes_matches_survivors() {
    assert_deletes_leave_350(create(Kind::Memory));
}

#[test]
fn count_star_where_seqscan_filter_still_runs() {
    let mut db = create(Kind::Unsorted);
    fill(&mut db, 500, &"x".repeat(40));
    let fast = count_of(&mut db, "SELECT count(*) FROM t WHERE id > 250");
    assert_eq!(fast, 250, "ids 251..=500");
    assert_eq!(fast, rowcount(&mut db, "SELECT id FROM t WHERE id > 250"));
}

#[test]
fn count_star_where_unsorted_range_still_drains() {
    let mut db = create(Kind::Sorted);
    fill(&mut db, 500, &"x".repeat(40));

    let gt = count_of(&mut db, "SELECT count(*) FROM t WHERE id > 250");
    assert_eq!(gt, 250, "ids 251..=500");
    assert_eq!(gt, rowcount(&mut db, "SELECT id FROM t WHERE id > 250"));

    let between = count_of(
        &mut db,
        "SELECT count(*) FROM t WHERE id BETWEEN 100 AND 199",
    );
    assert_eq!(between, 100, "ids 100..=199");
    assert_eq!(
        between,
        rowcount(&mut db, "SELECT id FROM t WHERE id BETWEEN 100 AND 199")
    );
}

#[test]
fn count_star_where_unsorted_eq_still_drains() {
    let mut db = create(Kind::Sorted);
    fill(&mut db, 500, &"x".repeat(40));
    assert_eq!(
        count_of(&mut db, "SELECT count(*) FROM t WHERE id = 300"),
        1
    );
    assert_eq!(
        count_of(&mut db, "SELECT count(*) FROM t WHERE id = 99999"),
        0
    );
}

#[test]
fn count_star_where_memory_filter_still_runs() {
    let mut db = create(Kind::Memory);
    fill(&mut db, 500, &"x".repeat(40));
    let fast = count_of(&mut db, "SELECT count(*) FROM t WHERE id > 250");
    assert_eq!(fast, 250, "ids 251..=500");
    assert_eq!(fast, rowcount(&mut db, "SELECT id FROM t WHERE id > 250"));
}

#[test]
fn empty_table_count_is_zero_all_shapes() {
    for kind in [Kind::Unsorted, Kind::Sorted, Kind::Memory] {
        let mut db = create(kind);
        assert_eq!(count_of(&mut db, "SELECT count(*) FROM t"), 0);
    }
}

#[test]
fn count_over_wide_rows_counts_each_once_all_shapes() {
    let big = "z".repeat(9000);
    let n = 20i64;
    for kind in [Kind::Unsorted, Kind::Sorted, Kind::Memory] {
        let mut db = create(kind);
        for id in 1..=n {
            db.execute(&format!("INSERT INTO t(id, pad) VALUES ({id}, '{big}')"))
                .expect("wide (wide) insert runs");
        }
        let fast = count_of(&mut db, "SELECT count(*) FROM t");
        assert_eq!(fast, n, "count over wide rows equals the row count");
        assert_eq!(
            fast,
            rowcount(&mut db, "SELECT id FROM t"),
            "equals the materialized drain"
        );
    }
}

#[test]
fn on_disk_full_scan_count_matches_after_reopen() {
    let path = std::env::temp_dir().join(format!(
        "coordinator-count-scan-fastpath-ondisk-{}.db",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&path);
    let n = 2000i64;
    {
        let mut db = Connection::open(&path).expect("open persistent database");
        db.execute("CREATE TABLE t(id Int64 PRIMARY KEY,   pad String NULL)")
            .expect("create table");
        fill(&mut db, n, &wide_pad());
    }

    let mut db = Connection::open(&path).expect("reopen persistent database");
    let fast = count_of(&mut db, "SELECT count(*) FROM t");
    let materialized = rowcount(&mut db, "SELECT id FROM t");
    let _ = std::fs::remove_dir_all(&path);
    assert_eq!(
        fast, n,
        "on-disk fast count equals the row count after reopen"
    );
    assert_eq!(
        fast, materialized,
        "on-disk fast count equals the materialized drain"
    );
}
