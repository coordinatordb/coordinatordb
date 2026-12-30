use coordinator::{Connection, ErrorCode, QueryResult, Value};

fn rows(db: &mut Connection, sql: &str) -> QueryResult {
    db.query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn fixture() -> Connection {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE t(k Int64, s String);\
         INSERT INTO t VALUES (2, 'b'), (1, 'a'), (2, 'a'), (NULL, 'c'), (1, 'b'), (2, 'c')",
    )
    .unwrap();
    db
}

#[test]
fn external_full_sort_and_top_k_match_memory_results() {
    let mut db = fixture();
    let full = rows(&mut db, "SELECT k, s FROM t ORDER BY k, s");
    db.execute("SET max_sort_memory = 1").unwrap();
    let spilled = rows(&mut db, "SELECT k, s FROM t ORDER BY k, s");
    assert_eq!(full.rows, spilled.rows);

    db.execute("SET max_sort_memory = 0").unwrap();
    let top = rows(&mut db, "SELECT k, s FROM t ORDER BY k, s LIMIT 2 OFFSET 1");
    db.execute("SET max_sort_memory = 1").unwrap();
    let spilled_top = rows(&mut db, "SELECT k, s FROM t ORDER BY k, s LIMIT 2 OFFSET 1");
    assert_eq!(top.rows, spilled_top.rows);
}

#[test]
fn external_sort_uses_the_same_order_with_parallel_workers() {
    let mut db = fixture();
    db.execute("SET max_workers = 4, merge_min_rows_per_task = 1")
        .unwrap();
    let expected = rows(&mut db, "SELECT k, s FROM t ORDER BY k, s");
    db.execute("SET max_sort_memory = 1").unwrap();
    let spilled = rows(&mut db, "SELECT k, s FROM t ORDER BY k, s");
    assert_eq!(expected.rows, spilled.rows);
}

#[test]
fn external_group_by_preserves_distinct_filter_having_and_input_order() {
    let mut db = fixture();
    let sql = "SELECT k, count(DISTINCT s), group_concat(DISTINCT s), count(s) \
               FROM t WHERE s IS NOT NULL GROUP BY k HAVING count(s) > 1 ORDER BY k";
    let expected = rows(&mut db, sql);
    db.execute("SET max_group_by_memory = 1").unwrap();
    let spilled = rows(&mut db, sql);
    assert_eq!(expected.rows, spilled.rows);
}

#[test]
fn external_group_by_keeps_empty_and_signed_zero_semantics() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE z(x Float64); INSERT INTO z VALUES (0.0), (-0.0), (0.0)")
        .unwrap();
    let sql = "SELECT x, count() FROM z GROUP BY x ORDER BY x";
    let expected = rows(&mut db, sql);
    db.execute("SET max_group_by_memory = 1").unwrap();
    let spilled = rows(&mut db, sql);
    assert_eq!(expected.rows, spilled.rows);

    let empty = rows(&mut db, "SELECT count() FROM z WHERE 0");
    assert_eq!(empty.rows, vec![vec![Value::UInt64(0)]]);
}

#[test]
fn external_sort_merges_more_than_sixty_four_runs() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE many(k Int64, s String)").unwrap();
    let values = (0..200)
        .map(|n| format!("({}, 's{}')", 200 - n, 199 - n))
        .collect::<Vec<_>>()
        .join(",");
    db.execute(&format!("INSERT INTO many VALUES {values}"))
        .unwrap();
    let expected = rows(&mut db, "SELECT k, s FROM many ORDER BY k, s");
    db.execute("SET max_sort_memory = 1").unwrap();
    let spilled = rows(&mut db, "SELECT k, s FROM many ORDER BY k, s");
    assert_eq!(expected.rows, spilled.rows);
}

#[test]
fn external_group_by_handles_many_partitions_and_group_order() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE many(k Int64, s String)").unwrap();
    let values = (0..200)
        .map(|n| format!("({}, 's{}')", n % 100, n % 7))
        .collect::<Vec<_>>()
        .join(",");
    db.execute(&format!("INSERT INTO many VALUES {values}"))
        .unwrap();
    let expected = rows(
        &mut db,
        "SELECT k, count(DISTINCT s) FROM many GROUP BY k ORDER BY k",
    );
    db.execute("SET max_group_by_memory = 1").unwrap();
    let spilled = rows(
        &mut db,
        "SELECT k, count(DISTINCT s) FROM many GROUP BY k ORDER BY k",
    );
    assert_eq!(expected.rows, spilled.rows);
}

#[test]
fn a_query_deadline_stops_long_execution_and_resets_for_the_next_statement() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE n(x UInt16)").unwrap();
    let values = (0..1000)
        .map(|n| format!("({n})"))
        .collect::<Vec<_>>()
        .join(",");
    db.execute(&format!("INSERT INTO n VALUES {values}"))
        .unwrap();
    db.execute("SET max_query_time = 1").unwrap();
    let error = db
        .query("SELECT count() FROM n AS a, n AS b, n AS c")
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::TimeoutExceeded);
    assert_eq!(
        rows(&mut db, "SELECT 42").rows,
        vec![vec![Value::UInt64(42)]]
    );
}

#[test]
fn parallel_spills_preserve_groups_and_top_k_ties() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE events(id UInt64, k UInt64) ENGINE = ColumnStore ORDER BY id SETTINGS index_step = 8").unwrap();
    let values = (0..512)
        .map(|i| format!("({i},{})", if i % 4 == 0 { i % 71 } else { 1 }))
        .collect::<Vec<_>>()
        .join(",");
    db.execute(&format!("INSERT INTO events VALUES {values}"))
        .unwrap();
    let queries = [
        "SELECT k, sum(id), count() FROM events GROUP BY k HAVING count() > 1",
        "SELECT k, count(DISTINCT id), count(DISTINCT k), sum(id) FROM events GROUP BY k",
        "SELECT k FROM events GROUP BY k",
        "SELECT id, k FROM events ORDER BY k LIMIT 31 OFFSET 7",
        "SELECT id, k FROM events ORDER BY k",
    ];
    db.execute("SET max_workers = 1").unwrap();
    let result = |db: &mut Connection, sql: &str| {
        let mut result = rows(db, sql).rows;
        if sql.contains("GROUP BY") {
            result.sort_by_cached_key(|row| format!("{:?}", row[0]));
        }
        result
    };
    let expected = queries.map(|sql| result(&mut db, sql));
    for workers in [1, 4] {
        db.execute(&format!("SET max_workers = {workers}, merge_min_rows_per_task = 8, max_sort_memory = 4096, max_group_by_memory = 4096")).unwrap();
        for (sql, expected) in queries.iter().zip(&expected) {
            assert_eq!(&result(&mut db, sql), expected, "{sql}");
        }
    }
}

#[test]
fn unsigned_groups_return_each_evaluated_key_once() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE keys(id UInt64, k UInt64) ENGINE = ColumnStore ORDER BY id; \
         INSERT INTO keys SELECT number, (number * 11) % 17 FROM numbers(10000)",
    )
    .unwrap();
    for workers in [1, 4] {
        for budget in [0, 1048576] {
            db.execute(&format!(
                "SET max_workers = {workers}, merge_min_rows_per_task = 64, max_group_by_memory = {budget}"
            ))
            .unwrap();
            let result = rows(
                &mut db,
                "SELECT (k + id) % 5 FROM keys WHERE id % 3 = 1 GROUP BY (k + id) % 5",
            );
            let mut keys: Vec<_> = result
                .rows
                .into_iter()
                .map(|row| match row.as_slice() {
                    [Value::UInt64(key)] => *key,
                    other => panic!("unexpected group {other:?}"),
                })
                .collect();
            keys.sort_unstable();
            assert_eq!(keys, [0, 1, 2, 3, 4]);
        }
    }
}

#[test]
fn parallel_short_strings_distinct_count_matches_serial_with_and_without_having() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE ss(id UInt64, g UInt8, s String) ENGINE = ColumnStore ORDER BY id; \
         INSERT INTO ss \
         SELECT \
             number, \
             CAST(number % 10 AS UInt8), \
             CASE WHEN number % 100 < 80 \
                 THEN concat('s', CAST((number / 10) % 90 AS String)) \
                 ELSE concat('long_value_', CAST((number / 10) % 25 AS String)) \
             END \
         FROM numbers(66000)",
    )
    .unwrap();
    let queries = [
        "SELECT g, count(DISTINCT s) FROM ss GROUP BY g ORDER BY g",
        "SELECT g, count(DISTINCT s) FROM ss GROUP BY g HAVING count(DISTINCT s) > 75 ORDER BY g",
    ];
    db.execute("SET max_workers = 1, max_group_by_memory = 0")
        .unwrap();
    let expected: Vec<_> = queries.iter().map(|sql| rows(&mut db, sql).rows).collect();
    assert_eq!(expected[0].len(), 10);
    assert_eq!(expected[1], expected[0]);
    for budget in [0, 65536] {
        db.execute(&format!(
            "SET max_workers = 4, merge_min_rows_per_task = 8192, max_group_by_memory = {budget}"
        ))
        .unwrap();
        for (sql, want) in queries.iter().zip(&expected) {
            assert_eq!(&rows(&mut db, sql).rows, want, "budget={budget}, sql={sql}");
        }
    }
}
