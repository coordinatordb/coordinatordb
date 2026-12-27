/** Native window states and DISTINCT keys obey the query memory budget. */
use coordinator::{Connection, ErrorCode};

fn database() -> Connection {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE window_input(k UInt64, s String) ENGINE = MemoryStore")
        .unwrap();
    let rows = (0..64)
        .map(|k| format!("({k}, '{k:032}')"))
        .collect::<Vec<_>>()
        .join(",");
    db.execute(&format!("INSERT INTO window_input VALUES {rows}"))
        .unwrap();
    db
}

fn bounded(sql: &str, bytes: u64) -> String {
    format!("{sql} SETTINGS max_workers = 1, max_query_memory = {bytes}")
}

/** Find the observable threshold without depending on private operator layout sizes. */
fn minimum_budget(db: &mut Connection, sql: &str) -> u64 {
    let (mut low, mut high) = (1, 1_000_000);
    db.query(&bounded(sql, high)).unwrap();
    while low < high {
        let middle = low + (high - low) / 2;
        match db.query(&bounded(sql, middle)) {
            Ok(_) => high = middle,
            Err(error) => {
                assert_eq!(
                    error.error_code(),
                    ErrorCode::QueryMemoryLimitExceeded,
                    "{sql}: {error}"
                );
                low = middle + 1;
            }
        }
    }
    low
}

#[test]
fn distinct_window_keys_are_charged_on_prefix_and_general_frames() {
    let mut db = database();
    for frame in [
        "ORDER BY k",
        "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
    ] {
        let ordinary = format!("SELECT count(k) OVER ({frame}) FROM window_input");
        let distinct = format!("SELECT count(DISTINCT k) OVER ({frame}) FROM window_input");
        let expected = db.query(&ordinary).unwrap();
        assert_eq!(db.query(&distinct).unwrap().rows, expected.rows);
        let budget = minimum_budget(&mut db, &ordinary);
        assert_eq!(
            db.query(&bounded(&ordinary, budget)).unwrap().rows,
            expected.rows
        );
        let error = db.query(&bounded(&distinct, budget)).unwrap_err();
        assert_eq!(
            error.error_code(),
            ErrorCode::QueryMemoryLimitExceeded,
            "{frame}: {error}"
        );
        assert_eq!(
            db.query(&distinct).unwrap().rows,
            expected.rows,
            "a failed query releases its window state"
        );
    }
}

#[test]
fn growing_window_accumulators_are_charged_on_prefix_and_general_frames() {
    let mut db = database();
    for frame in [
        "ORDER BY k",
        "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
    ] {
        let ordinary = format!("SELECT length(min(s) OVER ({frame})) FROM window_input");
        let growing = format!("SELECT length(groupConcat(s) OVER ({frame})) FROM window_input");
        let budget = minimum_budget(&mut db, &ordinary);
        assert_eq!(
            db.query(&bounded(&ordinary, budget)).unwrap().rows.len(),
            64
        );
        let error = db.query(&bounded(&growing, budget)).unwrap_err();
        assert_eq!(
            error.error_code(),
            ErrorCode::QueryMemoryLimitExceeded,
            "{frame}: {error}"
        );
        assert_eq!(
            db.query(&growing).unwrap().rows.len(),
            64,
            "an unbounded retry remains usable"
        );
    }
}

#[test]
fn retained_window_payloads_are_charged_before_a_scalar_projection_discards_them() {
    let mut db = database();
    let small = "SELECT length(first_value(s) OVER ()) FROM window_input";
    let large = "SELECT length(first_value(concat(s,s,s,s,s,s,s,s)) OVER ()) FROM window_input";
    // Allow several times the single aggregate state's growth. The final result is
    // still 64 UInt64 values; only the window's retained copies make the large query fail.
    let budget = minimum_budget(&mut db, small) + 4096;
    assert_eq!(db.query(&bounded(small, budget)).unwrap().rows.len(), 64);
    let error = db.query(&bounded(large, budget)).unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::QueryMemoryLimitExceeded);
    assert_eq!(db.query(large).unwrap().rows.len(), 64);
}
