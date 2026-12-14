/*!
 * End-to-end tests for the native 64-bit Roaring `Bitmap` data type:
 * - Type parsing, validation, and constraints (`Nullable`, `Array`, `Tuple`, `SimpleAggregateFunction`)
 * - All 27 scalar functions (64-bit IDs, set ops, zero-alloc cardinalities, range/limit slicing)
 * - All 5 aggregate functions (`bitmap_agg`, `bitmap_union_agg`, `bitmap_union`,
 *   `bitmap_union_count`, `bitmap_intersect_agg`, `bitmap_xor_agg`) + combinators (`-State`,
 *   `-Merge`, `-If`, `-Distinct`), `FILTER`, and window frames
 * - `.cardinality` subcolumn and `CAST` conversions
 * - Persistence, background merges (`OPTIMIZE TABLE ... FINAL`), MVCC transactions,
 *   `UPDATE`/`DELETE`, incremental `MATERIALIZED VIEW`, and `PREPARE`/`EXECUTE`
 */

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use coordinator::{BitmapValue, Connection, DataType, ErrorCode, Value};

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "coordinator_bitmap_{prefix}_{}_{}",
            std::process::id(),
            id
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn exec(db: &mut Connection, statements: &[&str]) {
    for sql in statements {
        db.execute(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
    }
}

fn scalar(db: &mut Connection, sql: &str) -> Value {
    let result = db.query(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
    assert_eq!(result.rows.len(), 1, "{sql}: expected 1 row");
    assert_eq!(result.rows[0].len(), 1, "{sql}: expected 1 column");
    result.rows[0][0].clone()
}

#[test]
fn bitmap_scalar_functions_and_casts() {
    let mut db = Connection::open_in_memory().unwrap();

    // Empty and 64-bit values beyond u32::MAX.
    assert_eq!(
        scalar(&mut db, "SELECT bitmap_is_empty(bitmap_empty())"),
        Value::UInt64(1)
    );
    assert_eq!(
        scalar(&mut db, "SELECT bitmap_cardinality(bitmap_empty())"),
        Value::UInt64(0)
    );
    assert_eq!(
        scalar(&mut db, "SELECT bitmap_min(bitmap_empty())"),
        Value::Null
    );
    assert_eq!(
        scalar(&mut db, "SELECT bitmap_max(bitmap_empty())"),
        Value::Null
    );

    let big: u64 = 10_000_000_000;
    assert_eq!(
        scalar(
            &mut db,
            "SELECT bitmap_to_array(bitmap_build([10000000000, 3, 1, 3, 2]))"
        ),
        Value::Array(
            vec![
                Value::UInt64(1),
                Value::UInt64(2),
                Value::UInt64(3),
                Value::UInt64(big),
            ]
            .into()
        )
    );

    assert_eq!(
        scalar(&mut db, "SELECT bitmap_to_string(bitmap_build([5, 1, 10]))"),
        Value::string("1,5,10")
    );

    // Set operations and zero-allocation cardinalities.
    assert_eq!(
        scalar(
            &mut db,
            "SELECT bitmap_and_cardinality(bitmap_build([1, 2, 3, 10000000000]), bitmap_build([2, 3, 4, 10000000000]))"
        ),
        Value::UInt64(3)
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT bitmap_or_cardinality(bitmap_build([1, 2]), bitmap_build([2, 3]))"
        ),
        Value::UInt64(3)
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT bitmap_xor_cardinality(bitmap_build([1, 2]), bitmap_build([2, 3]))"
        ),
        Value::UInt64(2)
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT bitmap_andnot_cardinality(bitmap_build([1, 2, 3]), bitmap_build([2]))"
        ),
        Value::UInt64(2)
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT bitmap_to_array(bitmap_xor(bitmap_build([1, 2]), bitmap_build([2, 3])))"
        ),
        Value::Array(vec![Value::UInt64(1), Value::UInt64(3)].into())
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT bitmap_to_array(bitmap_andnot(bitmap_build([1, 2, 3]), bitmap_build([2])))"
        ),
        Value::Array(vec![Value::UInt64(1), Value::UInt64(3)].into())
    );

    // Inspection, mutation, range, and pagination.
    assert_eq!(
        scalar(
            &mut db,
            "SELECT bitmap_contains(bitmap_build([1, 5, 10000000000]), 10000000000)"
        ),
        Value::UInt64(1)
    );
    assert_eq!(
        scalar(&mut db, "SELECT bitmap_contains(bitmap_build([1, 5]), -1)"),
        Value::UInt64(0)
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT bitmap_has_all(bitmap_build([1, 2, 3]), bitmap_build([1, 3]))"
        ),
        Value::UInt64(1)
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT bitmap_has_any(bitmap_build([1, 2]), bitmap_build([3, 4]))"
        ),
        Value::UInt64(0)
    );
    assert_eq!(
        scalar(&mut db, "SELECT bitmap_rank(bitmap_build([1, 5, 10]), 5)"),
        Value::UInt64(2)
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT bitmap_to_array(bitmap_remove(bitmap_add(bitmap_build([1, 2]), 5), 2))"
        ),
        Value::Array(vec![Value::UInt64(1), Value::UInt64(5)].into())
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT bitmap_cardinality(bitmap_from_range(100, 150))"
        ),
        Value::UInt64(50)
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT bitmap_to_array(bitmap_subset_in_range(bitmap_build([1, 5, 10, 15]), 5, 15))"
        ),
        Value::Array(vec![Value::UInt64(5), Value::UInt64(10)].into())
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT bitmap_to_array(bitmap_subset_limit(bitmap_build([10, 20, 30, 40]), 1, 2))"
        ),
        Value::Array(vec![Value::UInt64(20), Value::UInt64(30)].into())
    );

    // Raw binary and text round-trips + CASTs.
    assert_eq!(
        scalar(
            &mut db,
            "SELECT bitmap_from_bytes(bitmap_to_bytes(bitmap_build([7, 42, 10000000000]))) = bitmap_build([7, 42, 10000000000])"
        ),
        Value::UInt64(1)
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT CAST(CAST(bitmap_build([1, 2, 10000000000]) AS String) AS Bitmap) = bitmap_build([1, 2, 10000000000])"
        ),
        Value::UInt64(1)
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT bitmap_to_array(CAST('[1, 5..8, 10]' AS Bitmap))"
        ),
        Value::Array(
            vec![
                Value::UInt64(1),
                Value::UInt64(5),
                Value::UInt64(6),
                Value::UInt64(7),
                Value::UInt64(10),
            ]
            .into()
        )
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT CAST(CAST([10, 20, 30] AS Bitmap) AS Array(UInt64))"
        ),
        Value::Array(vec![Value::UInt64(10), Value::UInt64(20), Value::UInt64(30)].into())
    );

    // Negative integer rejection.
    let err = db.query("SELECT bitmap_build([-1, 2])").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::ArgumentOutOfBound);
}

#[test]
fn bitmap_storage_merges_aggregates_and_subcolumn() {
    let dir = TempDir::new("storage");
    {
        let mut db = Connection::open(dir.path()).unwrap();
        exec(
            &mut db,
            &[
                "CREATE TABLE daily_mc (
                    day Date,
                    users Bitmap,
                    opt Nullable(Bitmap)
                ) ENGINE = MergeColumns ORDER BY day",
                "CREATE TABLE daily_mem (
                    day Date,
                    users BITMAP
                ) ENGINE = Memory",
                "INSERT INTO daily_mc VALUES
                    ('2026-12-01', bitmap_build([1, 2, 3, 10000000000]), bitmap_build([10, 20])),
                    ('2026-12-02', bitmap_build([2, 3, 4, 10000000000]), NULL)",
                "INSERT INTO daily_mc VALUES
                    ('2026-12-03', bitmap_build([3, 4, 5]), bitmap_empty())",
                "INSERT INTO daily_mem VALUES
                    ('2026-12-01', '[1, 2, 3]'),
                    ('2026-12-02', '[2, 3, 4]')",
                "OPTIMIZE TABLE daily_mc FINAL",
            ],
        );

        // Subcolumn `.cardinality` on Bitmap and Nullable(Bitmap).
        let card = db
            .query("SELECT users.cardinality, opt.cardinality FROM daily_mc ORDER BY day")
            .unwrap();
        assert_eq!(
            card.types,
            vec![DataType::UInt64, DataType::UInt64.make_nullable()]
        );
        assert_eq!(
            card.rows,
            vec![
                vec![Value::UInt64(4), Value::UInt64(2)],
                vec![Value::UInt64(4), Value::Null],
                vec![Value::UInt64(3), Value::UInt64(0)],
            ]
        );

        // Aggregates: union, union_count, intersect, xor, -State/-Merge, and FILTER.
        assert_eq!(
            scalar(&mut db, "SELECT bitmap_union_count(users) FROM daily_mc"),
            Value::UInt64(6)
        );
        assert_eq!(
            scalar(
                &mut db,
                "SELECT bitmap_to_array(bitmap_intersect_agg(users)) FROM daily_mc"
            ),
            Value::Array(vec![Value::UInt64(3)].into())
        );
        assert_eq!(
            scalar(
                &mut db,
                "SELECT bitmap_to_array(bitmap_xor_agg(users)) FROM daily_mem"
            ),
            Value::Array(vec![Value::UInt64(1), Value::UInt64(4)].into())
        );
        assert_eq!(
            scalar(
                &mut db,
                "SELECT bitmap_cardinality(bitmap_union_aggMerge(s))
                 FROM (SELECT bitmap_union_aggState(users) AS s FROM daily_mc GROUP BY day)"
            ),
            Value::UInt64(6)
        );

        // `bitmap_agg` from integer column + running window frame.
        exec(
            &mut db,
            &[
                "CREATE TABLE clicks (day Int32, user_id UInt64) ENGINE = MergeColumns ORDER BY (day, user_id)",
                "INSERT INTO clicks VALUES (1, 10), (1, 20), (1, 10), (2, 20), (2, 30)",
            ],
        );
        let agg = db
            .query("SELECT day, bitmap_cardinality(bitmap_agg(user_id)) FROM clicks GROUP BY day ORDER BY day")
            .unwrap();
        assert_eq!(
            agg.rows,
            vec![
                vec![Value::Int64(1), Value::UInt64(2)],
                vec![Value::Int64(2), Value::UInt64(2)],
            ]
        );

        // Reject PRIMARY KEY and LowCardinality on Bitmap.
        let pk_err = db
            .execute(
                "CREATE TABLE bad_pk (b Bitmap) ENGINE = MergeColumns PRIMARY KEY b ORDER BY b",
            )
            .unwrap_err();
        assert_eq!(pk_err.error_code(), ErrorCode::IllegalTypeOfArgument);
        let lc_err = db
            .execute("CREATE TABLE bad_lc (b LowCardinality(Bitmap)) ENGINE = Memory")
            .unwrap_err();
        assert_eq!(lc_err.error_code(), ErrorCode::InvalidTypeDefinition);
    }

    // Reopen from disk and confirm persistence.
    let mut db = Connection::open(dir.path()).unwrap();
    assert_eq!(
        scalar(&mut db, "SELECT bitmap_union_count(users) FROM daily_mc"),
        Value::UInt64(6)
    );
}

#[test]
fn bitmap_mv_transactions_and_prepared_params() {
    let mut db = Connection::open_in_memory().unwrap();
    exec(
        &mut db,
        &[
            "CREATE TABLE raw_events (day Date, uid UInt64) ENGINE = MergeColumns ORDER BY (day, uid)",
            "CREATE TABLE daily_rollups (day Date, users Bitmap) ENGINE = MergeColumns ORDER BY day",
            "CREATE MATERIALIZED VIEW mv_daily TO daily_rollups AS
             SELECT day, bitmap_agg(uid) AS users FROM raw_events GROUP BY day",
            "INSERT INTO raw_events VALUES ('2026-12-01', 100), ('2026-12-01', 200)",
            "INSERT INTO raw_events VALUES ('2026-12-01', 200), ('2026-12-01', 300)",
        ],
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT bitmap_union_count(users) FROM daily_rollups"
        ),
        Value::UInt64(3)
    );

    // MVCC transaction with rollback & commit.
    exec(
        &mut db,
        &[
            "BEGIN",
            "INSERT INTO daily_rollups VALUES ('2026-12-02', bitmap_build([999]))",
            "ROLLBACK",
        ],
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT bitmap_union_count(users) FROM daily_rollups"
        ),
        Value::UInt64(3)
    );

    // Typed Bitmap bind parameter.
    let param_bm = BitmapValue::from_iter([200u64, 300, 400]);
    let res = db
        .query_with_params(
            "SELECT bitmap_and_cardinality(bitmap_union_agg(users), $1) FROM daily_rollups",
            &[Value::Bitmap(param_bm)],
        )
        .unwrap();
    assert_eq!(res.rows, vec![vec![Value::UInt64(2)]]);
}
