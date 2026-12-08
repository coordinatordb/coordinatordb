/*!
 * Conformance battery: **aggregate states, `AggregateFunction`, and
 * `SimpleAggregateFunction`**.
 *
 * `fState(x)` gives the group state of `f` as a value of type `AggregateFunction(f, T)`,
 * `fMerge(s)` folds such states into `f`'s result, `fMergeState(s)` into a merged
 * state, and `finalize_aggregation(s)` gives the result of one state. A state is stored
 * in a column of its type and merged later, so a table can keep partial aggregates. A
 * `SimpleAggregateFunction(f, T)` column holds plain values of `T` that `f` folds.
 *
 * The state bytes are the reference's (`hex_encode(sumState(...))`); every expected hex string
 * below was read from the reference engine (26.8) (reference catalog).
 */

mod conformance;
use conformance::*;

use coordinator::{Connection, ErrorCode};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

/** A unique database path under the temp dir; `Drop` removes the database directory. */
struct TempDb {
    path: PathBuf,
}

impl TempDb {
    fn new() -> TempDb {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let mut path = std::env::temp_dir();
        path.push(format!(
            "coordinator_aggstate_{}_{n}.db",
            std::process::id()
        ));
        let db = TempDb { path };
        db.remove_all();
        db
    }

    fn open(&self) -> Connection {
        {
            let mut db = Connection::open(&self.path)
                .unwrap_or_else(|e| panic!("open {:?}: {e:?}", self.path));
            db.execute("SET wait_for_mutations = 2").unwrap();
            db
        }
    }

    fn remove_all(&self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        self.remove_all();
    }
}

/** The source rows the tests aggregate: three groups `k` of values `v` and words `s`. */
fn source(db: &mut Connection) {
    exec(
        db,
        "CREATE TABLE src(k UInt8,   v UInt64,   n Nullable(UInt8),   s String)",
    );
    exec(
        db,
        "INSERT INTO src VALUES (1, 10, 1, 'a'), (1, 20, NULL, 'b'), (2, 5, NULL, 'c'), (2, 5, NULL, 'd'), (3, 7, 2, 'e')",
    );
}

/**
 * The table of partial aggregates the tests fill from [`source`]: one state column
 * per aggregate, and a `SimpleAggregateFunction` column.
 */
const AGG_TABLE: &str = "CREATE TABLE agg(k UInt8,   total AggregateFunction(sum, UInt64),   cnt AggregateFunction(count),   \
     top SimpleAggregateFunction(max, UInt64),   mean AggregateFunction(avg, UInt64),   \
     words AggregateFunction(groupConcat, String),   low AggregateFunction(min, String))";

/** Insert the per-group states of `src` rows matching `filter` into `agg`. */
fn insert_states(db: &mut Connection, filter: &str) {
    exec(
        db,
        &format!(
            "INSERT INTO agg SELECT k, sumState(v), countState(), max(v), avgState(v), groupConcatState(s), minState(s) \
             FROM src WHERE {filter} GROUP BY k"
        ),
    );
}

// --- State bytes and types ---------------------------------------------------

#[test]
fn states_are_reference_bytes() {
    let mut db = mem();
    for (sql, hex) in [
        (
            "SELECT hex_encode(sumState(to_uint64(5)))",
            "0500000000000000",
        ),
        (
            "SELECT hex_encode(sumState(to_int8(-1)))",
            "FFFFFFFFFFFFFFFF",
        ),
        (
            "SELECT hex_encode(sumState(to_float32(1.5)))",
            "000000000000F83F",
        ),
        (
            "SELECT hex_encode(sumState(to_decimal32(1.5, 2)))",
            "96000000000000000000000000000000",
        ),
        (
            "SELECT hex_encode(sumState(to_uint256(1)))",
            "0100000000000000000000000000000000000000000000000000000000000000",
        ),
        (
            "SELECT hex_encode(countState(*)) FROM (SELECT 1 UNION ALL SELECT 2)",
            "02",
        ),
        (
            "SELECT hex_encode(avgState(to_uint8(3)))",
            "030000000000000001",
        ),
        (
            "SELECT hex_encode(avgState(to_decimal32(1.5, 2)))",
            "9600000000000000000000000000000001",
        ),
        ("SELECT hex_encode(minState('ab'))", "03000000616200"),
        ("SELECT hex_encode(maxState(to_int32(7)))", "0107000000"),
        (
            "SELECT hex_encode(maxState(to_float64(2.5)))",
            "010000000000000440",
        ),
        (
            "SELECT hex_encode(groupConcatState(x)) FROM (SELECT 'a' AS x UNION ALL SELECT 'b')",
            "026162",
        ),
        // The states over no rows.
        (
            "SELECT hex_encode(sumState(x)) FROM (SELECT to_uint64(1) AS x WHERE 0)",
            "0000000000000000",
        ),
        (
            "SELECT hex_encode(minState(x)) FROM (SELECT 'a' AS x WHERE 0)",
            "FFFFFFFF",
        ),
        // DISTINCT: the state of the group's distinct rows, 1 + 2.
        (
            "SELECT hex_encode(sumState(DISTINCT x)) FROM (SELECT to_uint64(1) AS x UNION ALL SELECT to_uint64(1) UNION ALL SELECT to_uint64(2))",
            "0300000000000000",
        ),
    ] {
        assert_scalar(&mut db, sql, text(hex));
    }
}

#[test]
fn a_state_over_a_nullable_argument_keeps_its_null_flag() {
    let mut db = mem();
    source(&mut db);
    // Groups 1 and 3 saw a value; group 2 only NULLs.
    assert_rows(
        &mut db,
        "SELECT k, hex_encode(sumState(n)), hex_encode(countState(n)) FROM src GROUP BY k ORDER BY k",
        &[
            vec![int(1), text("010100000000000000"), text("01")],
            vec![int(2), text("00"), text("00")],
            vec![int(3), text("010200000000000000"), text("01")],
        ],
    );
    assert_types(
        &mut db,
        "SELECT sumState(n), countState(n), sumState(NULL) FROM src",
        &[
            "AggregateFunction(sum, Nullable(UInt8))",
            "AggregateFunction(count, Nullable(UInt8))",
            "Nullable(Nothing)",
        ],
    );
    assert_scalar(&mut db, "SELECT sumState(NULL)", null());
}

#[test]
fn state_types_name_the_canonical_function_and_drop_low_cardinality() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a LowCardinality(String),   b Nullable(Int16))",
    );
    exec(&mut db, "INSERT INTO t VALUES ('b', 1), ('a', NULL)");
    assert_types(
        &mut db,
        "SELECT SUMState(b), minState(a), group_concatState(a), countState() FROM t",
        &[
            "AggregateFunction(sum, Nullable(Int16))",
            "AggregateFunction(min, String)",
            "AggregateFunction(groupConcat, String)",
            "AggregateFunction(count)",
        ],
    );
    assert_types(
        &mut db,
        "SELECT sumMergeState(s) FROM (SELECT sumState(b) AS s FROM t)",
        &["AggregateFunction(sum, Nullable(Int16))"],
    );
    // The minimum 'a': its length with the NUL, its bytes, the NUL.
    assert_scalar(
        &mut db,
        "SELECT hex_encode(minState(a)) FROM t",
        text("020000006100"),
    );
}

// --- Stored states -------------------------------------------------------------

#[test]
fn stored_states_merge_into_the_aggregates_of_all_their_rows() {
    let mut db = mem();
    source(&mut db);
    exec(&mut db, AGG_TABLE);
    insert_states(&mut db, "1");
    // A second batch of group 1: its states merge with the first batch's.
    insert_states(&mut db, "k = 1");
    assert_rows(
        &mut db,
        "SELECT k, sumMerge(total), countMerge(cnt), max(top), avgMerge(mean), groupConcatMerge(words), minMerge(low) \
         FROM agg GROUP BY k ORDER BY k",
        &[
            vec![
                int(1),
                int(60),
                int(4),
                int(20),
                real(15.0),
                text("abab"),
                text("a"),
            ],
            vec![
                int(2),
                int(10),
                int(2),
                int(5),
                real(5.0),
                text("cd"),
                text("c"),
            ],
            vec![
                int(3),
                int(7),
                int(1),
                int(7),
                real(7.0),
                text("e"),
                text("e"),
            ],
        ],
    );
    assert_scalar(&mut db, "SELECT sumMerge(total) FROM agg", int(77));
    assert_types(
        &mut db,
        "SELECT total, top, sumMerge(total), sumMergeState(total) FROM agg GROUP BY total, top",
        &[
            "AggregateFunction(sum, UInt64)",
            "SimpleAggregateFunction(max, UInt64)",
            "UInt64",
            "AggregateFunction(sum, UInt64)",
        ],
    );
    // One merged state per group, finalized.
    assert_rows(
        &mut db,
        "SELECT k, finalize_aggregation(m) FROM (SELECT k, sumMergeState(total) AS m FROM agg GROUP BY k) ORDER BY k",
        &[
            vec![int(1), int(60)],
            vec![int(2), int(10)],
            vec![int(3), int(7)],
        ],
    );
    assert_rows(
        &mut db,
        "SELECT k, finalize_aggregation(total), finalize_aggregation(mean) FROM agg ORDER BY k, 2",
        &[
            vec![int(1), int(30), real(15.0)],
            vec![int(1), int(30), real(15.0)],
            vec![int(2), int(10), real(5.0)],
            vec![int(3), int(7), real(7.0)],
        ],
    );
}

#[test]
fn a_column_without_a_value_holds_the_state_over_no_rows() {
    let mut db = mem();
    exec(&mut db, AGG_TABLE);
    exec(&mut db, "INSERT INTO agg(k) VALUES (9)");
    assert_rows(
        &mut db,
        "SELECT hex_encode(total), finalize_aggregation(total), finalize_aggregation(cnt), top, groupConcatMerge(words) FROM agg GROUP BY total, cnt, top",
        &[vec![text(""), int(0), int(0), int(0), text("")]],
    );
    assert_scalar(
        &mut db,
        "SELECT to_string(finalize_aggregation(mean)) FROM agg",
        text("nan"),
    );
}

#[test]
fn states_survive_a_reopen() {
    let tmp = TempDb::new();
    {
        let mut db = tmp.open();
        source(&mut db);
        exec(&mut db, AGG_TABLE);
        insert_states(&mut db, "1");
    }
    let mut db = tmp.open();
    assert_rows(
        &mut db,
        "SELECT k, sumMerge(total), avgMerge(mean), groupConcatMerge(words) FROM agg GROUP BY k ORDER BY k",
        &[
            vec![int(1), int(30), real(15.0), text("ab")],
            vec![int(2), int(10), real(5.0), text("cd")],
            vec![int(3), int(7), real(7.0), text("e")],
        ],
    );
    // The reopened schema checks its state types again, and new states merge with the stored.
    insert_states(&mut db, "k = 3");
    assert_scalar(
        &mut db,
        "SELECT sumMerge(total) FROM agg WHERE k = 3",
        int(14),
    );
}

#[test]
fn states_group_and_deduplicate_but_do_not_compare() {
    let mut db = mem();
    source(&mut db);
    // The three groups have the sums 30, 10, and 7, so three different states.
    assert_scalar(
        &mut db,
        "SELECT count() FROM (SELECT DISTINCT s FROM (SELECT sumState(v) AS s FROM src GROUP BY k))",
        int(3),
    );
    assert_scalar(
        &mut db,
        "SELECT count() FROM (SELECT sumState(v) AS s FROM src GROUP BY k UNION DISTINCT SELECT sumState(v) FROM src GROUP BY k)",
        int(3),
    );
    assert_rows(
        &mut db,
        "SELECT finalize_aggregation(s), count() FROM (SELECT sumState(v) AS s FROM src GROUP BY k UNION ALL SELECT sumState(v) FROM src GROUP BY k) \
         GROUP BY s ORDER BY 1",
        &[
            vec![int(7), int(2)],
            vec![int(10), int(2)],
            vec![int(30), int(2)],
        ],
    );
    assert_scalar(
        &mut db,
        "SELECT sumState(to_uint64(3)) IN (SELECT sumState(v) FROM src WHERE k = 2 OR k = 3 GROUP BY k)",
        int(0),
    );
    assert_scalar(
        &mut db,
        "SELECT sumState(to_uint64(7)) IN (SELECT sumState(v) FROM src GROUP BY k)",
        int(1),
    );
    for sql in [
        "SELECT sumState(v) = sumState(v) FROM src",
        "SELECT sumState(v) < sumState(v) FROM src",
        "SELECT s FROM (SELECT sumState(v) AS s FROM src GROUP BY k) ORDER BY s",
        "SELECT k FROM src GROUP BY k ORDER BY sumState(v)",
        "SELECT sumState(v) FROM src UNION DISTINCT SELECT sumState(v) FROM src ORDER BY 1",
        "SELECT max(s) FROM (SELECT sumState(v) AS s FROM src GROUP BY k)",
    ] {
        assert_query_error(&mut db, sql, ErrorCode::IllegalTypeOfArgument);
    }
    assert_exec_error(
        &mut db,
        "CREATE TABLE t(a AggregateFunction(sum, UInt64) PRIMARY KEY)",
        ErrorCode::IllegalTypeOfArgument,
    );
}

#[test]
fn a_window_state_is_the_state_of_its_frame() {
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT hex_encode(sumState(x) OVER ()), finalize_aggregation(sumState(x) OVER (ORDER BY x)) \
         FROM (SELECT to_uint64(1) AS x UNION ALL SELECT to_uint64(2)) ORDER BY x",
        &[
            vec![text("0300000000000000"), int(1)],
            vec![text("0300000000000000"), int(3)],
        ],
    );
}

// --- Conversions -----------------------------------------------------------------

#[test]
fn a_state_converts_from_its_bytes_and_to_a_string() {
    let mut db = mem();
    assert_scalar(
        &mut db,
        "SELECT finalize_aggregation(CAST(hex_decode('0500000000000000') AS AggregateFunction(sum, UInt64)))",
        int(5),
    );
    assert_scalar(
        &mut db,
        "SELECT finalize_aggregation(hex_decode('0500000000000000')::AggregateFunction(sum, UInt64))",
        int(5),
    );
    assert_scalar(
        &mut db,
        "SELECT hex_encode(CAST(sumState(to_uint64(1)) AS String))",
        text("0100000000000000"),
    );
    assert_scalar(
        &mut db,
        "SELECT toTypeName(CAST(sumState(to_uint64(1)) AS AggregateFunction(sum, UInt64)))",
        text("AggregateFunction(sum, UInt64)"),
    );
    // The zero-length state is the state over no rows.
    assert_scalar(
        &mut db,
        "SELECT finalize_aggregation(CAST('' AS AggregateFunction(sum, UInt64)))",
        int(0),
    );
    assert_query_error(
        &mut db,
        "SELECT CAST(sumState(to_uint64(1)) AS AggregateFunction(sum, UInt32))",
        ErrorCode::CannotConvertType,
    );
    assert_query_error(
        &mut db,
        "SELECT CAST(1 AS AggregateFunction(sum, UInt64))",
        ErrorCode::CannotConvertType,
    );
}

#[test]
fn a_malformed_state_fails_the_statement_that_makes_it() {
    let mut db = mem();
    for sql in [
        // A sum's state is 8 bytes.
        "SELECT CAST(hex_decode('05') AS AggregateFunction(sum, UInt64))",
        "SELECT CAST(hex_decode('050000000000000000') AS AggregateFunction(sum, UInt64))",
        "SELECT CAST(hex_decode('05'), 'AggregateFunction(sum, UInt64)')",
        "SELECT checked_cast(hex_decode('05'), 'AggregateFunction(sum, UInt64)')",
        "SELECT CAST([hex_decode('05')] AS Array(AggregateFunction(sum, UInt64)))",
        "SELECT CAST(x AS AggregateFunction(sum, UInt64)) FROM (SELECT hex_decode('05') AS x)",
        // A max's has-value flag is 0 or 1.
        "SELECT CAST(hex_decode('0207000000') AS AggregateFunction(max, Int32))",
    ] {
        assert_query_error(&mut db, sql, ErrorCode::FormatError);
    }
    exec(
        &mut db,
        "CREATE TABLE t(k UInt8,   s AggregateFunction(sum, UInt64))",
    );
    exec(&mut db, "CREATE TABLE raw(b String)");
    exec(&mut db, "INSERT INTO raw VALUES (hex_decode('05'))");
    assert_exec_error(
        &mut db,
        "INSERT INTO t VALUES (1, hex_decode('05'))",
        ErrorCode::FormatError,
    );
    assert_exec_error(
        &mut db,
        "INSERT INTO t SELECT 1, b FROM raw",
        ErrorCode::FormatError,
    );
    exec(
        &mut db,
        "INSERT INTO t VALUES (1, hex_decode('0700000000000000'))",
    );
    assert_exec_error(
        &mut db,
        "CHANGE TABLE t UPDATE s = hex_decode('01') WHERE 1",
        ErrorCode::FormatError,
    );
    assert_exec_error(
        &mut db,
        "CHANGE TABLE t UPDATE s = (SELECT b FROM raw) WHERE 1",
        ErrorCode::FormatError,
    );
    assert_scalar(&mut db, "SELECT finalize_aggregation(s) FROM t", int(7));
}

// --- Errors ------------------------------------------------------------------------

#[test]
fn state_types_must_name_an_aggregate_that_takes_their_arguments() {
    let mut db = mem();
    for (ddl, code) in [
        (
            "CREATE TABLE t(a AggregateFunction(sum, String))",
            ErrorCode::IllegalTypeOfArgument,
        ),
        (
            "CREATE TABLE t(a AggregateFunction(foo, UInt8))",
            ErrorCode::UnknownFunction,
        ),
        (
            "CREATE TABLE t(a AggregateFunction(sum))",
            ErrorCode::WrongArgumentCount,
        ),
        (
            "CREATE TABLE t(a AggregateFunction(sum(1), UInt64))",
            ErrorCode::InvalidArgument,
        ),
        (
            "CREATE TABLE t(a SimpleAggregateFunction(sum, UInt8))",
            ErrorCode::InvalidTypeDefinition,
        ),
        (
            "CREATE TABLE t(a Array(AggregateFunction(avg, String)))",
            ErrorCode::IllegalTypeOfArgument,
        ),
    ] {
        assert_exec_error(&mut db, ddl, code);
    }
    assert_query_error(
        &mut db,
        "SELECT CAST('' AS AggregateFunction(foo, UInt8))",
        ErrorCode::UnknownFunction,
    );
    assert_query_error(
        &mut db,
        "SELECT CAST('' AS SimpleAggregateFunction(sum, UInt8))",
        ErrorCode::InvalidTypeDefinition,
    );
    exec(
        &mut db,
        "CREATE TABLE ok(a SimpleAggregateFunction(sum, UInt64),   b SimpleAggregateFunction(max, String),   c AggregateFunction(SUM, UInt8))",
    );
    assert_types(
        &mut db,
        "SELECT a, b, c FROM ok",
        &[
            "SimpleAggregateFunction(sum, UInt64)",
            "SimpleAggregateFunction(max, String)",
            "AggregateFunction(sum, UInt8)",
        ],
    );
}

#[test]
fn combinator_calls_are_checked() {
    let mut db = mem();
    source(&mut db);
    assert_query_error(
        &mut db,
        "SELECT sumStateState(v) FROM src",
        ErrorCode::FunctionMisuse,
    );
    assert_query_error(
        &mut db,
        "SELECT sumStateMerge(v) FROM src",
        ErrorCode::FunctionMisuse,
    );
    assert_query_error(
        &mut db,
        "SELECT groupConcatState(s ORDER BY s) FROM src",
        ErrorCode::SyntaxError,
    );
    assert_query_error(
        &mut db,
        "SELECT sumMerge(v) FROM src",
        ErrorCode::IllegalTypeOfArgument,
    );
    assert_query_error(
        &mut db,
        "SELECT sumMerge(s) FROM (SELECT countState() AS s FROM src)",
        ErrorCode::IllegalTypeOfArgument,
    );
    assert_query_error(
        &mut db,
        "SELECT finalize_aggregation(v) FROM src",
        ErrorCode::IllegalTypeOfArgument,
    );
    assert_query_error(
        &mut db,
        "SELECT sumState(s) FROM src",
        ErrorCode::IllegalTypeOfArgument,
    );
    assert_query_error(
        &mut db,
        "SELECT fooState(v) FROM src",
        ErrorCode::UnknownFunction,
    );
    assert_query_error(
        &mut db,
        "SELECT sumMerge(v, v) FROM src",
        ErrorCode::WrongArgumentCount,
    );
    assert_query_error(
        &mut db,
        "SELECT finalize_aggregation(v, v) FROM src",
        ErrorCode::WrongArgumentCount,
    );
    assert_query_error(
        &mut db,
        "SELECT length(sumState(v)) FROM src",
        ErrorCode::IllegalTypeOfArgument,
    );
}
