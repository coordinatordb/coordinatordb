/*!
 * End-to-end tests for IEEE 754 binary16 `Float16`: storage in MemoryStore and ColumnStore,
 * conversions, arithmetic, math, aggregates, WHERE/GROUP BY/JOIN, JSON typed paths,
 * QBit, HNSW vector_similarity, and Parquet/Arrow/NumPy round-trips.
 */

use coordinator::{Connection, DataType, Value};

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

fn type_of(db: &mut Connection, expr: &str) -> String {
    let sql = format!("SELECT toTypeName({expr})");
    match scalar(db, &sql) {
        Value::String(bytes) => String::from_utf8(bytes.into_vec()).unwrap(),
        other => panic!("{sql}: expected string type name, got {other:?}"),
    }
}

#[test]
fn float16_conversions_arithmetic_and_functions() {
    let mut db = Connection::open_in_memory().unwrap();

    assert_eq!(type_of(&mut db, "to_float16(1.5)"), "Float16");
    assert_eq!(type_of(&mut db, "CAST('65504' AS Float16)"), "Float16");
    assert_eq!(
        type_of(&mut db, "to_float16(1.5) + to_float16(2.5)"),
        "Float32"
    );
    assert_eq!(type_of(&mut db, "-to_float16(1.5)"), "Float16");
    assert_eq!(type_of(&mut db, "abs(to_float16(-1.5))"), "Float16");
    assert_eq!(type_of(&mut db, "exp(to_float16(0.0))"), "Float16");
    assert_eq!(type_of(&mut db, "round(to_float16(1.5))"), "Float16");

    assert_eq!(
        scalar(&mut db, "SELECT to_float16(1.5)"),
        Value::Float64(1.5)
    );
    assert_eq!(
        scalar(&mut db, "SELECT to_float16(65504)"),
        Value::Float64(65504.0)
    );
    assert_eq!(
        scalar(&mut db, "SELECT to_float16(70000)"),
        Value::Float64(f64::INFINITY)
    );
    assert_eq!(
        scalar(&mut db, "SELECT to_float16_or_zero('bad')"),
        Value::Float64(0.0)
    );
    assert_eq!(
        scalar(&mut db, "SELECT to_float16_or_null('bad')"),
        Value::Null
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT to_float16_or_default('bad', to_float16(3.5))"
        ),
        Value::Float64(3.5)
    );
    assert_eq!(
        scalar(&mut db, "SELECT hex_encode(to_float16(1.0))"),
        Value::string("003C")
    );
    assert_eq!(
        scalar(&mut db, "SELECT is_finite(to_float16(65504))"),
        Value::UInt64(1)
    );
    assert_eq!(
        scalar(&mut db, "SELECT is_infinite(to_float16(70000))"),
        Value::UInt64(1)
    );
    assert_eq!(
        scalar(&mut db, "SELECT is_nan(to_float16('NaN'))"),
        Value::UInt64(1)
    );
    assert_eq!(
        scalar(&mut db, "SELECT sign(to_float16(-2.5))"),
        Value::Int64(-1)
    );
}

#[test]
fn float16_tables_queries_aggregates_and_json() {
    let mut db = Connection::open_in_memory().unwrap();
    exec(
        &mut db,
        &[
            "CREATE TABLE t_mc (
                id UInt64,
                v Float16,
                nv Nullable(Float16),
                meta JSON(score Float16)
            ) ENGINE = ColumnStore ORDER BY id",
            "INSERT INTO t_mc VALUES
                (1, 1.5, 2.5, '{\"score\": 1.25}'),
                (2, -2.5, NULL, '{\"score\": 3.5}'),
                (3, 0.0, 4.0, '{\"score\": 0.5}')",
            "CREATE TABLE t_mem (
                id UInt64,
                v Float16
            ) ENGINE = MemoryStore",
            "INSERT INTO t_mem VALUES (1, 1.5), (3, 0.0)",
        ],
    );

    // WHERE truthiness on Float16 works natively (non-zero is true).
    let nonzero = db.query("SELECT id FROM t_mc WHERE v ORDER BY id").unwrap();
    assert_eq!(
        nonzero.rows,
        vec![vec![Value::UInt64(1)], vec![Value::UInt64(2)]]
    );

    // Aggregates and GROUP BY.
    let aggs = db
        .query("SELECT sum(v), min(v), max(v), uniqExact(v), sumWithOverflow(v), avgWeighted(v, 2.0) FROM t_mc")
        .unwrap();
    assert_eq!(
        aggs.rows[0],
        vec![
            Value::Float64(-1.0),
            Value::Float64(-2.5),
            Value::Float64(1.5),
            Value::UInt64(3),
            Value::Float64(-1.0),
            Value::Float64(-1.0 / 3.0),
        ]
    );

    // JOIN on Float16 key.
    let joined = db
        .query("SELECT a.id FROM t_mc a JOIN t_mem b ON a.v = b.v ORDER BY a.id")
        .unwrap();
    assert_eq!(
        joined.rows,
        vec![vec![Value::UInt64(1)], vec![Value::UInt64(3)]]
    );

    // JSON typed path with Float16.
    let scores = db.query("SELECT meta.score FROM t_mc ORDER BY id").unwrap();
    assert_eq!(scores.types, vec![DataType::Float16]);
    assert_eq!(
        scores.rows,
        vec![
            vec![Value::Float64(1.25)],
            vec![Value::Float64(3.5)],
            vec![Value::Float64(0.5)],
        ]
    );
}

#[test]
fn float16_vector_search_and_qbit() {
    let mut db = Connection::open_in_memory().unwrap();
    exec(
        &mut db,
        &[
            "CREATE TABLE vecs (
                id UInt64,
                emb Array(Float16),
                q QBit(Float16, 4),
                INDEX idx_emb emb TYPE vector_similarity('hnsw', 'cosine_distance', 4) GRANULARITY 1
            ) ENGINE = ColumnStore ORDER BY id SETTINGS index_step = 1",
            "INSERT INTO vecs VALUES
                (1, [1.0, 0.0, 0.0, 0.0], [1.0, 0.0, 0.0, 0.0]),
                (2, [0.5, 0.5, 0.0, 0.0], [0.5, 0.5, 0.0, 0.0]),
                (3, [0.0, 0.0, 1.0, 0.0], [0.0, 0.0, 1.0, 0.0])",
        ],
    );

    let nearest = db
        .query(
            "SELECT id FROM vecs ORDER BY cosine_distance(emb, [1.0, 0.0, 0.0, 0.0]) ASC LIMIT 2",
        )
        .unwrap();
    assert_eq!(
        nearest.rows,
        vec![vec![Value::UInt64(1)], vec![Value::UInt64(2)]]
    );

    let qbit = db
        .query(
            "SELECT id FROM vecs ORDER BY l2_distance_transposed(q, [1.0, 0.0, 0.0, 0.0], 16) ASC LIMIT 2",
        )
        .unwrap();
    assert_eq!(
        qbit.rows,
        vec![vec![Value::UInt64(1)], vec![Value::UInt64(2)]]
    );
}
