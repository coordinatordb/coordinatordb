/*! Full-text, metadata-filtered, and reciprocal-rank hybrid search through public SQL. */

use coordinator_engine::Engine;
use coordinator_types::Value;

fn run(db: &mut Box<dyn Engine>, statements: &[&str]) {
    for statement in statements {
        db.execute(statement)
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
    }
}

fn ids(db: &mut Box<dyn Engine>, sql: &str) -> Vec<u64> {
    db.query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .rows
        .into_iter()
        .map(|row| match row[0] {
            Value::UInt64(id) => id,
            ref other => panic!("expected UInt64 id, got {other:?}"),
        })
        .collect()
}

fn database() -> Box<dyn Engine> {
    let mut db = coordinator_engine::open_in_memory().expect("open in memory");
    run(
        &mut db,
        &[
            "CREATE TABLE documents(id UInt64, category String, content String, embedding Array(Float32), INDEX content_search content TYPE full_text('simple') GRANULARITY 1, INDEX embedding_search embedding TYPE vector_similarity('hnsw', 'cosine_distance', 2) GRANULARITY 1) ENGINE = MergeColumns ORDER BY id SETTINGS index_step = 1",
            "INSERT INTO documents VALUES (1, 'engineering', 'Columnar columnar database search', [1, 0]), (2, 'engineering', 'Columnar analytics', [-0.5, -0.5]), (3, 'marketing', 'Vector database guide', [0, 1])",
            "INSERT INTO documents VALUES (4, 'engineering', 'Unrelated document', [-1, 0])",
        ],
    );
    db
}

#[test]
fn bm25_uses_the_full_text_index_and_post_filters_metadata() {
    let mut db = database();
    assert_eq!(
        ids(
            &mut db,
            "SELECT id FROM documents ORDER BY bm25(content, 'columnar') DESC LIMIT 2"
        ),
        [1, 2]
    );
    assert_eq!(
        ids(
            &mut db,
            "SELECT id FROM documents WHERE category = 'marketing' ORDER BY bm25(content, 'database') DESC LIMIT 2"
        ),
        [3]
    );
    let explain = db
        .query("EXPLAIN SELECT id FROM documents WHERE category = 'engineering' ORDER BY bm25(content, 'columnar') DESC LIMIT 2")
        .expect("explain full-text search")
        .rows;
    let text = explain
        .iter()
        .flatten()
        .filter_map(Value::as_bytes)
        .map(|line| String::from_utf8_lossy(line).into_owned())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        text.contains("Full-text index documents.content_search"),
        "{text}"
    );
    assert!(text.contains("rows after post-filter"), "{text}");
}

#[test]
fn create_index_and_realize_cover_existing_rows() {
    let mut db = coordinator_engine::open_in_memory().expect("open in memory");
    run(
        &mut db,
        &[
            "CREATE TABLE existing(id UInt64, content String) ENGINE = MergeColumns ORDER BY id SETTINGS index_step = 1",
            "INSERT INTO existing VALUES (1, 'first document'), (2, 'second document')",
            "CREATE INDEX existing_content ON existing(content) TYPE full_text('simple') GRANULARITY 1",
            "CHANGE TABLE existing REALIZE INDEX existing_content",
        ],
    );
    assert_eq!(
        ids(
            &mut db,
            "SELECT id FROM existing ORDER BY bm25(content, 'second') DESC LIMIT 2"
        ),
        [2]
    );
}

#[test]
fn deleted_parts_fall_back_without_returning_deleted_matches() {
    let mut db = database();
    run(
        &mut db,
        &["CHANGE TABLE documents DELETE WHERE id = 1 SETTINGS wait_for_mutations = 1"],
    );
    assert_eq!(
        ids(
            &mut db,
            "SELECT id FROM documents ORDER BY bm25(content, 'columnar') DESC LIMIT 2"
        ),
        [2]
    );
}

const HYBRID: &str = "WITH text_hits AS (SELECT id, bm25(content, 'columnar') AS relevance FROM documents ORDER BY relevance DESC LIMIT 2), text_ranked AS (SELECT id, row_number() OVER (ORDER BY relevance DESC) AS rank FROM text_hits), vector_hits AS (SELECT id, cosine_distance(embedding, [1, 0]) AS distance FROM documents ORDER BY distance ASC LIMIT 2), vector_ranked AS (SELECT id, row_number() OVER (ORDER BY distance ASC) AS rank FROM vector_hits), ranked AS (SELECT id, rank FROM text_ranked UNION ALL SELECT id, rank FROM vector_ranked) SELECT id, sum(rrf_score(rank, 60)) AS score FROM ranked GROUP BY id ORDER BY score DESC, id ASC LIMIT 3";

#[test]
fn reciprocal_rank_fusion_combines_independent_text_and_vector_branches() {
    let mut db = database();
    let result = db.query(HYBRID).expect("hybrid search");
    let ids = result
        .rows
        .iter()
        .map(|row| match row[0] {
            Value::UInt64(id) => id,
            ref other => panic!("expected UInt64 id, got {other:?}"),
        })
        .collect::<Vec<_>>();
    assert_eq!(ids, [1, 2, 3]);
    match result.rows[0][1] {
        Value::Float64(score) => assert!((score - 2.0 / 61.0).abs() < 1e-12),
        ref other => panic!("expected Float64 RRF score, got {other:?}"),
    }

    let explain = db
        .query(&format!("EXPLAIN {HYBRID}"))
        .expect("explain hybrid");
    let text = explain
        .rows
        .iter()
        .flatten()
        .filter_map(Value::as_bytes)
        .map(|line| String::from_utf8_lossy(line).into_owned())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(text.contains("Fusion: reciprocal rank"), "{text}");
    assert!(
        text.contains("Full-text index documents.content_search"),
        "{text}"
    );
    assert!(
        text.contains("Vector index documents.embedding_search"),
        "{text}"
    );
}

#[test]
fn realize_full_text_index_after_lightweight_delete_keeps_physical_rows() {
    let mut db = coordinator_engine::open_in_memory().expect("open in memory");
    run(
        &mut db,
        &[
            "CREATE TABLE docs(id UInt64, content String) ENGINE = MergeColumns ORDER BY id SETTINGS index_step = 2",
            "INSERT INTO docs VALUES (1, 'deleted alpha'), (2, 'kept beta'), (3, 'kept rust database')",
            "DELETE FROM docs WHERE id = 1",
            "CREATE INDEX docs_content ON docs(content) TYPE full_text('simple') GRANULARITY 1",
            "CHANGE TABLE docs REALIZE INDEX docs_content SETTINGS wait_for_mutations = 2",
        ],
    );
    assert_eq!(
        ids(
            &mut db,
            "SELECT id FROM docs ORDER BY bm25(content, 'rust') DESC LIMIT 2"
        ),
        [3]
    );
    assert_eq!(
        ids(
            &mut db,
            "SELECT id FROM docs ORDER BY bm25(content, 'beta') DESC LIMIT 2"
        ),
        [2]
    );
}
