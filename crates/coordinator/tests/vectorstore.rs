/*! End-to-end integration tests for `ENGINE = VectorStore`. */

use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use coordinator::{Connection, Value};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "coordinator_vectorstore_{tag}_{}_{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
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

fn vec_str(v: &[f32]) -> String {
    let parts: Vec<String> = v.iter().map(|x| format!("{x}")).collect();
    format!("[{}]", parts.join(", "))
}

#[test]
fn vectorstore_ann_filtered_bm25_hybrid_dml_and_reopen() {
    let dir = TempDir::new("e2e");
    {
        let mut db = Connection::open(dir.path()).unwrap();
        db.execute(
            "CREATE TABLE docs (
                id UInt64,
                tenant_id UInt32,
                grp UInt64,
                price Int64,
                body String,
                vec Array(Float32),
                INDEX ann vec TYPE vector_similarity('hnsw', 'cosine_distance', 8),
                INDEX ft body TYPE full_text('simple')
            ) ENGINE = VectorStore SETTINGS auto_payload_index = 1, quantization = 'sq8'",
        )
        .unwrap();

        // Insert 2 batches (2 segments) to test multi-segment search + compaction.
        for batch in 0..2u64 {
            let mut values = Vec::new();
            for i in 0..400u64 {
                let id = batch * 400 + i + 1;
                let tenant = (id % 10) as u32;
                let grp = id % 32;
                let price = ((id * 7) % 100) as i64;
                let v: Vec<f32> = (0..8)
                    .map(|d| (((id * 13 + d * 17) % 61) as i64 - 30) as f32)
                    .collect();
                let phrase = if id % 20 == 0 {
                    "search vector exact phrase"
                } else {
                    "general document text"
                };
                let body = format!("database topic{} {phrase} doc{id}", id % 16);
                values.push(format!(
                    "({id}, {tenant}, {grp}, {price}, '{body}', {})",
                    vec_str(&v)
                ));
            }
            db.execute(&format!("INSERT INTO docs VALUES {}", values.join(", ")))
                .unwrap();
        }

        // 1. Unfiltered ANN matches exact brute-force top-10.
        let q = "[5.0, -3.0, 12.0, 1.0, -8.0, 4.0, 7.0, -2.0]";
        let exact = db
            .query(&format!(
                "SELECT id FROM docs ORDER BY cosine_distance(vec, {q}) ASC, id ASC LIMIT 10 SETTINGS vector_search_filter_strategy = 'prefilter'"
            ))
            .unwrap();
        let ann = db
            .query(&format!(
                "SELECT id FROM docs ORDER BY cosine_distance(vec, {q}) ASC, id ASC LIMIT 10"
            ))
            .unwrap();
        assert_eq!(ann.rows.len(), 10);
        let exact_ids: Vec<u64> = exact
            .rows
            .iter()
            .map(|r| match r[0] {
                Value::UInt64(v) => v,
                _ => panic!("expected UInt64"),
            })
            .collect();
        let ann_ids: Vec<u64> = ann
            .rows
            .iter()
            .map(|r| match r[0] {
                Value::UInt64(v) => v,
                _ => panic!("expected UInt64"),
            })
            .collect();
        let hits = ann_ids.iter().filter(|id| exact_ids.contains(id)).count();
        assert!(hits >= 9, "expected recall >= 0.9, got {hits}/10");

        // 2. Selective modulo filter (`grp % 16 = 0`) + range + tenant filter.
        let filtered = db
            .query(&format!(
                "SELECT id, grp, tenant_id, price FROM docs
                 WHERE grp % 16 = 0 AND tenant_id IN (1, 2, 3) AND price BETWEEN 10 AND 80
                 ORDER BY cosine_distance(vec, {q}) ASC LIMIT 5"
            ))
            .unwrap();
        assert!(!filtered.rows.is_empty());
        for row in &filtered.rows {
            let Value::UInt64(grp) = row[1] else {
                panic!("grp")
            };
            let Value::UInt64(tenant) = row[2] else {
                panic!("tenant")
            };
            let Value::Int64(price) = row[3] else {
                panic!("price")
            };
            assert_eq!(grp % 16, 0);
            assert!([1, 2, 3].contains(&tenant));
            assert!((10..=80).contains(&price));
        }

        // 3. BM25 phrase + metadata filter.
        let phrase = db
            .query(
                "SELECT id, tenant_id, bm25(body, '\"search vector\"') AS score
                 FROM docs
                 WHERE tenant_id = 0
                 ORDER BY score DESC LIMIT 5",
            )
            .unwrap();
        assert!(!phrase.rows.is_empty());
        for row in &phrase.rows {
            let Value::UInt64(id) = row[0] else {
                panic!("id")
            };
            let Value::UInt64(tenant) = row[1] else {
                panic!("tenant")
            };
            assert_eq!(tenant, 0);
            assert_eq!(id % 20, 0);
        }

        // 4. Hybrid RRF combining dense vector + BM25.
        let hybrid = db
            .query(&format!(
                "WITH text_hits AS (
                    SELECT id, bm25(body, 'database AND topic1') AS relevance
                    FROM docs ORDER BY relevance DESC LIMIT 20
                ),
                text_ranked AS (
                    SELECT id, row_number() OVER (ORDER BY relevance DESC, id ASC) AS rank
                    FROM text_hits
                ),
                vec_hits AS (
                    SELECT id, cosine_distance(vec, {q}) AS dist
                    FROM docs ORDER BY dist ASC LIMIT 20
                ),
                vec_ranked AS (
                    SELECT id, row_number() OVER (ORDER BY dist ASC, id ASC) AS rank
                    FROM vec_hits
                ),
                ranked AS (
                    SELECT id, rank FROM text_ranked
                    UNION ALL
                    SELECT id, rank FROM vec_ranked
                )
                SELECT id, sum(rrf_score(rank, 60)) AS score
                FROM ranked
                GROUP BY id
                ORDER BY score DESC, id ASC
                LIMIT 10"
            ))
            .unwrap();
        assert_eq!(hybrid.rows.len(), 10);

        // 5. DELETE, UPDATE, and OPTIMIZE TABLE FINAL.
        db.execute("DELETE FROM docs WHERE id <= 10").unwrap();
        db.execute("UPDATE docs SET price = 999 WHERE id = 20")
            .unwrap();
        let cnt = db.query("SELECT count() FROM docs").unwrap();
        assert_eq!(cnt.rows[0][0], Value::UInt64(790));
        let updated = db.query("SELECT price FROM docs WHERE id = 20").unwrap();
        assert_eq!(updated.rows[0][0], Value::Int64(999));

        db.execute("OPTIMIZE TABLE docs FINAL").unwrap();
    }

    // 6. Cold reopen from disk — verify all rows, updates, deletes, and indexes survived.
    {
        let mut db = Connection::open(dir.path()).unwrap();
        let cnt = db.query("SELECT count() FROM docs").unwrap();
        assert_eq!(cnt.rows[0][0], Value::UInt64(790));
        let updated = db.query("SELECT price FROM docs WHERE id = 20").unwrap();
        assert_eq!(updated.rows[0][0], Value::Int64(999));
        let deleted = db.query("SELECT count() FROM docs WHERE id <= 10").unwrap();
        assert_eq!(deleted.rows[0][0], Value::UInt64(0));
        let q = "[5.0, -3.0, 12.0, 1.0, -8.0, 4.0, 7.0, -2.0]";
        let after_reopen = db
            .query(&format!(
                "SELECT id FROM docs WHERE grp % 16 = 0 ORDER BY cosine_distance(vec, {q}) ASC LIMIT 5"
            ))
            .unwrap();
        assert_eq!(after_reopen.rows.len(), 5);
        let phrase_after = db
            .query(
                "SELECT id, bm25(body, '\"search vector\"') AS score FROM docs ORDER BY score DESC LIMIT 5",
            )
            .unwrap();
        assert_eq!(phrase_after.rows.len(), 5);
    }
}
