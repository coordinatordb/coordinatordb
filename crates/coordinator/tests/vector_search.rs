/*! Exact, QBit, and indexed vector search through the public SQL engine. */

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use coordinator::ErrorCode;
use coordinator_engine::{Engine, EngineRegistry};
use coordinator_storage_mergecolumns::{MergeColumnsEngine, Observer};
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

#[test]
fn hnsw_and_qbit_select_candidates_and_skip_deleted_rows() {
    let (mut db, watch) = observed();
    run(
        &mut db,
        &[
            "CREATE TABLE vectors(id UInt64, vec Array(Float32), INDEX ann vec TYPE vector_similarity('hnsw', 'cosine_distance', 2) GRANULARITY 1) ENGINE = MergeColumns ORDER BY id",
            "INSERT INTO vectors VALUES (1, [1, 0]), (2, [0, 1]), (3, [-1, 0])",
        ],
    );
    assert_eq!(
        ids(
            &mut db,
            "SELECT id FROM vectors ORDER BY cosine_distance(vec, [1, 0]) LIMIT 2"
        ),
        [1, 2]
    );
    assert_eq!(
        ids(
            &mut db,
            "SELECT id FROM vectors ORDER BY cosine_distance(vec, [1, 0]) LIMIT 1 SETTINGS vector_search_filter_strategy = 'prefilter'"
        ),
        [1]
    );
    let explain = db
        .query("EXPLAIN SELECT id FROM vectors ORDER BY cosine_distance(vec, [1, 0]) LIMIT 1")
        .expect("explain vector search");
    assert!(explain.rows.iter().flatten().any(|value| {
        value
            .as_bytes()
            .is_some_and(|text| text.windows(3).any(|w| w == b"ann"))
    }));

    run(
        &mut db,
        &[
            "CREATE TABLE qvectors(id UInt64, vec QBit(Float64, 2)) ENGINE = MergeColumns ORDER BY id",
            "INSERT INTO qvectors VALUES (1, [1, 0]), (2, [0, 1]), (3, [-1, 0])",
        ],
    );
    assert_eq!(
        ids(
            &mut db,
            "SELECT id FROM qvectors ORDER BY l2_distance_transposed(vec, [1, 0], 16) LIMIT 1"
        ),
        [1]
    );
    let qbit_explain = db
        .query("EXPLAIN SELECT id FROM qvectors ORDER BY l2_distance_transposed(vec, [1, 0], 16) LIMIT 1")
        .expect("explain qbit search");
    assert!(qbit_explain.rows.iter().flatten().any(|value| {
        value
            .as_bytes()
            .is_some_and(|text| text.windows(7).any(|w| w == b"QBit.16"))
    }));

    run(
        &mut db,
        &["CHANGE TABLE vectors DELETE WHERE id = 1 SETTINGS wait_for_mutations = 1"],
    );
    watch.tasks.store(0, Ordering::Relaxed);
    assert_eq!(
        ids(
            &mut db,
            "SELECT id FROM vectors ORDER BY cosine_distance(vec, [1, 0]) LIMIT 1"
        ),
        [2]
    );
    assert!(
        watch.tasks.load(Ordering::Relaxed) > 0,
        "a delete mask must not disable HNSW for the whole part"
    );
}

#[test]
fn vector_index_rejects_an_inconsistent_dimension() {
    let mut db = coordinator_engine::open_in_memory().expect("open in memory");
    run(
        &mut db,
        &[
            "CREATE TABLE vectors(id UInt64, vec Array(Float32), INDEX ann vec TYPE vector_similarity('hnsw', 'l2_distance', 3)) ENGINE = MergeColumns ORDER BY id",
        ],
    );
    let error = db
        .execute("INSERT INTO vectors VALUES (1, [1, 2])")
        .expect_err("a short vector must not enter the index");
    assert_eq!(error.error_code(), ErrorCode::SizesOfArraysDontMatch);
}

#[derive(Default)]
struct Watch {
    threads: Mutex<BTreeSet<String>>,
    tasks: AtomicU64,
    candidates: AtomicU64,
    rescored: AtomicU64,
    after_filter: AtomicU64,
    materialized_granules: AtomicU64,
}

impl Observer for Watch {
    fn morsel_opened(&self, _table: &str, _morsel: usize) {
        let count = {
            let mut threads = self.threads.lock().unwrap();
            threads.insert(
                std::thread::current()
                    .name()
                    .unwrap_or("unnamed")
                    .to_owned(),
            );
            threads.len()
        };
        if count == 1 {
            // Give a second query-pool worker time to wake and claim a sibling morsel
            // on small test tables under busy CI scheduling.
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    }

    fn ann_task(&self, _table: &str, ann: bool) {
        if ann {
            self.tasks.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn ann_candidates(&self, _table: &str, candidates: u64) {
        self.candidates.fetch_add(candidates, Ordering::Relaxed);
    }

    fn ann_rescored(&self, _table: &str, rows: u64) {
        self.rescored.fetch_add(rows, Ordering::Relaxed);
    }

    fn ann_rows_after_filter(&self, _table: &str, rows: u64) {
        self.after_filter.fetch_add(rows, Ordering::Relaxed);
    }

    fn ann_materialization_granules(&self, _table: &str, granules: u64) {
        self.materialized_granules
            .fetch_add(granules, Ordering::Relaxed);
    }
}

fn observed() -> (Box<dyn Engine>, Arc<Watch>) {
    let watch = Arc::new(Watch::default());
    let mut registry = EngineRegistry::new();
    registry
        .register(Arc::new(MergeColumnsEngine::with_observer(watch.clone())))
        .expect("one MergeColumns engine");
    (
        coordinator_engine::open_in_memory_with(Arc::new(registry))
            .expect("open observed database"),
        watch,
    )
}

fn text(row: &[Value], column: usize) -> &str {
    match &row[column] {
        Value::String(text) => std::str::from_utf8(text).expect("payload is UTF-8"),
        other => panic!("expected String payload, got {other:?}"),
    }
}

#[test]
fn parallel_ann_matches_sequential_candidates_and_materializes_winners() {
    let (mut db, watch) = observed();
    run(
        &mut db,
        &[
            "CREATE TABLE vectors(id UInt64, payload String, vec Array(Float32), INDEX ann vec TYPE vector_similarity('hnsw', 'cosine_distance', 2) GRANULARITY 2) ENGINE = MergeColumns ORDER BY id SETTINGS index_step = 1",
            "INSERT INTO vectors VALUES (1, 'payload-1', [1, 0]), (2, 'payload-2', [1, 0]), (3, 'payload-3', [0, 1])",
            "INSERT INTO vectors VALUES (4, 'payload-4', [1, 0]), (5, 'payload-5', [-1, 0]), (6, 'payload-6', [0, -1])",
            "INSERT INTO vectors VALUES (7, 'payload-7', [1, 0]), (8, 'payload-8', [0.5, 0.5]), (9, 'payload-9', [0, 1])",
        ],
    );
    let sql =
        "SELECT id, payload FROM vectors ORDER BY cosine_distance(vec, [1, 0]) LIMIT 3 OFFSET 1";
    let query = |workers| {
        format!(
            "{sql} SETTINGS max_workers = {workers}, merge_min_rows_per_task = 1, vector_search_index_fetch_multiplier = 4.0"
        )
    };
    let baseline = db.query(&query(1)).expect("sequential ANN").rows;
    for workers in [2, 4] {
        let actual = db.query(&query(workers)).expect("parallel ANN").rows;
        assert_eq!(actual, baseline, "max_workers = {workers}");
    }
    if std::thread::available_parallelism().map_or(1, usize::from) > 1 {
        for _ in 0..20 {
            if watch.threads.lock().unwrap().len() > 1 {
                break;
            }
            let actual = db.query(&query(4)).expect("parallel ANN").rows;
            assert_eq!(actual, baseline, "max_workers = 4");
        }
        assert!(watch.threads.lock().unwrap().len() > 1);
    }
    assert!(watch.tasks.load(Ordering::Relaxed) > 1);
    assert_eq!(
        watch.candidates.load(Ordering::Relaxed),
        watch.rescored.load(Ordering::Relaxed)
    );
    for row in &baseline {
        let Value::UInt64(id) = row[0] else {
            panic!("expected UInt64 id")
        };
        assert_eq!(text(row, 1), format!("payload-{id}"));
    }

    let filtered = "SELECT id, payload FROM vectors WHERE id % 2 = 0 ORDER BY cosine_distance(vec, [1, 0]) LIMIT 2 OFFSET 1";
    let sequential = db
        .query(&format!(
            "{filtered} SETTINGS max_workers = 1, merge_min_rows_per_task = 1, vector_search_index_fetch_multiplier = 4.0"
        ))
        .expect("filtered sequential ANN")
        .rows;
    let parallel = db
        .query(&format!(
            "{filtered} SETTINGS max_workers = 4, merge_min_rows_per_task = 1, vector_search_index_fetch_multiplier = 4.0"
        ))
        .expect("filtered parallel ANN")
        .rows;
    assert_eq!(parallel, sequential);
    assert!(
        parallel
            .iter()
            .all(|row| matches!(row[0], Value::UInt64(id) if id % 2 == 0))
    );
    assert!(watch.after_filter.load(Ordering::Relaxed) > 0);
    assert!(watch.materialized_granules.load(Ordering::Relaxed) > 0);

    let explain = db
        .query(&format!(
            "EXPLAIN {filtered} SETTINGS max_workers = 4, merge_min_rows_per_task = 1"
        ))
        .expect("explain candidate phases");
    let lines = explain
        .rows
        .iter()
        .flatten()
        .filter_map(Value::as_bytes)
        .map(|line| String::from_utf8_lossy(line).into_owned())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(lines.contains("ann"), "{lines}");
    assert!(lines.contains("rows after post-filter"), "{lines}");
    assert!(lines.contains("materialization granules"), "{lines}");
}

#[test]
fn auto_filters_choose_a_strategy_and_fill_the_limit() {
    let (mut db, watch) = observed();
    run(
        &mut db,
        &[
            "CREATE TABLE vectors(id UInt64, vec Array(Float32), INDEX ann vec TYPE vector_similarity('hnsw', 'l2_distance', 2) GRANULARITY 1) ENGINE = MergeColumns ORDER BY id SETTINGS index_step = 1",
        ],
    );
    let values = (0..256)
        .map(|id| format!("({id}, [{id}, 0])"))
        .collect::<Vec<_>>()
        .join(", ");
    run(&mut db, &[&format!("INSERT INTO vectors VALUES {values}")]);

    for predicate in ["id % 128 = 0", "id % 4 = 0"] {
        let sql = format!(
            "SELECT id FROM vectors WHERE {predicate} ORDER BY l2_distance(vec, [64, 0]) LIMIT 2"
        );
        let exact = ids(
            &mut db,
            &format!("{sql} SETTINGS vector_search_filter_strategy = 'prefilter'"),
        );
        watch.rescored.store(0, Ordering::Relaxed);
        let actual = ids(&mut db, &sql);
        assert_eq!(actual, exact, "{predicate}");
        if predicate == "id % 128 = 0" {
            assert_eq!(
                watch.rescored.load(Ordering::Relaxed),
                2,
                "prefilter must score only matching rows"
            );
        }
        assert_eq!(actual.len(), 2, "{predicate}");
        let explanation = db
            .query(&format!("EXPLAIN {sql}"))
            .expect("explain automatic filtered ANN")
            .rows
            .iter()
            .flatten()
            .filter_map(Value::as_bytes)
            .map(|line| String::from_utf8_lossy(line).into_owned())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            explanation.contains("estimated selectivity"),
            "{explanation}"
        );
        if predicate == "id % 128 = 0" {
            assert!(explanation.contains("Exact vector scan"), "{explanation}");
        } else {
            assert!(
                explanation.contains("Vector index vectors.ann"),
                "{explanation}"
            );
        }
    }
}

#[test]
fn float64_l2_and_bfloat16_dot_product_keep_their_metric_direction() {
    let (mut db, _) = observed();
    run(
        &mut db,
        &[
            "CREATE TABLE l2(id UInt64, vec Array(Float64), INDEX ann vec TYPE vector_similarity('hnsw', 'l2_distance', 2) GRANULARITY 1) ENGINE = MergeColumns ORDER BY id SETTINGS index_step = 1",
            "INSERT INTO l2 VALUES (1, [0, 0]), (2, [2, 0])",
            "INSERT INTO l2 VALUES (3, [1, 0]), (4, [-3, 0])",
            "CREATE TABLE dot(id UInt64, vec Array(BFloat16), INDEX ann vec TYPE vector_similarity('hnsw', 'dot_product', 2) GRANULARITY 1) ENGINE = MergeColumns ORDER BY id SETTINGS index_step = 1",
            "INSERT INTO dot VALUES (1, [1, 0]), (2, [2, 0])",
            "INSERT INTO dot VALUES (3, [3, 0]), (4, [-4, 0])",
        ],
    );
    for (table, metric) in [("l2", "l2_distance"), ("dot", "dot_product")] {
        let direction = if table == "dot" { "DESC" } else { "ASC" };
        let sql =
            format!("SELECT id FROM {table} ORDER BY {metric}(vec, [1, 0]) {direction} LIMIT 3");
        let expected = db
            .query(&format!(
                "{sql} SETTINGS max_workers = 1, merge_min_rows_per_task = 1"
            ))
            .expect("sequential metric")
            .rows;
        let actual = db
            .query(&format!(
                "{sql} SETTINGS max_workers = 4, merge_min_rows_per_task = 1"
            ))
            .expect("parallel metric")
            .rows;
        assert_eq!(actual, expected, "{table}");
        let exact = db
            .query(&format!(
                "{sql} SETTINGS vector_search_filter_strategy = 'prefilter'"
            ))
            .expect("exact metric")
            .rows;
        assert_eq!(actual, exact, "{table} recall");
    }
}

#[test]
fn vector_optimizer_skips_nulls_first_and_correlated_outer_columns() {
    let (mut db, _) = observed();
    run(
        &mut db,
        &[
            "CREATE TABLE v(vec Array(Float32), id UInt64, INDEX ann vec TYPE vector_similarity('hnsw', 'cosine_distance', 2) GRANULARITY 1) ENGINE = MergeColumns ORDER BY id SETTINGS index_step = 1",
            "INSERT INTO v VALUES ([1, 0], 1), ([0, 0], 2), ([0, 1], 3)",
            "CREATE TABLE q(outer_vec Array(Float32)) ENGINE = MergeColumns ORDER BY ()",
            "INSERT INTO q VALUES ([1, 0])",
        ],
    );
    // Zero vector produces NaN cosine distance, which must come first under NULLS FIRST.
    let nulls_first = db
        .query("SELECT id FROM v ORDER BY cosine_distance(vec, [1, 0]) ASC NULLS FIRST LIMIT 1")
        .expect("nulls first query")
        .rows;
    assert_eq!(nulls_first, vec![vec![Value::UInt64(2)]]);
    // Outer column at register 0 must not be mistaken for v's indexed column 0.
    let correlated = db
        .query(
            "EXPLAIN SELECT (SELECT id FROM v ORDER BY cosine_distance(q.outer_vec, [1, 0]) ASC LIMIT 1) FROM q",
        )
        .expect("explain correlated query")
        .rows
        .iter()
        .flatten()
        .filter_map(Value::as_bytes)
        .map(|line| String::from_utf8_lossy(line).into_owned())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !correlated.contains("Vector index"),
        "correlated subquery must not attach ANN probe to outer column: {correlated}"
    );
}

#[test]
fn realize_vector_index_after_lightweight_delete_keeps_physical_rows() {
    let (mut db, _) = observed();
    run(
        &mut db,
        &[
            "CREATE TABLE v(id UInt64, vec Array(Float64)) ENGINE = MergeColumns ORDER BY id SETTINGS index_step = 2",
            "INSERT INTO v VALUES (1, [10, 0]), (2, [0, 1]), (3, [20, 0]), (4, [0, 0])",
            "DELETE FROM v WHERE id IN (1, 3)",
            "CREATE INDEX ann ON v(vec) TYPE vector_similarity('hnsw', 'l2_distance', 2) GRANULARITY 1",
            "CHANGE TABLE v REALIZE INDEX ann SETTINGS wait_for_mutations = 2",
        ],
    );
    let actual = db
        .query("SELECT id FROM v ORDER BY l2_distance(vec, [0, 0]) ASC LIMIT 2")
        .expect("vector search after lightweight delete")
        .rows;
    assert_eq!(actual, vec![vec![Value::UInt64(4)], vec![Value::UInt64(2)]]);
}
