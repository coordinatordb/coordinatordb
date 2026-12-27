/*!
 * End-to-end SQL integration tests for `ColumnStore` merge modes (`replace` and `sum`),
 * `SELECT ... FINAL`, `read_merged_final`, partial-merge tombstone retention, planner/executor
 * soundness guards, MVCC transactions, TTL interaction, persistence, and online backups.
 */

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use coordinator::{BackupsConfig, Connection, EngineConfig, ErrorCode, Value};

static NEXT_DIR_ID: AtomicU64 = AtomicU64::new(1);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = NEXT_DIR_ID.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "coordinator_merge_modes_{tag}_{}_{nanos}_{id}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn open_pair(&self) -> (Connection, Connection) {
        let c1 = Connection::open(&self.path).expect("open primary connection");
        let ctx = c1.server_context().expect("server context");
        let c2 = Connection::open_with_context(&ctx).expect("open sibling connection");
        (c1, c2)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn mem() -> Connection {
    Connection::open_in_memory().expect("open in-memory db")
}

fn run(db: &mut Connection, sql: &[&str]) {
    for stmt in sql {
        db.execute(stmt)
            .unwrap_or_else(|e| panic!("statement failed `{stmt}`: {e}"));
    }
}

fn fails(db: &mut Connection, sql: &str, code: ErrorCode) {
    let err = db
        .execute(sql)
        .expect_err(&format!("expected failure {code:?} for `{sql}`"));
    assert_eq!(err.error_code(), code, "`{sql}` failed with: {err}");
}

fn query_fails(db: &mut Connection, sql: &str, code: ErrorCode) {
    let err = db
        .query(sql)
        .expect_err(&format!("expected query failure {code:?} for `{sql}`"));
    assert_eq!(err.error_code(), code, "`{sql}` failed with: {err}");
}

fn rows(db: &mut Connection, sql: &str) -> Vec<String> {
    let res = db
        .query(sql)
        .unwrap_or_else(|e| panic!("query failed `{sql}`: {e}"));
    res.rows
        .iter()
        .map(|row| {
            row.iter()
                .zip(&res.types)
                .map(|(v, ty)| {
                    if v.is_null() {
                        "NULL".to_owned()
                    } else {
                        let mut buf = Vec::new();
                        coordinator_types::write_text(
                            ty,
                            v,
                            coordinator_types::TextStyle::Plain,
                            &mut buf,
                        );
                        String::from_utf8_lossy(&buf).into_owned()
                    }
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

fn single_text(db: &mut Connection, sql: &str) -> String {
    let out = rows(db, sql);
    assert_eq!(out.len(), 1, "`{sql}` expected 1 row, got {out:?}");
    out[0].clone()
}

fn active_parts(db: &mut Connection, table: &str) -> Vec<String> {
    rows(
        db,
        &format!(
            "SELECT data_part_name FROM system.data_parts WHERE is_active AND table_name = '{table}'"
        ),
    )
}

fn optimize_stopped(db: &mut Connection, table: &str, sql: &str) {
    run(
        db,
        &[
            &format!("SYSTEM START MERGES {table}"),
            sql,
            &format!("SYSTEM STOP MERGES {table}"),
        ],
    );
}

fn sql_path(p: &Path) -> String {
    p.to_string_lossy().replace('\'', "''")
}

// ============================================================================
// 1. DDL, Canonicalization, Validation & ALTER TABLE Guards
// ============================================================================

#[test]
fn ddl_validation_canonicalization_and_alter_guards() {
    let mut db = mem();

    // Case-insensitive merge_mode is canonicalized to lowercase in SHOW CREATE TABLE.
    run(
        &mut db,
        &["CREATE TABLE rep (
                id Int64,
                ver UInt64,
                del UInt8,
                val String,
                extra Int64
            ) ENGINE = ColumnStore
            ORDER BY id
            SETTINGS merge_mode = 'REPLACE', merge_version_column = 'ver', merge_delete_column = 'del'"],
    );
    let ddl = single_text(&mut db, "SHOW CREATE TABLE rep");
    assert!(
        ddl.contains("merge_mode = 'replace'"),
        "expected canonical lowercase merge_mode in SHOW CREATE TABLE: {ddl}"
    );

    // Reject missing ORDER BY on replace and sum.
    fails(
        &mut db,
        "CREATE TABLE no_key_rep (id Int64) ENGINE = ColumnStore SETTINGS merge_mode = 'replace'",
        ErrorCode::SettingConstraintViolation,
    );
    fails(
        &mut db,
        "CREATE TABLE no_key_sum (id Int64, n Int64) ENGINE = ColumnStore SETTINGS merge_mode = 'sum'",
        ErrorCode::SettingConstraintViolation,
    );

    // Reject merge_mode on MemoryStore.
    fails(
        &mut db,
        "CREATE TABLE mem_bad (id Int64) ENGINE = MemoryStore SETTINGS merge_mode = 'replace'",
        ErrorCode::UnknownSetting,
    );

    // Reject invalid setting values and cross-setting combinations.
    fails(
        &mut db,
        "CREATE TABLE bad_mode (id Int64) ENGINE = ColumnStore ORDER BY id SETTINGS merge_mode = 'bogus'",
        ErrorCode::InvalidSettingValue,
    );
    fails(
        &mut db,
        "CREATE TABLE bad_std (id Int64, ver UInt64) ENGINE = ColumnStore ORDER BY id SETTINGS merge_mode = 'standard', merge_version_column = 'ver'",
        ErrorCode::SettingConstraintViolation,
    );
    fails(
        &mut db,
        "CREATE TABLE bad_cross1 (id Int64, n Int64) ENGINE = ColumnStore ORDER BY id SETTINGS merge_mode = 'replace', merge_sum_columns = 'n'",
        ErrorCode::SettingConstraintViolation,
    );
    fails(
        &mut db,
        "CREATE TABLE bad_cross2 (id Int64, ver UInt64) ENGINE = ColumnStore ORDER BY id SETTINGS merge_mode = 'sum', merge_version_column = 'ver'",
        ErrorCode::SettingConstraintViolation,
    );
    fails(
        &mut db,
        "CREATE TABLE bad_cross3 (id Int64, del UInt8) ENGINE = ColumnStore ORDER BY id SETTINGS merge_mode = 'sum', merge_delete_column = 'del'",
        ErrorCode::SettingConstraintViolation,
    );
    fails(
        &mut db,
        "CREATE TABLE bad_unknown (id Int64) ENGINE = ColumnStore ORDER BY id SETTINGS merge_mode = 'replace', merge_version_column = 'missing'",
        ErrorCode::UnknownColumn,
    );
    fails(
        &mut db,
        "CREATE TABLE bad_alias (id Int64, v Int64 ALIAS id + 1) ENGINE = ColumnStore ORDER BY id SETTINGS merge_mode = 'replace', merge_version_column = 'v'",
        ErrorCode::InvalidDefinition,
    );
    fails(
        &mut db,
        "CREATE TABLE bad_ver_ty (id Int64, arr Array(Int64)) ENGINE = ColumnStore ORDER BY id SETTINGS merge_mode = 'replace', merge_version_column = 'arr'",
        ErrorCode::IllegalTypeOfArgument,
    );
    fails(
        &mut db,
        "CREATE TABLE bad_del_ty (id Int64, s String) ENGINE = ColumnStore ORDER BY id SETTINGS merge_mode = 'replace', merge_delete_column = 's'",
        ErrorCode::IllegalTypeOfArgument,
    );
    fails(
        &mut db,
        "CREATE TABLE bad_sum_ty (id Int64, s String) ENGINE = ColumnStore ORDER BY id SETTINGS merge_mode = 'sum', merge_sum_columns = 's'",
        ErrorCode::IllegalTypeOfArgument,
    );
    fails(
        &mut db,
        "CREATE TABLE bad_sum_dup (id Int64, n Int64) ENGINE = ColumnStore ORDER BY id SETTINGS merge_mode = 'sum', merge_sum_columns = 'n, n'",
        ErrorCode::InvalidSettingValue,
    );
    fails(
        &mut db,
        "CREATE TABLE bad_key_ver (id Int64) ENGINE = ColumnStore ORDER BY id SETTINGS merge_mode = 'replace', merge_version_column = 'id'",
        ErrorCode::SettingConstraintViolation,
    );
    fails(
        &mut db,
        "CREATE TABLE bad_same_vd (id Int64, c UInt8) ENGINE = ColumnStore ORDER BY id SETTINGS merge_mode = 'replace', merge_version_column = 'c', merge_delete_column = 'c'",
        ErrorCode::SettingConstraintViolation,
    );
    // Reject PARTITION BY columns (both bare identity and expression-referenced) in explicit merge_sum_columns.
    fails(
        &mut db,
        "CREATE TABLE bad_sum_part_id (part_k Int64, id Int64, n Int64) ENGINE = ColumnStore PARTITION BY part_k ORDER BY id SETTINGS merge_mode = 'sum', merge_sum_columns = 'part_k'",
        ErrorCode::SettingConstraintViolation,
    );
    fails(
        &mut db,
        "CREATE TABLE bad_sum_part_expr (part_k Int64, id Int64, n Int64) ENGINE = ColumnStore PARTITION BY (part_k % 4) ORDER BY id SETTINGS merge_mode = 'sum', merge_sum_columns = 'part_k'",
        ErrorCode::SettingConstraintViolation,
    );

    // ALTER TABLE: all 4 merge settings are readonly (standalone and mixed with ADD COLUMN).
    fails(
        &mut db,
        "ALTER TABLE rep MODIFY SETTING merge_mode = 'standard'",
        ErrorCode::ReadonlySetting,
    );
    fails(
        &mut db,
        "ALTER TABLE rep MODIFY SETTING merge_version_column = 'extra'",
        ErrorCode::ReadonlySetting,
    );
    fails(
        &mut db,
        "ALTER TABLE rep MODIFY SETTING merge_delete_column = 'extra'",
        ErrorCode::ReadonlySetting,
    );
    fails(
        &mut db,
        "ALTER TABLE rep ADD COLUMN note String DEFAULT '', MODIFY SETTING merge_mode = 'sum'",
        ErrorCode::ReadonlySetting,
    );

    run(
        &mut db,
        &[
            "CREATE TABLE summed (id Int64, qty Int64, amount Int64, tag String)
           ENGINE = ColumnStore ORDER BY id
           SETTINGS merge_mode = 'sum', merge_sum_columns = 'qty, amount'",
        ],
    );
    fails(
        &mut db,
        "ALTER TABLE summed MODIFY SETTING merge_sum_columns = 'qty'",
        ErrorCode::ReadonlySetting,
    );

    // ALTER TABLE: DROP / RENAME / incompatible MODIFY on merge control columns are forbidden.
    fails(
        &mut db,
        "ALTER TABLE rep DROP COLUMN ver",
        ErrorCode::AlterOfColumnIsForbidden,
    );
    fails(
        &mut db,
        "ALTER TABLE rep RENAME COLUMN ver TO ver2",
        ErrorCode::AlterOfColumnIsForbidden,
    );
    fails(
        &mut db,
        "ALTER TABLE rep DROP COLUMN del",
        ErrorCode::AlterOfColumnIsForbidden,
    );
    fails(
        &mut db,
        "ALTER TABLE rep MODIFY COLUMN del String",
        ErrorCode::AlterOfColumnIsForbidden,
    );
    fails(
        &mut db,
        "ALTER TABLE summed DROP COLUMN qty",
        ErrorCode::AlterOfColumnIsForbidden,
    );
    fails(
        &mut db,
        "ALTER TABLE summed RENAME COLUMN amount TO amt",
        ErrorCode::AlterOfColumnIsForbidden,
    );
    fails(
        &mut db,
        "ALTER TABLE summed MODIFY COLUMN qty String",
        ErrorCode::AlterOfColumnIsForbidden,
    );

    // Altering unrelated columns and mutable table settings succeeds cleanly.
    run(
        &mut db,
        &[
            "ALTER TABLE rep ADD COLUMN added String DEFAULT 'ok'",
            "ALTER TABLE rep RENAME COLUMN extra TO extra2",
            "ALTER TABLE rep DROP COLUMN extra2",
            "ALTER TABLE rep MODIFY SETTING old_parts_retention = 60",
            "ALTER TABLE summed ADD COLUMN note String DEFAULT ''",
            "ALTER TABLE summed DROP COLUMN tag",
        ],
    );
}

// ============================================================================
// 2. merge_mode = 'replace' (Unversioned, Single-Part, Versioned, Tombstones)
// ============================================================================

#[test]
fn replace_mode_without_version_multi_part_and_single_part() {
    let mut db = mem();
    run(
        &mut db,
        &[
            "CREATE TABLE kv (k Int64, v String) ENGINE = ColumnStore ORDER BY k \
             SETTINGS merge_mode = 'replace'",
            "SYSTEM STOP MERGES kv",
            "INSERT INTO kv VALUES (1, 'a1'), (2, 'b1')",
            "INSERT INTO kv VALUES (1, 'a2'), (3, 'c1')",
            "INSERT INTO kv VALUES (2, 'b2')",
        ],
    );
    assert_eq!(active_parts(&mut db, "kv").len(), 3);

    // Raw SELECT sees all unmerged rows across parts.
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM kv ORDER BY k, v"),
        ["1|a1", "1|a2", "2|b1", "2|b2", "3|c1"]
    );

    // Explicit FINAL, statement SETTINGS read_merged_final = 1, and session SET return latest rows.
    let expected = ["1|a2", "2|b2", "3|c1"];
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM kv FINAL ORDER BY k"),
        expected
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT k, v FROM kv ORDER BY k SETTINGS read_merged_final = 1"
        ),
        expected
    );
    run(&mut db, &["SET read_merged_final = 1"]);
    assert_eq!(rows(&mut db, "SELECT k, v FROM kv ORDER BY k"), expected);
    run(&mut db, &["SET read_merged_final = 0"]);

    // OPTIMIZE TABLE ... FINAL compacts physically so raw SELECT matches FINAL.
    optimize_stopped(&mut db, "kv", "OPTIMIZE TABLE kv FINAL");
    assert_eq!(active_parts(&mut db, "kv").len(), 1);
    assert_eq!(rows(&mut db, "SELECT k, v FROM kv ORDER BY k"), expected);

    // Single-part duplicate collapse: one INSERT with duplicate keys.
    run(
        &mut db,
        &[
            "CREATE TABLE single_rep (k Int64, v String) ENGINE = ColumnStore ORDER BY k \
             SETTINGS merge_mode = 'replace'",
            "SYSTEM STOP MERGES single_rep",
            "INSERT INTO single_rep VALUES (1, 'old'), (2, 'only'), (1, 'new')",
        ],
    );
    assert_eq!(active_parts(&mut db, "single_rep").len(), 1);
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM single_rep ORDER BY k, v"),
        ["1|new", "1|old", "2|only"]
    );
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM single_rep FINAL ORDER BY k"),
        ["1|new", "2|only"]
    );
    optimize_stopped(&mut db, "single_rep", "OPTIMIZE TABLE single_rep FINAL");
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM single_rep ORDER BY k"),
        ["1|new", "2|only"]
    );
}

#[test]
fn replace_mode_with_version_out_of_order_ties_and_nulls() {
    let mut db = mem();
    run(
        &mut db,
        &[
            "CREATE TABLE ver_t (k Int64, ver Nullable(Int64), v String) \
             ENGINE = ColumnStore ORDER BY k \
             SETTINGS merge_mode = 'replace', merge_version_column = 'ver'",
            "SYSTEM STOP MERGES ver_t",
            // Part 1: k=1 has high version 10; k=2 has tie version 5; k=3 has NULL; k=4 has NULL.
            "INSERT INTO ver_t VALUES (1, 10, 'p1-v10'), (2, 5, 'p1-v5'), (3, NULL, 'p1-null'), (4, NULL, 'p1-null')",
            // Part 2: k=1 has stale version 5 (must lose to v10); k=2 ties v5 (newer part wins);
            //         k=3 has -1 (beats NULL); k=4 ties NULL (newer part wins).
            "INSERT INTO ver_t VALUES (1, 5, 'p2-v5'), (2, 5, 'p2-v5-win'), (3, -1, 'p2-neg1'), (4, NULL, 'p2-null-win')",
        ],
    );

    let expected = [
        "1|10|p1-v10",
        "2|5|p2-v5-win",
        "3|-1|p2-neg1",
        "4|NULL|p2-null-win",
    ];
    assert_eq!(
        rows(&mut db, "SELECT k, ver, v FROM ver_t FINAL ORDER BY k"),
        expected
    );

    optimize_stopped(&mut db, "ver_t", "OPTIMIZE TABLE ver_t FINAL");
    assert_eq!(
        rows(&mut db, "SELECT k, ver, v FROM ver_t ORDER BY k"),
        expected
    );
}

#[test]
fn replace_mode_delete_column_tombstone_preservation_and_resurrection() {
    let mut db = mem();
    // 1. Critical partial-merge tombstone retention invariant:
    //    Part 1 is larger (k=1 live + 40 filler rows), Parts 2 & 3 each hold a single tombstone
    //    for k=1. With max_merge_parts = 2, `OPTIMIZE TABLE t` (without FINAL) selects Parts 2 & 3
    //    and MUST retain the tombstone because Part 1 is still active.
    run(
        &mut db,
        &[
            "CREATE TABLE del_t (k Int64, ver UInt64, del Nullable(UInt8), v String) \
             ENGINE = ColumnStore ORDER BY k \
             SETTINGS merge_mode = 'replace', merge_version_column = 'ver', \
                      merge_delete_column = 'del', max_merge_parts = 2",
            "SYSTEM STOP MERGES del_t",
            "INSERT INTO del_t \
             SELECT 1, 1, 0, 'alive-v1' \
             UNION ALL \
             SELECT number + 100, 1, 0, concat('filler-row-payload-', to_string(number)) FROM numbers(40)",
            "INSERT INTO del_t VALUES (1, 2, 1, 'del-v2')",
            "INSERT INTO del_t VALUES (1, 3, 1, 'del-v3')",
        ],
    );
    assert_eq!(
        active_parts(&mut db, "del_t"),
        ["all_1_1_0", "all_2_2_0", "all_3_3_0"]
    );

    // Partial merge: merges Parts 2 & 3 into all_2_3_1 while all_1_1_0 remains untouched.
    optimize_stopped(&mut db, "del_t", "OPTIMIZE TABLE del_t");
    assert_eq!(active_parts(&mut db, "del_t"), ["all_1_1_0", "all_2_3_1"]);
    // Merged partial part all_2_3_1 MUST still store the winning tombstone row (row_count = 1).
    assert_eq!(
        rows(
            &mut db,
            "SELECT row_count FROM system.data_parts WHERE is_active AND table_name = 'del_t' AND data_part_name = 'all_2_3_1'"
        ),
        ["1"]
    );
    // FINAL must NOT resurrect k=1!
    assert_eq!(
        rows(&mut db, "SELECT k FROM del_t FINAL WHERE k = 1"),
        Vec::<String>::new()
    );
    assert_eq!(rows(&mut db, "SELECT count() FROM del_t FINAL"), ["40"]);

    // Full-partition OPTIMIZE TABLE ... FINAL now drops the tombstone physically.
    optimize_stopped(&mut db, "del_t", "OPTIMIZE TABLE del_t FINAL");
    assert_eq!(active_parts(&mut db, "del_t").len(), 1);
    assert_eq!(
        rows(&mut db, "SELECT k FROM del_t WHERE k = 1"),
        Vec::<String>::new()
    );
    assert_eq!(rows(&mut db, "SELECT count() FROM del_t"), ["40"]);

    // 2. Multi-round OPTIMIZE TABLE ... FINAL with max_merge_parts = 2 across 4 parts:
    //    Round 1 merges [P1, P2] and [P3, P4] (both partial -> P3+P4 keeps tombstone),
    //    Round 2 merges [P1-2, P3-4] (full partition -> drops tombstone).
    run(
        &mut db,
        &[
            "CREATE TABLE multi_round (k Int64, ver UInt64, del UInt8, v String) \
             ENGINE = ColumnStore ORDER BY k \
             SETTINGS merge_mode = 'replace', merge_version_column = 'ver', \
                      merge_delete_column = 'del', max_merge_parts = 2",
            "SYSTEM STOP MERGES multi_round",
            "INSERT INTO multi_round VALUES (1, 1, 0, 'k1-live')",
            "INSERT INTO multi_round VALUES (2, 1, 0, 'k2-live')",
            "INSERT INTO multi_round VALUES (1, 2, 1, 'k1-del-1')",
            "INSERT INTO multi_round VALUES (1, 3, 1, 'k1-del-2')",
        ],
    );
    optimize_stopped(&mut db, "multi_round", "OPTIMIZE TABLE multi_round FINAL");
    assert_eq!(active_parts(&mut db, "multi_round").len(), 1);
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM multi_round ORDER BY k"),
        ["2|k2-live"]
    );

    // 3. Resurrection by newer live insert + NULL delete marker treated as live.
    run(
        &mut db,
        &[
            "CREATE TABLE revive_t (k Int64, ver UInt64, del Nullable(UInt8), v String) \
             ENGINE = ColumnStore ORDER BY k \
             SETTINGS merge_mode = 'replace', merge_version_column = 'ver', merge_delete_column = 'del'",
            "SYSTEM STOP MERGES revive_t",
            "INSERT INTO revive_t VALUES (1, 1, 0, 'v1'), (2, 1, NULL, 'null-del-live')",
            "INSERT INTO revive_t VALUES (1, 2, 1, 'v2-del')",
            "INSERT INTO revive_t VALUES (1, 3, 0, 'v3-revived')",
        ],
    );
    let expected = ["1|3|v3-revived", "2|1|null-del-live"];
    assert_eq!(
        rows(&mut db, "SELECT k, ver, v FROM revive_t FINAL ORDER BY k"),
        expected
    );
    optimize_stopped(&mut db, "revive_t", "OPTIMIZE TABLE revive_t FINAL");
    assert_eq!(
        rows(&mut db, "SELECT k, ver, v FROM revive_t ORDER BY k"),
        expected
    );
}

// ============================================================================
// 3. merge_mode = 'sum' (Explicit & Auto-Numeric, NULLs, Decimal, Zero-Sum)
// ============================================================================

#[test]
fn sum_mode_explicit_and_default_auto_numeric() {
    let mut db = mem();

    // Explicit merge_sum_columns: NULLs, Decimal, Float64, zero-sum preserved, non-sum latest wins.
    run(
        &mut db,
        &[
            "CREATE TABLE metrics_exp (
                k Int64,
                qty Nullable(Int64),
                amount Decimal(18, 2),
                ratio Float64,
                label String
            ) ENGINE = ColumnStore
            ORDER BY k
            SETTINGS merge_mode = 'sum', merge_sum_columns = 'qty, amount, ratio'",
            "SYSTEM STOP MERGES metrics_exp",
            // Part 1 includes an intra-part duplicate for k=1 and zero-sum setup for k=2.
            "INSERT INTO metrics_exp VALUES \
                (1, NULL, 10.25, 1.5, 'p1a'), \
                (1, 4, 2.50, 0.5, 'p1b'), \
                (2, 10, 5.00, 1.0, 'z1'), \
                (3, NULL, 0.00, 0.0, 'n1')",
            // Part 2 folds further: k=1 -> qty=9, amount=15.00, ratio=2.5, label='p2';
            // k=2 -> qty=0, amount=0.00, ratio=0.0 (kept!); k=3 -> qty=NULL.
            "INSERT INTO metrics_exp VALUES \
                (1, 5, 2.25, 0.5, 'p2'), \
                (2, -10, -5.00, -1.0, 'z2'), \
                (3, NULL, 1.00, 0.25, 'n2')",
        ],
    );

    let expected = ["1|9|15|2.5|p2", "2|0|0|0|z2", "3|NULL|1|0.25|n2"];
    assert_eq!(
        rows(
            &mut db,
            "SELECT k, qty, amount, ratio, label FROM metrics_exp FINAL ORDER BY k"
        ),
        expected
    );
    optimize_stopped(&mut db, "metrics_exp", "OPTIMIZE TABLE metrics_exp FINAL");
    assert_eq!(
        rows(
            &mut db,
            "SELECT k, qty, amount, ratio, label FROM metrics_exp ORDER BY k"
        ),
        expected
    );

    // Default auto-numeric sum mode (omitted merge_sum_columns) with PARTITION BY:
    // sorting-key & partition-key columns are never summed; numeric non-key columns are summed;
    // String/Bool columns take the latest row's value.
    run(
        &mut db,
        &[
            "CREATE TABLE metrics_auto (
                part_k Int64,
                id Int64,
                hits UInt64,
                revenue Decimal(18, 2),
                active Bool,
                tag String
            ) ENGINE = ColumnStore
            PARTITION BY part_k
            ORDER BY id
            SETTINGS merge_mode = 'sum'",
            "SYSTEM STOP MERGES metrics_auto",
            "INSERT INTO metrics_auto VALUES (2026, 1, 10, 12.50, false, 'old')",
            "INSERT INTO metrics_auto VALUES (2026, 1, 15, 7.50, true, 'new')",
        ],
    );

    let expected_auto = ["2026|1|25|20|true|new"];
    assert_eq!(
        rows(
            &mut db,
            "SELECT part_k, id, hits, revenue, active, tag FROM metrics_auto FINAL ORDER BY id"
        ),
        expected_auto
    );
    optimize_stopped(&mut db, "metrics_auto", "OPTIMIZE TABLE metrics_auto FINAL");
    assert_eq!(
        rows(
            &mut db,
            "SELECT part_k, id, hits, revenue, active, tag FROM metrics_auto ORDER BY id"
        ),
        expected_auto
    );
}

// ============================================================================
// 4. Planner & Executor Soundness Guards Under FINAL
// ============================================================================

#[test]
fn planner_and_executor_soundness_under_final() {
    let mut db = mem();
    run(
        &mut db,
        &[
            "CREATE TABLE orders_f (
                part_k Int64,
                id Int64,
                ver UInt64,
                del UInt8,
                val Int64,
                tag String,
                doubled Int64 ALIAS val * 2,
                INDEX idx_val val TYPE minmax GRANULARITY 1,
                INDEX idx_tag tag TYPE bloom_filter(0.01) GRANULARITY 1,
                PROJECTION p_by_val (SELECT * ORDER BY val, id),
                PROJECTION p_agg (SELECT tag, count(), sum(val) GROUP BY tag)
            ) ENGINE = ColumnStore
            PARTITION BY part_k
            ORDER BY id
            SETTINGS merge_mode = 'replace', merge_version_column = 'ver', \
                     merge_delete_column = 'del', index_step = 2",
            "SYSTEM STOP MERGES orders_f",
            // Part 1: stale values and rows that will later be replaced or deleted.
            "INSERT INTO orders_f VALUES \
                (1, 1, 1, 0, 10, 'stale'), \
                (1, 2, 1, 0, 100, 'keep'), \
                (1, 3, 1, 0, 500, 'doomed')",
            // Part 2: k=1 replaced (10 -> 20, 'stale' -> 'fresh'), k=3 deleted, k=4 added.
            "INSERT INTO orders_f VALUES \
                (1, 1, 2, 0, 20, 'fresh'), \
                (1, 3, 2, 1, 500, 'doomed'), \
                (1, 4, 1, 0, 50, 'fresh')",
        ],
    );

    // 1. Metadata count() fast-path MUST be bypassed under FINAL.
    assert_eq!(rows(&mut db, "SELECT count() FROM orders_f"), ["6"]);
    assert_eq!(rows(&mut db, "SELECT count() FROM orders_f FINAL"), ["3"]);

    // 2. Metadata min/max extrema fast-path MUST be bypassed under FINAL (500 was deleted, 10 replaced).
    assert_eq!(
        rows(&mut db, "SELECT min(val), max(val) FROM orders_f FINAL"),
        ["20|100"]
    );

    // 3. Non-key WHERE MUST NOT resurrect stale rows or skip granules pre-fold.
    assert_eq!(
        rows(&mut db, "SELECT id FROM orders_f FINAL WHERE val = 10"),
        Vec::<String>::new()
    );
    assert_eq!(
        rows(&mut db, "SELECT id FROM orders_f FINAL WHERE tag = 'stale'"),
        Vec::<String>::new()
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT id FROM orders_f FINAL WHERE tag = 'doomed'"
        ),
        Vec::<String>::new()
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT id, val FROM orders_f FINAL WHERE tag = 'fresh' ORDER BY id"
        ),
        ["1|20", "4|50"]
    );

    // 4. Sorting-key and partition-key WHERE works accurately.
    assert_eq!(
        rows(
            &mut db,
            "SELECT id, val FROM orders_f FINAL WHERE part_k = 1 AND id IN (1, 3, 4) ORDER BY id"
        ),
        ["1|20", "4|50"]
    );

    // 5. Aggregate projection MUST be bypassed under FINAL.
    assert_eq!(
        rows(
            &mut db,
            "SELECT tag, count(), sum(val) FROM orders_f FINAL GROUP BY tag ORDER BY tag"
        ),
        ["fresh|2|70", "keep|1|100"]
    );

    // 6. ORDER BY ... LIMIT N bypasses RankedScan / ordered projection.
    assert_eq!(
        rows(
            &mut db,
            "SELECT id, val FROM orders_f FINAL ORDER BY val DESC LIMIT 2"
        ),
        ["2|100", "4|50"]
    );

    // 7. ALIAS computed column evaluates post-fold.
    assert_eq!(
        rows(
            &mut db,
            "SELECT id, doubled FROM orders_f FINAL WHERE id = 1"
        ),
        ["1|40"]
    );

    // 8. JOIN with FINAL on both sides (verifies RuntimeFilter & Weighted join safety).
    run(
        &mut db,
        &[
            "CREATE TABLE dim_f (id Int64, label String) ENGINE = ColumnStore ORDER BY id \
             SETTINGS merge_mode = 'replace'",
            "SYSTEM STOP MERGES dim_f",
            "INSERT INTO dim_f VALUES (1, 'old-one'), (2, 'two'), (3, 'three'), (4, 'four')",
            "INSERT INTO dim_f VALUES (1, 'new-one')",
        ],
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT o.id, o.val, d.label \
             FROM orders_f FINAL AS o \
             INNER JOIN dim_f FINAL AS d ON o.id = d.id \
             WHERE o.val >= 20 \
             ORDER BY o.id"
        ),
        ["1|20|new-one", "2|100|two", "4|50|four"]
    );

    // Also verify non-key join predicate (would trigger RuntimeFilter on non-key column `val` if unguarded).
    run(
        &mut db,
        &[
            "CREATE TABLE filter_vals (v Int64) ENGINE = MemoryStore",
            "INSERT INTO filter_vals VALUES (10), (20)",
        ],
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT o.id, o.val FROM orders_f FINAL AS o \
             INNER JOIN filter_vals AS f ON o.val = f.v ORDER BY o.id"
        ),
        ["1|20"]
    );

    // 9. EXPLAIN and EXPLAIN ANALYZE display FINAL markers.
    let explain = rows(&mut db, "EXPLAIN SELECT id, val FROM orders_f FINAL").join("\n");
    assert!(
        explain.contains("FINAL"),
        "expected FINAL in EXPLAIN output:\n{explain}"
    );
    let analyze = rows(
        &mut db,
        "EXPLAIN ANALYZE SELECT id, val FROM orders_f FINAL",
    )
    .join("\n");
    assert!(
        analyze.to_ascii_lowercase().contains("final"),
        "expected final marker in EXPLAIN ANALYZE output:\n{analyze}"
    );
}

// ============================================================================
// 5. MVCC Transactions, Lightweight DML Safety & read_merged_final Semantics
// ============================================================================

#[test]
fn mvcc_transactions_dml_and_read_merged_final_semantics() {
    let dir = TempDir::new("mvcc_dml");
    let (mut c1, mut c2) = dir.open_pair();

    run(
        &mut c1,
        &[
            "CREATE TABLE rep_tx (id Int64, ver UInt64, del UInt8, v String) \
             ENGINE = ColumnStore ORDER BY id \
             SETTINGS merge_mode = 'replace', merge_version_column = 'ver', merge_delete_column = 'del'",
            "CREATE TABLE sum_tx (id Int64, n Int64) \
             ENGINE = ColumnStore ORDER BY id \
             SETTINGS merge_mode = 'sum'",
            "SYSTEM STOP MERGES rep_tx",
            "SYSTEM STOP MERGES sum_tx",
            "INSERT INTO rep_tx VALUES (1, 1, 0, 'base-1'), (2, 1, 0, 'base-2')",
            "INSERT INTO sum_tx VALUES (1, 10), (2, 20)",
        ],
    );

    // Open transaction in c1: stage newer version, tombstone, and summand.
    run(
        &mut c1,
        &[
            "BEGIN",
            "INSERT INTO rep_tx VALUES (1, 2, 0, 'tx-1'), (2, 2, 1, 'tx-2-del')",
            "INSERT INTO sum_tx VALUES (1, 5)",
        ],
    );

    // c1 sees its own uncommitted staged part folded as newest; c2 still sees pre-tx committed state.
    assert_eq!(
        rows(&mut c1, "SELECT id, v FROM rep_tx FINAL ORDER BY id"),
        ["1|tx-1"]
    );
    assert_eq!(
        rows(&mut c1, "SELECT id, n FROM sum_tx FINAL ORDER BY id"),
        ["1|15", "2|20"]
    );
    assert_eq!(
        rows(&mut c2, "SELECT id, v FROM rep_tx FINAL ORDER BY id"),
        ["1|base-1", "2|base-2"]
    );
    assert_eq!(
        rows(&mut c2, "SELECT id, n FROM sum_tx FINAL ORDER BY id"),
        ["1|10", "2|20"]
    );

    // ROLLBACK restores pre-tx state cleanly.
    run(&mut c1, &["ROLLBACK"]);
    assert_eq!(
        rows(&mut c1, "SELECT id, v FROM rep_tx FINAL ORDER BY id"),
        ["1|base-1", "2|base-2"]
    );
    assert_eq!(
        rows(&mut c1, "SELECT id, n FROM sum_tx FINAL ORDER BY id"),
        ["1|10", "2|20"]
    );

    // COMMIT makes staged folded rows visible to c2.
    run(
        &mut c1,
        &[
            "BEGIN",
            "INSERT INTO rep_tx VALUES (1, 2, 0, 'committed-1')",
            "INSERT INTO sum_tx VALUES (1, 7)",
            "COMMIT",
        ],
    );
    assert_eq!(
        rows(&mut c2, "SELECT id, v FROM rep_tx FINAL ORDER BY id"),
        ["1|committed-1", "2|base-2"]
    );
    assert_eq!(
        rows(&mut c2, "SELECT id, n FROM sum_tx FINAL ORDER BY id"),
        ["1|17", "2|20"]
    );

    // DML safety: SET read_merged_final = 1 MUST NOT break row-addressed UPDATE or DELETE.
    run(
        &mut c1,
        &[
            "CREATE TABLE dml_t (id Int64, v String) ENGINE = ColumnStore ORDER BY id \
             SETTINGS merge_mode = 'replace', max_merge_bytes = 1, max_merge_bytes_when_busy = 1",
            "INSERT INTO dml_t VALUES (1, 'a'), (2, 'b')",
            "SET read_merged_final = 1",
            "UPDATE dml_t SET v = 'a2' WHERE id = 1",
            "DELETE FROM dml_t WHERE id = 2",
        ],
    );
    assert_eq!(
        rows(&mut c1, "SELECT id, v FROM dml_t ORDER BY id"),
        ["1|a2"]
    );
    run(&mut c1, &["SET read_merged_final = 0"]);

    // Standard mode, MemoryStore, View, CTE, subquery, and system table FINAL vs read_merged_final.
    run(
        &mut c1,
        &[
            "CREATE TABLE std_t (id Int64, v String) ENGINE = ColumnStore ORDER BY id",
            "INSERT INTO std_t VALUES (1, 'x'), (1, 'y')",
            "CREATE TABLE mem_t (id Int64, v String) ENGINE = MemoryStore",
            "INSERT INTO mem_t VALUES (1, 'm')",
            "CREATE VIEW v_rep AS SELECT id, v FROM rep_tx",
        ],
    );
    // Standard ColumnStore: FINAL and read_merged_final = 1 are zero-overhead no-ops.
    assert_eq!(
        rows(&mut c1, "SELECT id, v FROM std_t FINAL ORDER BY v"),
        ["1|x", "1|y"]
    );
    assert_eq!(
        rows(
            &mut c1,
            "SELECT id, v FROM std_t ORDER BY v SETTINGS read_merged_final = 1"
        ),
        ["1|x", "1|y"]
    );

    // Explicit FINAL is rejected with UnsupportedFeature on MemoryStore, views, CTEs, system tables.
    query_fails(
        &mut c1,
        "SELECT * FROM mem_t FINAL",
        ErrorCode::UnsupportedFeature,
    );
    query_fails(
        &mut c1,
        "SELECT * FROM v_rep FINAL",
        ErrorCode::UnsupportedFeature,
    );
    query_fails(
        &mut c1,
        "WITH c AS (SELECT * FROM rep_tx) SELECT * FROM c FINAL",
        ErrorCode::UnsupportedFeature,
    );
    query_fails(
        &mut c1,
        "SELECT * FROM system.data_parts FINAL",
        ErrorCode::UnsupportedFeature,
    );

    // read_merged_final = 1 is a harmless no-op on MemoryStore/system tables and folds base tables
    // underneath views and CTEs.
    assert_eq!(
        rows(
            &mut c1,
            "SELECT id, v FROM mem_t SETTINGS read_merged_final = 1"
        ),
        ["1|m"]
    );
    assert_eq!(
        rows(
            &mut c1,
            "SELECT id, v FROM v_rep ORDER BY id SETTINGS read_merged_final = 1"
        ),
        ["1|committed-1", "2|base-2"]
    );
    assert_eq!(
        rows(
            &mut c1,
            "WITH c AS (SELECT id, v FROM rep_tx) SELECT id, v FROM c ORDER BY id SETTINGS read_merged_final = 1"
        ),
        ["1|committed-1", "2|base-2"]
    );
}

// ============================================================================
// 6. TTL Interaction With Retained Tombstones
// ============================================================================

#[test]
fn ttl_preserves_tombstones_on_partial_merge_and_expires_live_rows() {
    let mut db = mem();
    run(
        &mut db,
        &[
            "CREATE TABLE ttl_rep (
                k Int64,
                ver UInt64,
                del UInt8,
                ts DateTime,
                v String
            ) ENGINE = ColumnStore
            ORDER BY k
            TTL ts + INTERVAL 1 DAY DELETE
            SETTINGS merge_mode = 'replace', merge_version_column = 'ver', \
                     merge_delete_column = 'del', max_merge_parts = 2",
            "SYSTEM STOP MERGES ttl_rep",
            // Part 1 (larger): k=1 live with future ts + 40 unexpired filler rows + k=2 expired live row.
            "INSERT INTO ttl_rep \
             SELECT 1, 1, 0, to_datetime('2099-01-01 00:00:00'), 'live-k1' \
             UNION ALL \
             SELECT 2, 1, 0, to_datetime('2020-01-01 00:00:00'), 'expired-k2' \
             UNION ALL \
             SELECT number + 100, 1, 0, to_datetime('2099-01-01 00:00:00'), concat('payload-', to_string(number)) FROM numbers(40)",
            // Parts 2 & 3: tombstones for k=1 with an EXPIRED timestamp.
            "INSERT INTO ttl_rep VALUES (1, 2, 1, to_datetime('2020-01-01 00:00:00'), 'del2')",
            "INSERT INTO ttl_rep VALUES (1, 3, 1, to_datetime('2020-01-01 00:00:00'), 'del3')",
        ],
    );

    // Partial merge merges Parts 2 & 3 -> retained tombstone MUST NOT be purged by TTL DELETE.
    optimize_stopped(&mut db, "ttl_rep", "OPTIMIZE TABLE ttl_rep");
    assert_eq!(active_parts(&mut db, "ttl_rep"), ["all_1_1_0", "all_2_3_1"]);
    assert_eq!(
        rows(&mut db, "SELECT k FROM ttl_rep FINAL WHERE k = 1"),
        Vec::<String>::new()
    );

    // Full-partition OPTIMIZE TABLE ... FINAL drops the tombstone AND expires k=2.
    optimize_stopped(&mut db, "ttl_rep", "OPTIMIZE TABLE ttl_rep FINAL");
    assert_eq!(active_parts(&mut db, "ttl_rep").len(), 1);
    assert_eq!(
        rows(&mut db, "SELECT k FROM ttl_rep WHERE k IN (1, 2)"),
        Vec::<String>::new()
    );
    assert_eq!(rows(&mut db, "SELECT count() FROM ttl_rep"), ["40"]);
}

// ============================================================================
// 7. Disk Persistence & Online Backup / Restore
// ============================================================================

#[test]
fn disk_persistence_and_online_backup_restore() {
    let db_dir = TempDir::new("persist_src");
    let restore_dir = TempDir::new("persist_dst");
    let bk_root = TempDir::new("persist_bk");

    let open_with_bk = |dir: &Path| {
        let cfg = EngineConfig {
            backups: BackupsConfig {
                allowed_paths: vec![bk_root.path().to_path_buf()],
                ..BackupsConfig::default()
            },
            ..EngineConfig::default()
        };
        Connection::open_with_config(dir, cfg).expect("open connection")
    };

    {
        let mut db = open_with_bk(db_dir.path());
        run(
            &mut db,
            &[
                "CREATE TABLE rep_disk (k Int64, ver UInt64, del UInt8, v String) \
                 ENGINE = ColumnStore ORDER BY k \
                 SETTINGS merge_mode = 'replace', merge_version_column = 'ver', merge_delete_column = 'del'",
                "CREATE TABLE sum_disk (k Int64, qty Int64, label String) \
                 ENGINE = ColumnStore ORDER BY k \
                 SETTINGS merge_mode = 'sum', merge_sum_columns = 'qty'",
                "SYSTEM STOP MERGES rep_disk",
                "SYSTEM STOP MERGES sum_disk",
                "INSERT INTO rep_disk VALUES (1, 1, 0, 'v1'), (2, 1, 0, 'gone')",
                "INSERT INTO rep_disk VALUES (1, 2, 0, 'v2'), (2, 2, 1, 'del')",
                "INSERT INTO sum_disk VALUES (1, 10, 'a'), (2, 5, 'x')",
                "INSERT INTO sum_disk VALUES (1, 15, 'b')",
            ],
        );

        let bk_rep = bk_root.path().join("bk_rep");
        let bk_sum = bk_root.path().join("bk_sum");
        let r1 = db
            .query(&format!(
                "BACKUP TABLE default.rep_disk TO File('{}')",
                sql_path(&bk_rep)
            ))
            .expect("backup rep_disk");
        assert_eq!(r1.rows[0][1], Value::string("completed"));
        let r2 = db
            .query(&format!(
                "BACKUP TABLE default.sum_disk TO File('{}')",
                sql_path(&bk_sum)
            ))
            .expect("backup sum_disk");
        assert_eq!(r2.rows[0][1], Value::string("completed"));
    }

    // Reopen original database on disk and confirm merge settings & FINAL reads survived restart.
    {
        let mut db = open_with_bk(db_dir.path());
        let rep_ddl = single_text(&mut db, "SHOW CREATE TABLE rep_disk");
        assert!(rep_ddl.contains("merge_mode = 'replace'"), "{rep_ddl}");
        assert!(
            rep_ddl.contains("merge_version_column = 'ver'"),
            "{rep_ddl}"
        );
        assert!(rep_ddl.contains("merge_delete_column = 'del'"), "{rep_ddl}");
        let sum_ddl = single_text(&mut db, "SHOW CREATE TABLE sum_disk");
        assert!(sum_ddl.contains("merge_mode = 'sum'"), "{sum_ddl}");
        assert!(sum_ddl.contains("merge_sum_columns = 'qty'"), "{sum_ddl}");

        assert_eq!(
            rows(&mut db, "SELECT k, v FROM rep_disk FINAL ORDER BY k"),
            ["1|v2"]
        );
        assert_eq!(
            rows(
                &mut db,
                "SELECT k, qty, label FROM sum_disk FINAL ORDER BY k"
            ),
            ["1|25|b", "2|5|x"]
        );
        run(
            &mut db,
            &[
                "OPTIMIZE TABLE rep_disk FINAL",
                "OPTIMIZE TABLE sum_disk FINAL",
            ],
        );
        assert_eq!(
            rows(&mut db, "SELECT k, v FROM rep_disk ORDER BY k"),
            ["1|v2"]
        );
        assert_eq!(
            rows(&mut db, "SELECT k, qty, label FROM sum_disk ORDER BY k"),
            ["1|25|b", "2|5|x"]
        );
    }

    // Restore backups into a fresh database and confirm settings, FINAL, and OPTIMIZE FINAL match.
    {
        let mut dst = open_with_bk(restore_dir.path());
        let bk_rep = bk_root.path().join("bk_rep");
        let bk_sum = bk_root.path().join("bk_sum");
        let r1 = dst
            .query(&format!(
                "RESTORE TABLE default.rep_disk FROM File('{}')",
                sql_path(&bk_rep)
            ))
            .expect("restore rep_disk");
        assert_eq!(r1.rows[0][1], Value::string("completed"));
        let r2 = dst
            .query(&format!(
                "RESTORE TABLE default.sum_disk FROM File('{}')",
                sql_path(&bk_sum)
            ))
            .expect("restore sum_disk");
        assert_eq!(r2.rows[0][1], Value::string("completed"));

        let rep_ddl = single_text(&mut dst, "SHOW CREATE TABLE rep_disk");
        assert!(rep_ddl.contains("merge_mode = 'replace'"), "{rep_ddl}");
        assert!(
            rep_ddl.contains("merge_version_column = 'ver'"),
            "{rep_ddl}"
        );
        assert!(rep_ddl.contains("merge_delete_column = 'del'"), "{rep_ddl}");
        let sum_ddl = single_text(&mut dst, "SHOW CREATE TABLE sum_disk");
        assert!(sum_ddl.contains("merge_mode = 'sum'"), "{sum_ddl}");
        assert!(sum_ddl.contains("merge_sum_columns = 'qty'"), "{sum_ddl}");

        assert_eq!(
            rows(&mut dst, "SELECT k, v FROM rep_disk FINAL ORDER BY k"),
            ["1|v2"]
        );
        assert_eq!(
            rows(
                &mut dst,
                "SELECT k, qty, label FROM sum_disk FINAL ORDER BY k"
            ),
            ["1|25|b", "2|5|x"]
        );
        run(
            &mut dst,
            &[
                "OPTIMIZE TABLE rep_disk FINAL",
                "OPTIMIZE TABLE sum_disk FINAL",
            ],
        );
        assert_eq!(
            rows(&mut dst, "SELECT k, v FROM rep_disk ORDER BY k"),
            ["1|v2"]
        );
        assert_eq!(
            rows(&mut dst, "SELECT k, qty, label FROM sum_disk ORDER BY k"),
            ["1|25|b", "2|5|x"]
        );
    }
}

// ============================================================================
// 8. Non-Identity Partitions, Overflow, Schema Evolution, Parallelism & Limits
// ============================================================================

#[test]
fn final_non_identity_partition_pruning_soundness() {
    let mut db = mem();

    // Non-identity PARTITION BY expression (`to_yyyymm(ts)`) with replace + version + delete:
    // filtering by `ts` under FINAL must NOT prune Part 2 via per-part col_minmax bounds and
    // resurrect deleted or superseded rows from Part 1 in the same partition.
    run(
        &mut db,
        &[
            "CREATE TABLE non_id_rep (
                ts Date,
                id Int64,
                del UInt8,
                v String
            ) ENGINE = ColumnStore
            PARTITION BY to_yyyymm(ts)
            ORDER BY id
            SETTINGS merge_mode = 'replace', merge_version_column = 'ts', merge_delete_column = 'del'",
            "SYSTEM STOP MERGES non_id_rep",
            "INSERT INTO non_id_rep VALUES \
                ('2026-01-05', 1, 0, 'old-deleted'), \
                ('2026-01-05', 2, 0, 'old-replaced'), \
                ('2026-01-05', 3, 0, 'kept')",
            "INSERT INTO non_id_rep VALUES \
                ('2026-01-20', 1, 1, 'del'), \
                ('2026-01-20', 2, 0, 'new-replaced')",
            "INSERT INTO non_id_rep VALUES ('2026-02-10', 4, 0, 'feb-row')",
        ],
    );

    assert_eq!(
        rows(
            &mut db,
            "SELECT id, v FROM non_id_rep FINAL WHERE ts = '2026-01-05' ORDER BY id"
        ),
        ["3|kept"]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT id, v FROM non_id_rep FINAL WHERE ts IN ('2026-01-05') ORDER BY id"
        ),
        ["3|kept"]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT id, v FROM non_id_rep FINAL WHERE to_yyyymm(ts) = 202601 ORDER BY id"
        ),
        ["2|new-replaced", "3|kept"]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT id, v FROM non_id_rep FINAL WHERE to_yyyymm(ts) = 202602 ORDER BY id"
        ),
        ["4|feb-row"]
    );

    // Same non-identity PARTITION BY under sum mode: filtering by `ts` must not drop summands
    // from another part in the same partition.
    run(
        &mut db,
        &[
            "CREATE TABLE non_id_sum (
                ts Date,
                id Int64,
                qty Int64
            ) ENGINE = ColumnStore
            PARTITION BY to_yyyymm(ts)
            ORDER BY id
            SETTINGS merge_mode = 'sum', merge_sum_columns = 'qty'",
            "SYSTEM STOP MERGES non_id_sum",
            "INSERT INTO non_id_sum VALUES ('2026-01-05', 1, 10)",
            "INSERT INTO non_id_sum VALUES ('2026-01-20', 1, 25)",
        ],
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT id, qty FROM non_id_sum FINAL WHERE ts = '2026-01-05'"
        ),
        Vec::<String>::new()
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT id, qty FROM non_id_sum FINAL WHERE ts = '2026-01-20'"
        ),
        ["1|35"]
    );
}

#[test]
fn sum_mode_decimal_overflow_and_integer_wrapping() {
    let mut db = mem();

    // Wrapping integer arithmetic at declared bit widths under both FINAL and OPTIMIZE FINAL.
    run(
        &mut db,
        &[
            "CREATE TABLE sum_wrap (
                k Int64,
                u UInt8,
                s Int8
            ) ENGINE = ColumnStore
            ORDER BY k
            SETTINGS merge_mode = 'sum', merge_sum_columns = 'u, s'",
            "SYSTEM STOP MERGES sum_wrap",
            "INSERT INTO sum_wrap VALUES (1, 250, 120)",
            "INSERT INTO sum_wrap VALUES (1, 10, 10)",
        ],
    );
    assert_eq!(
        rows(&mut db, "SELECT k, u, s FROM sum_wrap FINAL ORDER BY k"),
        ["1|4|-126"]
    );
    optimize_stopped(&mut db, "sum_wrap", "OPTIMIZE TABLE sum_wrap FINAL");
    assert_eq!(
        rows(&mut db, "SELECT k, u, s FROM sum_wrap ORDER BY k"),
        ["1|4|-126"]
    );

    // Checked Decimal summation returns ErrorCode::DecimalOverflow under both FINAL and
    // OPTIMIZE TABLE ... FINAL when the accumulated value exceeds Decimal(9, 2)'s 32-bit width.
    run(
        &mut db,
        &[
            "CREATE TABLE sum_dec_ovf (
                k Int64,
                d Decimal(9, 2)
            ) ENGINE = ColumnStore
            ORDER BY k
            SETTINGS merge_mode = 'sum', merge_sum_columns = 'd'",
            "SYSTEM STOP MERGES sum_dec_ovf",
            "INSERT INTO sum_dec_ovf VALUES (1, 9999999.99)",
            "INSERT INTO sum_dec_ovf VALUES (1, 9999999.99)",
            "INSERT INTO sum_dec_ovf VALUES (1, 9999999.99)",
        ],
    );
    query_fails(
        &mut db,
        "SELECT k, d FROM sum_dec_ovf FINAL",
        ErrorCode::DecimalOverflow,
    );
    run(&mut db, &["SYSTEM START MERGES sum_dec_ovf"]);
    fails(
        &mut db,
        "OPTIMIZE TABLE sum_dec_ovf FINAL",
        ErrorCode::DecimalOverflow,
    );
    run(&mut db, &["SYSTEM STOP MERGES sum_dec_ovf"]);
}

#[test]
fn alter_add_default_expr_and_type_widening_under_final() {
    let mut db = mem();

    // replace mode: type widening (Int32 -> Int64) and ADD COLUMN ... DEFAULT expr across old
    // and new parts under both FINAL and OPTIMIZE FINAL.
    run(
        &mut db,
        &[
            "CREATE TABLE evolve_rep (
                id Int64,
                ver UInt64,
                qty Int32
            ) ENGINE = ColumnStore
            ORDER BY id
            SETTINGS merge_mode = 'replace', merge_version_column = 'ver'",
            "SYSTEM STOP MERGES evolve_rep",
            "INSERT INTO evolve_rep VALUES (1, 1, 10), (2, 1, 20)",
            "ALTER TABLE evolve_rep MODIFY COLUMN qty Int64 SETTINGS wait_for_alter = 0",
            "ALTER TABLE evolve_rep ADD COLUMN tag_score Int64 DEFAULT qty * 10 + 1",
            "INSERT INTO evolve_rep VALUES (1, 2, 5000000000, 999)",
        ],
    );
    let expected_rep = ["1|5000000000|999", "2|20|201"];
    assert_eq!(
        rows(
            &mut db,
            "SELECT id, qty, tag_score FROM evolve_rep FINAL ORDER BY id"
        ),
        expected_rep
    );
    optimize_stopped(&mut db, "evolve_rep", "OPTIMIZE TABLE evolve_rep FINAL");
    assert_eq!(
        rows(
            &mut db,
            "SELECT id, qty, tag_score FROM evolve_rep ORDER BY id"
        ),
        expected_rep
    );

    // sum mode: type widening on a summed column + ADD COLUMN ... DEFAULT expr across parts.
    run(
        &mut db,
        &[
            "CREATE TABLE evolve_sum (
                id Int64,
                qty Int32
            ) ENGINE = ColumnStore
            ORDER BY id
            SETTINGS merge_mode = 'sum', merge_sum_columns = 'qty'",
            "SYSTEM STOP MERGES evolve_sum",
            "INSERT INTO evolve_sum VALUES (1, 100), (2, 50)",
            "ALTER TABLE evolve_sum MODIFY COLUMN qty Int64 SETTINGS wait_for_alter = 0",
            "ALTER TABLE evolve_sum ADD COLUMN bonus Int64 DEFAULT qty + 5",
            "INSERT INTO evolve_sum VALUES (1, 3000000000, 77)",
        ],
    );
    let expected_sum = ["1|3000000100|77", "2|50|55"];
    assert_eq!(
        rows(
            &mut db,
            "SELECT id, qty, bonus FROM evolve_sum FINAL ORDER BY id"
        ),
        expected_sum
    );
    optimize_stopped(&mut db, "evolve_sum", "OPTIMIZE TABLE evolve_sum FINAL");
    assert_eq!(
        rows(&mut db, "SELECT id, qty, bonus FROM evolve_sum ORDER BY id"),
        expected_sum
    );
}

#[test]
fn final_parallel_suppression_and_count_read_limit() {
    let mut db = mem();
    run(
        &mut db,
        &[
            "CREATE TABLE big_sum (
                id Int64,
                qty Int64
            ) ENGINE = ColumnStore
            ORDER BY id
            SETTINGS merge_mode = 'sum', merge_sum_columns = 'qty'",
            "SYSTEM STOP MERGES big_sum",
            "INSERT INTO big_sum SELECT number, 1 FROM numbers(2500)",
            "INSERT INTO big_sum SELECT number, 1 FROM numbers(2500)",
            "INSERT INTO big_sum SELECT number, 1 FROM numbers(2500)",
            "INSERT INTO big_sum SELECT number, 1 FROM numbers(2500)",
            "SET max_workers = 4, merge_min_rows_per_task = 1",
        ],
    );
    assert_eq!(active_parts(&mut db, "big_sum").len(), 4);

    // Raw multi-part scan engages Parallel workers; FINAL suppresses Parallel execution.
    // Static EXPLAIN describes the plan before `mark_parallel`, so verify via EXPLAIN ANALYZE.
    let raw_explain = rows(&mut db, "EXPLAIN ANALYZE SELECT sum(qty) FROM big_sum").join("\n");
    assert!(
        raw_explain.contains("Parallel"),
        "expected Parallel in raw multi-part EXPLAIN ANALYZE:\n{raw_explain}"
    );
    let final_explain = rows(
        &mut db,
        "EXPLAIN ANALYZE SELECT sum(qty) FROM big_sum FINAL",
    )
    .join("\n");
    assert!(
        !final_explain.contains("Parallel"),
        "expected Parallel to be suppressed under FINAL:\n{final_explain}"
    );

    assert_eq!(
        rows(&mut db, "SELECT count(), sum(qty) FROM big_sum FINAL"),
        ["2500|10000"]
    );
    assert_eq!(rows(&mut db, "SELECT count() FROM big_sum FINAL"), ["2500"]);

    // count() under FINAL drains via next_block and enforces max_read_rows / deadline checks.
    query_fails(
        &mut db,
        "SELECT count() FROM big_sum FINAL SETTINGS max_read_rows = 10",
        ErrorCode::ReadRowsLimitExceeded,
    );

    run(&mut db, &["SET max_workers = 1"]);
}
