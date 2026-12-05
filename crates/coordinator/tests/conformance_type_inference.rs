/*!
 * The static types the planner gives expressions, checked against the reference engine (26.8).
 *
 * `tests/golden/type_inference.tsv` holds the reference's answers to the queries in
 * `type_inference.cases`, written by `crates/coordinator-types/tests/golden/gen.sh`
 * from the reference server (cargo never runs it). Every query asks for types with
 * `toTypeName`, which the planner folds into a constant from the static type of its
 * argument, so a query's rows are the types the binder computed. The cases cover
 * literals, columns, operators, conditionals, casts, scalar functions, aggregates,
 * GROUP BY, window functions, subqueries, derived tables, set operations, common table
 * expressions (recursive ones included), and joins with their NULL-extended sides.
 * The bitwise operators are not here: the reference has no such operators, and their
 * result types are the `bit_and`, `bit_or`, ... rows of the `coordinator-types` golden
 * files.
 *
 * A line of the golden file is one of:
 *
 * - `setup<TAB>SQL<TAB>` — a statement run once, in file order, before the queries;
 * - `SQL<TAB>RESULT` — a query and the reference's TabSeparated output: values TSV-escaped,
 *   columns joined by tabs, rows joined by a literal `\n`; or `!ERROR_NAME` when the
 *   query fails.
 *
 * Column type inference below uses the same REALIZED and ALIAS declarations as
 * the reference engine (26.8), with independently recorded expected types.
 */

use coordinator::{Connection, ErrorCode, Value};
use std::sync::atomic::{AtomicU64, Ordering};

/** The golden file: the cases with the reference's answers. */
const GOLDEN: &str = include_str!("golden/type_inference.tsv");

/**
 * One value as a TabSeparated field: `\`, `'`, tab, and newline escaped as the engine
 * escapes them, so the reference's output compares with the golden text as written.
 */
fn tsv_field(value: &Value) -> String {
    let text = match value {
        Value::String(s) => String::from_utf8_lossy(s).into_owned(),
        Value::Null => return "\\N".to_string(),
        other => format!("{other:?}"),
    };
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            other => out.push(other),
        }
    }
    out
}

/**
 * The result of `sql` on `db` as the golden file writes it: rows of tab-joined
 * TSV fields joined by a literal `\n`, or `!NAME` with the code's name when the query
 * fails.
 */
fn shown(db: &mut Connection, sql: &str) -> String {
    match db.query(sql) {
        Ok(result) => result
            .rows
            .iter()
            .map(|row| row.iter().map(tsv_field).collect::<Vec<_>>().join("\t"))
            .collect::<Vec<_>>()
            .join("\\n"),
        Err(e) => format!("!{}", e.error_code().name()),
    }
}

#[test]
fn expression_types_match_reference() {
    let mut db = Connection::open_in_memory().unwrap();
    let mut failures = Vec::new();
    let mut total = 0;
    for (index, line) in GOLDEN
        .lines()
        .enumerate()
        .filter(|(_, line)| !line.is_empty())
    {
        if let Some(rest) = line.strip_prefix("setup\t") {
            let (sql, _) = rest.split_once('\t').unwrap_or((rest, ""));
            if let Err(e) = db.execute(sql) {
                panic!(
                    "line {}: setup failed\n  sql: {sql}\n  error: {e:?}",
                    index + 1
                );
            }
            continue;
        }
        total += 1;
        // A query has no tab, so the first one ends it; the result may hold more.
        let (sql, want) = line.split_once('\t').unwrap_or((line, ""));
        let got = shown(&mut db, sql);
        if got != want {
            failures.push(format!(
                "line {}: {sql}\n    reference: {want}\n    engine:     {got}",
                index + 1
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {total} golden cases differ:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/** The `toTypeName` of each of `columns` of `table`, tab-joined, as [`shown`] prints a row. */
fn column_types(db: &mut Connection, table: &str, columns: &[&str]) -> String {
    let list: Vec<String> = columns.iter().map(|c| format!("toTypeName({c})")).collect();
    shown(db, &format!("SELECT {} FROM {table}", list.join(", ")))
}

/**
 * The DDL of a table whose columns are all typed from their expressions, with the types
 * the reference engine (26.8) gives the equivalent `CREATE TABLE ... (a DEFAULT 1, c DEFAULT 1 + 1,
 * s DEFAULT 'x', d REALIZED a * 2, e ALIAS a / 2, f ALIAS d + e, n NULL DEFAULT 1,
 * x Nullable(Int32), g ALIAS x + 1, h ALIAS k + 1, k DEFAULT 300, z DEFAULT -1,
 * y DEFAULT 1.5)`. `h` reads `k`, declared after it.
 */
const INFERRED_DDL: &str = "(a DEFAULT 1, c DEFAULT (1 + 1), s DEFAULT 'x', d REALIZED (a * 2), e ALIAS (a / 2), \
     f ALIAS (d + e), n NULL DEFAULT 1, x Nullable(Int32), g ALIAS (x + 1), h ALIAS (k + 1), k DEFAULT 300, \
     z DEFAULT -1, y DEFAULT 1.5)";
const INFERRED_COLUMNS: &[&str] = &[
    "a", "c", "s", "d", "e", "f", "n", "x", "g", "h", "k", "z", "y",
];
const INFERRED_TYPES: &str = "UInt8\tUInt16\tString\tUInt16\tFloat64\tFloat64\tNullable(UInt8)\tNullable(Int32)\t\
     Nullable(Int64)\tUInt32\tUInt16\tInt8\tFloat64";

#[test]
fn columns_without_a_type_take_the_type_of_their_expression() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute(&format!("CREATE TABLE g {INFERRED_DDL}"))
        .unwrap();
    db.execute("INSERT INTO g(x) VALUES (1)").unwrap();
    assert_eq!(column_types(&mut db, "g", INFERRED_COLUMNS), INFERRED_TYPES);

    db.execute(&format!("CREATE TEMPORARY TABLE tg {INFERRED_DDL}"))
        .unwrap();
    db.execute("INSERT INTO tg(x) VALUES (1)").unwrap();
    assert_eq!(
        column_types(&mut db, "tg", INFERRED_COLUMNS),
        INFERRED_TYPES
    );
    db.execute("CREATE DATABASE aux").unwrap();
    db.execute(&format!("CREATE TABLE aux.ag {INFERRED_DDL}"))
        .unwrap();
    db.execute("INSERT INTO aux.ag(x) VALUES (1)").unwrap();
    assert_eq!(
        column_types(&mut db, "aux.ag", INFERRED_COLUMNS),
        INFERRED_TYPES
    );
}

#[test]
fn a_column_in_a_cycle_is_refused() {
    let mut db = Connection::open_in_memory().unwrap();
    // The type of `b` depends on itself, so the table is refused, as the engine refuses
    // it (CYCLIC_ALIASES).
    let err = db
        .execute("CREATE TABLE c(a Int32,  b ALIAS (b + 1))")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::CircularReference, "{err:?}");
    assert_eq!(shown(&mut db, "SELECT 1 FROM c"), "!UNKNOWN_TABLE");
}

#[test]
fn a_reopened_database_infers_the_same_types() {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!(
        "coordinator_type_inference_{}_{}.db",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_file(&path);
    {
        let mut db = Connection::open(&path).unwrap();
        db.execute(&format!("CREATE TABLE g {INFERRED_DDL}"))
            .unwrap();
        db.execute("INSERT INTO g(x) VALUES (1)").unwrap();
    }
    let mut db = Connection::open(&path).unwrap();
    let got = column_types(&mut db, "g", INFERRED_COLUMNS);
    drop(db);
    let _ = std::fs::remove_file(&path);
    assert_eq!(got, INFERRED_TYPES);
}
