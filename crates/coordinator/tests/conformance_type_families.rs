/*!
 * Every data type family and alias of the reference engine (26.8), as a column: created, written,
 * read back, named by `toTypeName`, and converted to `String`.
 *
 * `tests/golden/families.tsv` holds the reference's answers to the cases in
 * `families.cases`, written by `crates/coordinator-types/tests/golden/gen.sh` from the
 * reference server (cargo never runs it). Its first line is the list of the names in
 * `system.data_type_families`; every other line is one case:
 *
 * - `TYPE<TAB>INSERT[<TAB>READ]<TAB>NAME<TAB>VALUE` — a table with the one column
 *   `c TYPE`, the rest of the `INSERT` that writes its row, the expression the row is
 *   read back with (`CAST(c AS String)` when there is none), and the reference's
 *   `toTypeName(c)` and value read, TSV-escaped;
 * - `TYPE<TAB>INSERT[<TAB>READ]<TAB>!ERROR_NAME` — the error of the first statement
 *   that fails.
 */

#[path = "../../coordinator-functions/tests/golden/reference_sql.rs"]
mod reference_sql;

use std::collections::BTreeSet;

use coordinator::{Connection, Value};

/** The golden file: the cases with the reference's answers. */
const GOLDEN: &str = include_str!("golden/families.tsv");

/** The first line of the golden file, which lists the names of `system.data_type_families`. */
const FAMILIES_LINE: &str = "system.data_type_families\t";

/** One case of the golden file. */
struct Case<'g> {
    /** The column type. */
    ty: &'g str,
    /** The rest of the `INSERT` statement. */
    insert: &'g str,
    /** The expression the row is read back with. */
    read: &'g str,
    /** The expected reference answer, as the golden file writes it. */
    want: String,
}

/**
 * The cases of the golden file. A line has the two or three fields of its case, then
 * one field for an error or two for an answer.
 */
fn cases() -> Vec<Case<'static>> {
    GOLDEN
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with(FAMILIES_LINE))
        .map(|line| {
            let fields: Vec<&str> = line.split('\t').collect();
            let answer = if fields.last().is_some_and(|f| f.starts_with('!')) {
                1
            } else {
                2
            };
            let (case, want) = fields.split_at(fields.len() - answer);
            assert!(
                matches!(case.len(), 2 | 3),
                "a golden line of {} fields: {line}",
                fields.len()
            );
            Case {
                ty: case[0],
                insert: case[1],
                read: case.get(2).copied().unwrap_or("CAST(c AS String)"),
                want: want.join("\t"),
            }
        })
        .collect()
}

/** The family a column type names: its name before the parameters (`Decimal` of `Decimal(10, 2)`). */
fn family(ty: &str) -> &str {
    ty.split('(').next().unwrap_or(ty).trim()
}

/**
 * One value as a TabSeparated field: `\`, `'`, tab, newline, and NUL escaped as
 * The engine escapes them, so the reference's output compares with the golden text as
 * written.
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
            '\0' => out.push_str("\\0"),
            other => out.push(other),
        }
    }
    out
}

/** The case run on a fresh database, written as the golden file writes an answer. */
fn run(case: &Case<'_>) -> String {
    let mut db = Connection::open_in_memory().expect("open an in-memory database");
    for sql in [
        format!("CREATE TABLE t (c {})", case.ty),
        format!("INSERT INTO t {}", reference_sql::project_sql(case.insert)),
    ] {
        if let Err(e) = db.execute(&sql) {
            return format!("!{}", e.error_code().name());
        }
    }
    let read = reference_sql::project_sql(case.read);
    match db.query(&format!("SELECT toTypeName(c), {read} FROM t")) {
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
fn every_family_and_alias_has_a_case() {
    let names = GOLDEN
        .lines()
        .find_map(|line| line.strip_prefix(FAMILIES_LINE))
        .expect("the golden file lists the families");
    let cases = cases();
    let covered: BTreeSet<&str> = cases.iter().map(|c| family(c.ty)).collect();
    let missing: Vec<&str> = names
        .split(',')
        .filter(|name| !covered.contains(name))
        .collect();
    assert!(
        missing.is_empty(),
        "families and aliases without a case: {missing:?}"
    );
}

#[test]
fn a_column_of_every_family_reads_back_as_in_reference() {
    let cases = cases();
    let failures: Vec<String> = cases
        .iter()
        .filter_map(|case| {
            let got = run(case);
            (got != case.want).then(|| {
                format!(
                    "{} / {} / {}\n    reference: {}\n    engine:     {got}",
                    case.ty, case.insert, case.read, case.want
                )
            })
        })
        .collect();
    assert!(
        failures.is_empty(),
        "{} of {} cases differ:\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n")
    );
}
