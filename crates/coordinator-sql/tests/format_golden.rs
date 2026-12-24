/*!
 * The formatter's text checked against the reference engine (26.8), statement by statement.
 *
 * `tests/golden/format.tsv` holds, for each line of `format.cases`, the SQL as written,
 * then the reference's `formatQuerySingleLine` and `formatQuery` of it, TSV-escaped and
 * tab-separated; `crates/coordinator-types/tests/golden/gen.sh` writes it from the
 * reference server (cargo never runs it). This test parses each SQL with this engine's
 * parser and formats it in both layouts. Every formatted statement is parsed again
 * to check that catalog text is stable; successful CREATEs from the SQL fixtures
 * have the same check.
 */

#[path = "../../coordinator-functions/tests/golden/reference_sql.rs"]
mod reference_sql;

use coordinator_sql::{Layout, Statement, format_statement, parse};

/** A TabSeparated field with its escapes (`\n`, `\t`, `\\`, `\'`, ...) decoded. */
fn unescape(field: &str) -> String {
    let mut out = String::with_capacity(field.len());
    let mut chars = field.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('n') => out.push('\n'),
            Some('t') => out.push('\t'),
            Some('r') => out.push('\r'),
            Some('b') => out.push('\u{8}'),
            Some('f') => out.push('\u{c}'),
            Some('0') => out.push('\0'),
            Some(other) => out.push(other),
            None => out.push('\\'),
        }
    }
    out
}

/** The only statement of `sql`, parsed by this engine. */
fn statement(sql: &str) -> Result<Statement, String> {
    let mut ast = parse(sql).map_err(|e| format!("does not parse: {}", e.message()))?;
    if ast.statements.len() != 1 {
        return Err(format!("{} statements", ast.statements.len()));
    }
    Ok(ast.statements.remove(0))
}

/** Reparse canonical text and require the same text in the requested layout. */
fn round_trip(text: &str, layout: Layout) -> Result<(), String> {
    let parsed = statement(text)?;
    let again =
        format_statement(&parsed, layout).ok_or("reparsed statement cannot be formatted")?;
    if again != text {
        return Err(format!(
            "format is not stable:\n    first:  {text:?}\n    second: {again:?}"
        ));
    }
    Ok(())
}

#[test]
fn statements_format_as_in_reference() {
    let golden = include_str!("golden/format.tsv");
    let mut failures = Vec::new();
    let mut total = 0;
    for (index, line) in golden
        .lines()
        .enumerate()
        .filter(|(_, line)| !line.is_empty())
    {
        total += 1;
        let at = format!("format.tsv:{}", index + 1);
        let fields: Vec<&str> = line.split('\t').collect();
        let [sql, one_line, multi_line] = fields[..] else {
            failures.push(format!("{at}: the reference did not format it: {line}"));
            continue;
        };
        let (one_line, multi_line) = (
            reference_sql::project_sql(&unescape(one_line)),
            reference_sql::project_sql(&unescape(multi_line)),
        );
        let stmt = match statement(&reference_sql::project_sql(sql)) {
            Ok(stmt) => stmt,
            Err(e) => {
                failures.push(format!("{at}: {sql}\n    {e}"));
                continue;
            }
        };
        for (layout, want) in [
            (Layout::OneLine, &one_line),
            (Layout::MultiLine, &multi_line),
        ] {
            let got = format_statement(&stmt, layout).unwrap_or_default();
            if &got != want {
                failures.push(format!(
                    "{at}: {sql} ({layout:?})\n    reference: {want:?}\n    engine:     {got:?}"
                ));
            }
            if let Err(error) = round_trip(&got, layout) {
                failures.push(format!("{at}: {sql} ({layout:?})\n    {error}"));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {total} golden lines differ:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/** The native REALIZED clause keeps its canonical spelling in both layouts. */
#[test]
fn realized_cte_formats_in_both_layouts() {
    let sql = "WITH x AS REALIZED (SELECT 1) SELECT * FROM x";
    let stmt = statement(sql).unwrap();
    for (layout, expected) in [
        (Layout::OneLine, sql),
        (
            Layout::MultiLine,
            "WITH\n    x AS REALIZED\n    (\n        SELECT 1\n    )\nSELECT *\nFROM x",
        ),
    ] {
        assert_eq!(format_statement(&stmt, layout).as_deref(), Some(expected));
        round_trip(expected, layout).unwrap();
    }
}

/** `EXPLAIN` option variants format canonically and round-trip cleanly. */
#[test]
fn explain_options_format_and_round_trip() {
    for (sql, expected_one_line) in [
        ("EXPLAIN SELECT 1", "EXPLAIN SELECT 1"),
        ("EXPLAIN ANALYZE SELECT 1", "EXPLAIN ANALYZE SELECT 1"),
        ("EXPLAIN (ANALYZE) SELECT 1", "EXPLAIN (ANALYZE) SELECT 1"),
        (
            "EXPLAIN (ANALYZE, FORMAT JSON) SELECT 1",
            "EXPLAIN (ANALYZE, FORMAT JSON) SELECT 1",
        ),
        (
            "EXPLAIN ANALYZE (FORMAT JSON) SELECT 1",
            "EXPLAIN (ANALYZE, IO, FORMAT JSON) SELECT 1",
        ),
        (
            "EXPLAIN (ANALYZE TRUE, BUFFERS TRUE, FORMAT TREE) SELECT 1",
            "EXPLAIN (ANALYZE, IO, FORMAT TREE) SELECT 1",
        ),
        (
            "EXPLAIN (FORMAT TEXT, IO) SELECT 1",
            "EXPLAIN (IO, FORMAT TEXT) SELECT 1",
        ),
        (
            "EXPLAIN (ANALYZE FALSE, BUFFERS FALSE) SELECT 1",
            "EXPLAIN SELECT 1",
        ),
        (
            "SELECT * FROM (EXPLAIN ANALYZE SELECT 1)",
            "SELECT * FROM viewExplain(EXPLAIN ANALYZE SELECT 1)",
        ),
        (
            "SELECT * FROM (EXPLAIN (ANALYZE, FORMAT JSON) SELECT 1)",
            "SELECT * FROM viewExplain(EXPLAIN (ANALYZE, FORMAT JSON) SELECT 1)",
        ),
    ] {
        let stmt = statement(sql).unwrap();
        let one_line = format_statement(&stmt, Layout::OneLine).unwrap();
        assert_eq!(one_line, expected_one_line, "{sql}");
        if !sql.contains("FROM (EXPLAIN") {
            round_trip(&one_line, Layout::OneLine).unwrap();
            let multi_line = format_statement(&stmt, Layout::MultiLine).unwrap();
            round_trip(&multi_line, Layout::MultiLine).unwrap();
        }
    }
}

/** Successful schema statements must survive metadata formatting and reopening. */
#[test]
fn create_statements_from_sql_goldens_round_trip() {
    let directory =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../coordinator/tests/golden");
    let mut paths: Vec<_> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("sql_")
                && path.extension().is_some_and(|ext| ext == "tsv")
        })
        .collect();
    paths.sort();
    let mut failures = Vec::new();
    let mut creates = 0;
    for path in paths {
        for (index, line) in std::fs::read_to_string(&path).unwrap().lines().enumerate() {
            let line = line.strip_prefix("setup\t").unwrap_or(line);
            let Some((sql, result)) = line.split_once('\t') else {
                continue;
            };
            if result.starts_with('!')
                || !sql
                    .split_whitespace()
                    .next()
                    .is_some_and(|word| word.eq_ignore_ascii_case("CREATE"))
            {
                continue;
            }
            creates += 1;
            let at = format!(
                "{}:{}",
                path.file_name().unwrap().to_string_lossy(),
                index + 1
            );
            let stmt = match statement(sql) {
                Ok(stmt) => stmt,
                Err(error) => {
                    failures.push(format!("{at}: {error}"));
                    continue;
                }
            };
            for layout in [Layout::OneLine, Layout::MultiLine] {
                let text =
                    format_statement(&stmt, layout).expect("a successful CREATE has a formatter");
                if let Err(error) = round_trip(&text, layout) {
                    failures.push(format!("{at}: {sql} ({layout:?})\n    {error}"));
                }
            }
        }
    }
    assert!(creates > 0, "the SQL goldens must cover metadata CREATEs");
    assert!(
        failures.is_empty(),
        "CREATE round trips failed:\n{}",
        failures.join("\n")
    );
}
