/*!
 * The plan of a query of a `system` table: a [`SystemTableScan`] leaf whose key terms
 * name the objects to list, and whose columns are the ones the query reads.
 *
 * The results of these queries are checked end to end (`crates/coordinator/tests/
 * system_tables.rs`, the `sql_system` golden file); a key term that never forms still
 * returns the right rows, only by listing every object of the server. These tests pin the
 * terms themselves: which conjuncts of `WHERE` and `ON` become terms (`=`, `IN`, a NULL
 * value, an `ALIAS` column, both sides of a join), which do not (`!=`, `OR`, `NOT IN`, a
 * column of another table), and the projection.
 */

use coordinator_catalog::CatalogSnapshot;
use coordinator_expr::EvalExpr;
use coordinator_plan::{Plan, PlanNode, Planner, QueryPlanner, SystemTableScan};
use coordinator_sql::parse;
use coordinator_system::{column_position, lookup};
use coordinator_types::Value;

/** Plan the query `sql` against an empty catalog: system tables need no user objects. */
fn plan(sql: &str) -> Plan {
    let ast = parse(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    QueryPlanner::new()
        .plan(
            &ast.statements[0],
            &CatalogSnapshot::single(coordinator_types::DatabaseId::DEFAULT, vec![]),
        )
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/** Every system table scan of `node`, left to right. */
fn scans<'p>(node: &'p PlanNode, out: &mut Vec<&'p SystemTableScan>) {
    match node {
        PlanNode::SystemTableScan(scan) => out.push(scan),
        PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Parallel { input } => scans(input, out),
        PlanNode::Aggregate(aggregate) => scans(&aggregate.input, out),
        PlanNode::Join(join) => {
            scans(&join.left, out);
            scans(&join.right, out);
        }
        _ => {}
    }
}

/** The one system table scan of the query `sql`. */
#[track_caller]
fn scan_of(sql: &str) -> SystemTableScan {
    let plan = plan(sql);
    let mut found = Vec::new();
    scans(&plan.root, &mut found);
    assert_eq!(found.len(), 1, "{sql}: {:#?}", plan.root);
    found[0].clone()
}

/** The position of `column` in the system table `table`. */
fn position(table: &str, column: &str) -> usize {
    column_position(
        lookup(table).expect("a system table").table().columns(),
        column,
    )
}

/**
 * The key terms of `scan` as `(column name, values)`, a literal value as its text and
 * anything else as `?`, so a test reads the terms as the SQL says them.
 */
fn keys(scan: &SystemTableScan) -> Vec<(&'static str, Vec<String>)> {
    let columns = scan.table.table().columns();
    let value = |e: &EvalExpr| match e {
        EvalExpr::Literal(Value::String(bytes)) => String::from_utf8_lossy(bytes).into_owned(),
        EvalExpr::Literal(Value::Null) => "NULL".to_string(),
        _ => "?".to_string(),
    };
    scan.keys
        .iter()
        .map(|k| (columns[k.column].name, k.values.iter().map(value).collect()))
        .collect()
}

#[test]
fn equalities_on_key_columns_become_terms() {
    let scan = scan_of(
        "SELECT object_name FROM system.table_catalog WHERE database_name = 'main' AND object_name = 't'",
    );
    assert_eq!(
        keys(&scan),
        [
            ("database_name", vec!["main".to_string()]),
            ("object_name", vec!["t".to_string()])
        ]
    );
    // Either operand order.
    let scan = scan_of("SELECT object_name FROM system.database_catalog WHERE 'aux' = object_name");
    assert_eq!(keys(&scan), [("object_name", vec!["aux".to_string()])]);
}

#[test]
fn in_lists_become_terms_of_every_value() {
    let scan = scan_of(
        "SELECT column_name FROM system.column_catalog WHERE database_name IN ('a', 'b') AND table_name IN ('t')",
    );
    assert_eq!(
        keys(&scan),
        [
            ("database_name", vec!["a".to_string(), "b".to_string()]),
            ("table_name", vec!["t".to_string()])
        ]
    );
}

#[test]
fn a_null_value_allows_no_object() {
    // `database_name = NULL` is never true: a term with no values lists nothing.
    let scan = scan_of("SELECT object_name FROM system.table_catalog WHERE database_name = NULL");
    assert_eq!(keys(&scan), [("database_name", Vec::<String>::new())]);
}

#[test]
fn an_alias_column_names_the_column_it_repeats() {
    // `system.table_catalog.table_name` is `ALIAS object_name`; `system.database_catalog.database_name` is `ALIAS object_name`.
    let scan = scan_of("SELECT object_name FROM system.table_catalog WHERE table_name = 't'");
    assert_eq!(keys(&scan), [("object_name", vec!["t".to_string()])]);
    let scan =
        scan_of("SELECT object_name FROM system.database_catalog WHERE database_name = 'main'");
    assert_eq!(keys(&scan), [("object_name", vec!["main".to_string()])]);
}

#[test]
fn conditions_that_do_not_name_values_are_no_terms() {
    for sql in [
        "SELECT object_name FROM system.table_catalog WHERE database_name != 'main'",
        "SELECT object_name FROM system.table_catalog WHERE database_name = 'main' OR object_name = 't'",
        "SELECT object_name FROM system.table_catalog WHERE database_name NOT IN ('main')",
        "SELECT object_name FROM system.table_catalog WHERE database_name LIKE 'm%'",
        "SELECT object_name FROM system.table_catalog WHERE engine_name = 'MemoryStore'",
        "SELECT object_name FROM system.table_catalog WHERE database_name = object_name",
        "SELECT object_name FROM system.table_catalog",
    ] {
        assert_eq!(keys(&scan_of(sql)), [], "{sql}");
    }
}

#[test]
fn both_sides_of_a_join_get_the_terms_of_their_columns() {
    let plan = plan(
        "SELECT c.column_name FROM system.table_catalog AS t JOIN system.column_catalog AS c \
         ON c.database_name = t.database_name AND c.table_name = t.object_name \
         WHERE t.database_name = 'main' AND c.table_name = 'x'",
    );
    let mut found = Vec::new();
    scans(&plan.root, &mut found);
    let mut terms: Vec<_> = found
        .iter()
        .map(|scan| (scan.table.table().name(), keys(scan)))
        .collect();
    terms.sort();
    assert_eq!(
        terms,
        [
            (
                "column_catalog",
                vec![("table_name", vec!["x".to_string()])]
            ),
            (
                "table_catalog",
                vec![("database_name", vec!["main".to_string()])]
            ),
        ]
    );
}

#[test]
fn the_scan_reads_only_the_columns_the_query_uses() {
    let scan = scan_of("SELECT object_name FROM system.database_catalog");
    assert_eq!(
        scan.columns,
        Some(vec![position("database_catalog", "object_name")])
    );
    let scan = scan_of("SELECT count() FROM system.data_parts");
    assert_eq!(scan.columns, Some(vec![]));
    // The WHERE reads its columns too; an ALIAS column is read as itself, the scan
    // filling it from the column it repeats.
    let scan = scan_of("SELECT engine_name FROM system.table_catalog WHERE table_name = 't'");
    assert_eq!(
        scan.columns,
        Some(vec![
            position("table_catalog", "engine_name"),
            position("table_catalog", "table_name")
        ])
    );
}
