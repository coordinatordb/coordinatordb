/*!
 * Smoke set — a tiny provided battery of basic SQL the engine must get right,
 * driven through the public `Connection` API. Do not edit them to pass — fix the
 * engine. Broader coverage lives in the `conformance_*` suites.
 */

use coordinator::{Connection, Value};

/** The rows `sql` returns; panics if the query fails. */
fn one(db: &mut Connection, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql).expect("query should succeed").rows
}

#[test]
fn create_insert_select_ordered() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(a Int64 NULL, b String NULL)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (2,'y'),(1,'x')").unwrap();
    let rows = one(&mut db, "SELECT a, b FROM t ORDER BY a");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0], Value::Int64(1));
    assert_eq!(rows[0][1], Value::string("x"));
    assert_eq!(rows[1][0], Value::Int64(2));
}

#[test]
fn where_and_aggregate() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE n(x Int64 NULL)").unwrap();
    db.execute("INSERT INTO n VALUES (1),(2),(3),(4)").unwrap();
    let rows = one(&mut db, "SELECT count(*), sum(x) FROM n WHERE x >= 2");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], Value::UInt64(3));
    assert_eq!(rows[0][1], Value::Int64(9));
}

#[test]
fn null_semantics() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(a Int64 NULL)").unwrap();
    db.execute("INSERT INTO t VALUES (1),(NULL)").unwrap();
    // NULL is excluded by `= 1` and by `<> 1`; count(*) sees both rows.
    assert_eq!(
        one(&mut db, "SELECT count(*) FROM t")[0][0],
        Value::UInt64(2)
    );
    assert_eq!(one(&mut db, "SELECT a FROM t WHERE a = 1").len(), 1);
    assert_eq!(one(&mut db, "SELECT a FROM t WHERE a <> 1").len(), 0);
}
