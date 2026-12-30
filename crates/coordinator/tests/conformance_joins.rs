/*! Joins with native query semantics. */

mod conformance;
use conformance::*;

// `Connection` is used only in the private `setup()` helper's signature below; the
// harness imports it privately, so it is not in scope via `conformance::*`.
use coordinator::{Connection, ErrorCode};

/**
 * The shared fixture used by every test: `emp` (with one NULL `dept_id`), `dept`
 * (with one department that matches no employee), and `deptu` — a schema-clone
 * of `dept` whose `dept_id`/`dname` column names overlap `emp`'s so USING and
 * NATURAL have a well-defined common column. A fresh database per test keeps
 * them independent.
 */
fn setup() -> Connection {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE emp(id Int64 NULL,  name String NULL,  dept_id Int64 NULL)",
    );
    exec(
        &mut db,
        "INSERT INTO emp VALUES (1,'ann',10),(2,'bob',20),(3,'cy',NULL)",
    );
    exec(
        &mut db,
        "CREATE TABLE dept(dept_id Int64 NULL,  dname String NULL)",
    );
    exec(
        &mut db,
        "INSERT INTO dept VALUES (10,'eng'),(20,'sales'),(30,'ops')",
    );
    exec(
        &mut db,
        "CREATE TABLE deptu(dept_id Int64 NULL,  dname String NULL)",
    );
    exec(
        &mut db,
        "INSERT INTO deptu VALUES (10,'eng'),(20,'sales'),(30,'ops')",
    );
    db
}

// ---------------------------------------------------------------------------
// CROSS JOIN / comma join — the pure cartesian product (§2, §2.2).
//
// emp has 3 rows and dept has 3 rows, so the product has 3 × 3 = 9 rows,
// regardless of any NULL in a join column (no ON/USING filter is applied).
// ---------------------------------------------------------------------------

#[test]
fn cross_join_count_is_cartesian_product() {
    let mut db = setup();
    assert_scalar(&mut db, "SELECT count(*) FROM emp CROSS JOIN dept", int(9));
}

#[test]
fn comma_join_count_is_cartesian_product() {
    // "," is result-equivalent to CROSS/INNER JOIN; with no WHERE it is the full
    // cartesian product (§2.2).
    let mut db = setup();
    assert_scalar(&mut db, "SELECT count(*) FROM emp, dept", int(9));
}

#[test]
fn cross_join_small_explicit_rows() {
    // A tiny 2 × 2 product spelled out in full: every left row pairs with every
    // right row. ORDER BY over non-NULL keys pins the order for `assert_rows`.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE a(x Int64 NULL)");
    exec(&mut db, "INSERT INTO a VALUES (1),(2)");
    exec(&mut db, "CREATE TABLE b(y String NULL)");
    exec(&mut db, "INSERT INTO b VALUES ('p'),('q')");
    assert_rows(
        &mut db,
        "SELECT x, y FROM a CROSS JOIN b ORDER BY x, y",
        &[
            vec![int(1), text("p")],
            vec![int(1), text("q")],
            vec![int(2), text("p")],
            vec![int(2), text("q")],
        ],
    );
}

// ---------------------------------------------------------------------------
// INNER JOIN ... ON, and the equivalent comma join + WHERE (§2, §2.2).
//
// The ON predicate `emp.dept_id = dept.dept_id` is true only for ann (10→eng)
// and bob (20→sales). cy has a NULL dept_id, so `NULL = dept.dept_id` is NULL,
// never true — cy is not in the result. dept 30 ('ops') matches no employee.
// ---------------------------------------------------------------------------

#[test]
fn inner_join_on_matches_pairs() {
    let mut db = setup();
    assert_rows(
        &mut db,
        "SELECT name, dname FROM emp JOIN dept ON emp.dept_id=dept.dept_id ORDER BY name",
        &[
            vec![text("ann"), text("eng")],
            vec![text("bob"), text("sales")],
        ],
    );
}

#[test]
fn comma_join_where_equals_inner_join() {
    // A comma join filtered by the same equality in WHERE is identical to the
    // INNER JOIN ... ON above (§2.2: no difference between a constraint in WHERE
    // and one in ON for an inner/cross join).
    let mut db = setup();
    assert_rows(
        &mut db,
        "SELECT name, dname FROM emp, dept WHERE emp.dept_id=dept.dept_id ORDER BY name",
        &[
            vec![text("ann"), text("eng")],
            vec![text("bob"), text("sales")],
        ],
    );
}

#[test]
fn inner_join_with_where_filter() {
    // ON selects the matched pairs; the WHERE then keeps only the 'eng' row.
    let mut db = setup();
    assert_rows(
        &mut db,
        "SELECT name, dname FROM emp JOIN dept ON emp.dept_id=dept.dept_id \
         WHERE dname='eng' ORDER BY name",
        &[vec![text("ann"), text("eng")]],
    );
}

// ---------------------------------------------------------------------------
// LEFT [OUTER] JOIN (§2).
//
// Every left (emp) row survives: ann and bob match, and cy — whose NULL dept_id
// matches nothing — is kept with NULLs in the right-hand (dname) column.
// ---------------------------------------------------------------------------

#[test]
fn left_join_keeps_unmatched_left_row() {
    let mut db = setup();
    assert_rows(
        &mut db,
        "SELECT name, dname FROM emp LEFT JOIN dept ON emp.dept_id=dept.dept_id ORDER BY name",
        &[
            vec![text("ann"), text("eng")],
            vec![text("bob"), text("sales")],
            vec![text("cy"), null()],
        ],
    );
}

#[test]
fn left_outer_join_spelling_is_equivalent() {
    // "LEFT OUTER JOIN" is documented as a synonym for "LEFT JOIN".
    let mut db = setup();
    assert_rows(
        &mut db,
        "SELECT name, dname FROM emp LEFT OUTER JOIN dept ON emp.dept_id=dept.dept_id \
         ORDER BY name",
        &[
            vec![text("ann"), text("eng")],
            vec![text("bob"), text("sales")],
            vec![text("cy"), null()],
        ],
    );
}

// ---------------------------------------------------------------------------
// USING (§2). `emp JOIN deptu USING (dept_id)` keeps rows where the shared
// dept_id compares equal and yields a SINGLE dept_id column (the right copy is
// omitted). The projected values match the inner join; the column check pins the
// coalesced-column shape.
// ---------------------------------------------------------------------------

#[test]
fn using_join_matches_pairs() {
    let mut db = setup();
    assert_rows(
        &mut db,
        "SELECT name, dname FROM emp JOIN deptu USING (dept_id) ORDER BY name",
        &[
            vec![text("ann"), text("eng")],
            vec![text("bob"), text("sales")],
        ],
    );
}

#[test]
fn using_join_yields_single_shared_column() {
    let mut db = setup();
    assert_columns(
        &mut db,
        "SELECT * FROM emp JOIN deptu USING (dept_id)",
        &["id", "name", "dept_id", "dname"],
    );
}

// ---------------------------------------------------------------------------
// NATURAL JOIN (§2). The only common column between emp and deptu is dept_id,
// so NATURAL adds an implicit `USING (dept_id)` — same matched pairs, same single
// shared column as the explicit USING above.
// ---------------------------------------------------------------------------

#[test]
fn natural_join_matches_on_common_column() {
    let mut db = setup();
    assert_rows(
        &mut db,
        "SELECT name, dname FROM emp NATURAL JOIN deptu ORDER BY name",
        &[
            vec![text("ann"), text("eng")],
            vec![text("bob"), text("sales")],
        ],
    );
}

#[test]
fn natural_join_yields_single_shared_column() {
    let mut db = setup();
    assert_columns(
        &mut db,
        "SELECT * FROM emp NATURAL JOIN deptu",
        &["id", "name", "dept_id", "dname"],
    );
}

// ---------------------------------------------------------------------------
// Three-table inner join (§2: "(A join B) join C", left to right).
//
// emp⋈dept gives {ann→eng(10), bob→sales(20)}; joining proj on dept_id fans ann
// out to its two dept-10 projects and bob to his one dept-20 project.
// ---------------------------------------------------------------------------

#[test]
fn three_table_inner_join() {
    let mut db = setup();
    exec(
        &mut db,
        "CREATE TABLE proj(pid Int64 NULL,  dept_id Int64 NULL,  pname String NULL)",
    );
    exec(
        &mut db,
        "INSERT INTO proj VALUES (100,10,'apollo'),(101,20,'zephyr'),(102,10,'borealis')",
    );
    assert_rows(
        &mut db,
        "SELECT name, dname, pname \
         FROM emp JOIN dept ON emp.dept_id=dept.dept_id \
                  JOIN proj ON dept.dept_id=proj.dept_id \
         ORDER BY name, pname",
        &[
            vec![text("ann"), text("eng"), text("apollo")],
            vec![text("ann"), text("eng"), text("borealis")],
            vec![text("bob"), text("sales"), text("zephyr")],
        ],
    );
}

// ---------------------------------------------------------------------------
// Outer join: ON vs WHERE placement (§2.3). The NULL-filled rows for unmatched
// left rows are added AFTER ON processing but BEFORE WHERE processing, so a
// right-referencing constraint behaves very differently in the two positions.
// ---------------------------------------------------------------------------

#[test]
fn left_join_where_referencing_right_is_effectively_inner() {
    // The LEFT JOIN produces the cy/NULL row; `WHERE dept.dept_id IS NOT NULL`
    // then drops it (NULL IS NOT NULL is false), so the result collapses to the
    // inner join's rows — the documented "effectively inner" case.
    let mut db = setup();
    assert_rows(
        &mut db,
        "SELECT name, dname FROM emp LEFT JOIN dept ON emp.dept_id=dept.dept_id \
         WHERE dept.dept_id IS NOT NULL ORDER BY name",
        &[
            vec![text("ann"), text("eng")],
            vec![text("bob"), text("sales")],
        ],
    );
}

#[test]
fn left_join_constraint_in_on_keeps_left_rows() {
    // The extra predicate `dept.dname='eng'` lives in the ON clause, so it only
    // decides what counts as a match: ann matches, bob's dept-20 row fails the
    // predicate (so bob is unmatched → NULL), and cy is unmatched → NULL. All
    // three left rows survive.
    let mut db = setup();
    assert_rows(
        &mut db,
        "SELECT name, dname FROM emp LEFT JOIN dept \
         ON emp.dept_id=dept.dept_id AND dept.dname='eng' ORDER BY name",
        &[
            vec![text("ann"), text("eng")],
            vec![text("bob"), null()],
            vec![text("cy"), null()],
        ],
    );
}

#[test]
fn left_join_constraint_in_where_drops_rows() {
    // The SAME predicate in WHERE runs after the NULL-fill: it rejects bob
    // ('sales' ≠ 'eng') and cy (NULL ≠ 'eng'), leaving only ann. Contrast with
    // `left_join_constraint_in_on_keeps_left_rows` (§2.3).
    let mut db = setup();
    assert_rows(
        &mut db,
        "SELECT name, dname FROM emp LEFT JOIN dept ON emp.dept_id=dept.dept_id \
         WHERE dept.dname='eng' ORDER BY name",
        &[vec![text("ann"), text("eng")]],
    );
}

// ---------------------------------------------------------------------------
// RIGHT / FULL JOIN (§2). Documented mirror / union of LEFT JOIN. These are

// assertion FAILS rather than being weakened. Multiset form is used
// because the unmatched rows carry NULL in a sort key.
// ---------------------------------------------------------------------------

#[test]
fn right_join_adds_unmatched_right_row() {
    // Matched pairs plus dept 30 ('ops'), which no employee matches, NULL-filled
    // on the left. cy (an unmatched LEFT row) is NOT added by a RIGHT JOIN.
    let mut db = setup();
    assert_rows_unordered(
        &mut db,
        "SELECT name, dname FROM emp RIGHT JOIN dept ON emp.dept_id=dept.dept_id",
        &[
            vec![text("ann"), text("eng")],
            vec![text("bob"), text("sales")],
            vec![null(), text("ops")],
        ],
    );
}

#[test]
fn full_join_adds_unmatched_from_both_sides() {
    // Union of LEFT and RIGHT: matched pairs, plus cy (unmatched left, NULL
    // dname) and dept 30 'ops' (unmatched right, NULL name).
    let mut db = setup();
    assert_rows_unordered(
        &mut db,
        "SELECT name, dname FROM emp FULL JOIN dept ON emp.dept_id=dept.dept_id",
        &[
            vec![text("ann"), text("eng")],
            vec![text("bob"), text("sales")],
            vec![text("cy"), null()],
            vec![null(), text("ops")],
        ],
    );
}

// ---------------------------------------------------------------------------
// NULL join keys never match (§2, ON processing, lines ~11145-11148: "Only rows
// for which the expression evaluates to true are included").
//
// The main INNER-join fixture excludes cy only because no dept row has a NULL
// dept_id, so it cannot by itself distinguish "a NULL key never matches" from
// "there was simply no right row". Here BOTH sides carry a NULL key, so the only
// surviving pair is the non-NULL match: `NULL = NULL` is NULL (not true), so the
// two NULL-keyed rows do not join each other.
// ---------------------------------------------------------------------------

#[test]
fn inner_join_null_key_never_matches() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE l(k Int64 NULL,  lv String NULL)");
    exec(&mut db, "INSERT INTO l VALUES (1,'a'),(NULL,'lnull')");
    exec(&mut db, "CREATE TABLE r(k Int64 NULL,  rv String NULL)");
    exec(&mut db, "INSERT INTO r VALUES (1,'x'),(NULL,'rnull')");
    assert_rows(
        &mut db,
        "SELECT lv, rv FROM l JOIN r ON l.k=r.k ORDER BY lv",
        &[vec![text("a"), text("x")]],
    );
}

#[test]
fn left_join_null_key_keeps_left_with_nulls() {
    // The left NULL-keyed row matches nothing (NULL = anything is never true), so
    // a LEFT JOIN keeps it with NULLs on the right (§2, LEFT JOIN NULL-fill).
    let mut db = mem();
    exec(&mut db, "CREATE TABLE l(k Int64 NULL,  lv String NULL)");
    exec(&mut db, "INSERT INTO l VALUES (1,'a'),(NULL,'lnull')");
    exec(&mut db, "CREATE TABLE r(k Int64 NULL,  rv String NULL)");
    exec(&mut db, "INSERT INTO r VALUES (1,'x'),(NULL,'rnull')");
    assert_rows(
        &mut db,
        "SELECT lv, rv FROM l LEFT JOIN r ON l.k=r.k ORDER BY lv",
        &[vec![text("a"), text("x")], vec![text("lnull"), null()]],
    );
}

// ---------------------------------------------------------------------------
// NATURAL with NO common columns has no effect => cartesian product (§2, lines
// ~11171-11173: "If the left and right-hand input datasets feature no common
// column names, then the NATURAL keyword has no effect on the results of the
// join").
// ---------------------------------------------------------------------------

#[test]
fn natural_join_no_common_columns_is_cartesian_product() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE p(pk Int64 NULL)");
    exec(&mut db, "INSERT INTO p VALUES (1),(2)");
    exec(&mut db, "CREATE TABLE q(qk Int64 NULL)");
    exec(&mut db, "INSERT INTO q VALUES (10),(20)");
    assert_rows(
        &mut db,
        "SELECT pk, qk FROM p NATURAL JOIN q ORDER BY pk, qk",
        &[
            vec![int(1), int(10)],
            vec![int(1), int(20)],
            vec![int(2), int(10)],
            vec![int(2), int(20)],
        ],
    );
}

// ---------------------------------------------------------------------------
// USING/NATURAL — the coalesced join column is a single, unambiguously
// referenceable column carrying the join key (§2, lines ~11163-11166). These
// pin the *value* of the shared column (the `*_yields_single_shared_column`
// tests above pin only its shape), and extend the shape rule to the outer-join
// path and to a join over MULTIPLE common columns.
// ---------------------------------------------------------------------------

#[test]
fn using_join_coalesced_column_is_referenceable() {
    // An unqualified `dept_id` resolves to the single coalesced column and carries the
    // join key value (§2: the right copy is omitted, leaving one unambiguous name).
    let mut db = setup();
    assert_rows(
        &mut db,
        "SELECT name, dept_id FROM emp JOIN deptu USING (dept_id) ORDER BY name",
        &[vec![text("ann"), int(10)], vec![text("bob"), int(20)]],
    );
}

#[test]
fn left_join_using_coalesced_column_on_outer_path() {
    // On a LEFT JOIN the coalesced column still resolves to one column; the unmatched
    // left row (cy) carries its own NULL dept_id — COALESCE(NULL, NULL) = NULL, since
    // the right side is also NULL-extended on that outer-left row.
    let mut db = setup();
    assert_rows(
        &mut db,
        "SELECT name, dept_id FROM emp LEFT JOIN deptu USING (dept_id) ORDER BY name",
        &[
            vec![text("ann"), int(10)],
            vec![text("bob"), int(20)],
            vec![text("cy"), null()],
        ],
    );
}

// ---------------------------------------------------------------------------
// USING/NATURAL coalescing on the RIGHT-outer path (§2). A RIGHT JOIN preserves the
// right dataset and NULL-fills the LEFT columns on a right row that matches no left
// row. The coalesced shared column is `COALESCE(left, right)`, so on such an
// unmatched-right row it is the PRESENT right value, not the NULL-extended left copy.
// This is exactly where a left-register-only resolution would be wrong, and both the
// bare-name path (`resolve_column_expr`) AND the `SELECT *` path (`expand_star_exprs`)

// employee; the LEFT emp row `cy` (NULL dept_id) is dropped by a RIGHT join. ORDER BY
// dname is non-NULL on every row (the right side is preserved), so the order is fixed.
// ---------------------------------------------------------------------------

#[test]
fn right_join_using_bare_name_coalesces_on_unmatched_right_row() {
    // Bare `dept_id` is COALESCE(emp.dept_id, deptu.dept_id); on the unmatched-right
    // 'ops' row emp.dept_id is NULL, so it yields the right value 30.
    let mut db = setup();
    assert_rows(
        &mut db,
        "SELECT dept_id, dname FROM emp RIGHT JOIN deptu USING (dept_id) ORDER BY dname",
        &[
            vec![int(10), text("eng")],
            vec![int(30), text("ops")],
            vec![int(20), text("sales")],
        ],
    );
}

#[test]
fn right_join_using_star_coalesces_on_unmatched_right_row() {
    // `SELECT *` must carry the SAME coalesced dept_id as the bare name above: the
    // 'ops' row's dept_id is the present right value 30, NOT the NULL-extended left
    // copy. A plain Column(left) here is the bug — it reads NULL and diverges from both

    let mut db = setup();
    assert_rows(
        &mut db,
        "SELECT * FROM emp RIGHT JOIN deptu USING (dept_id) ORDER BY dname",
        &[
            vec![int(1), text("ann"), int(10), text("eng")],
            vec![null(), null(), int(30), text("ops")],
            vec![int(2), text("bob"), int(20), text("sales")],
        ],
    );
}

#[test]
fn natural_right_join_star_coalesces_on_unmatched_right_row() {
    // NATURAL adds an implicit USING (dept_id): same RIGHT-outer coalescing as the
    // explicit-USING case, exercising the NATURAL shared-set path. The unmatched-right
    // 'ops' row's `*` dept_id is the present right value 30.
    let mut db = setup();
    assert_rows(
        &mut db,
        "SELECT * FROM emp NATURAL RIGHT JOIN deptu ORDER BY dname",
        &[
            vec![int(1), text("ann"), int(10), text("eng")],
            vec![null(), null(), int(30), text("ops")],
            vec![int(2), text("bob"), int(20), text("sales")],
        ],
    );
}

#[test]
fn left_join_using_star_coalesces_on_unmatched_left_row() {
    // The LEFT-outer mirror of the RIGHT-join witnesses above, and the end-to-end
    // complement of the LEFT-join bare-name test: a LEFT JOIN preserves the LEFT dataset
    // and NULL-fills the RIGHT columns on a left row that matches no right row. The
    // coalesced shared column is COALESCE(left, right); on such an unmatched-LEFT row it
    // is the PRESENT left value (right NULL-extended). The shared fixture has no
    // unmatched-left row with a NON-NULL key (emp's 10/20 both match; cy is NULL), so a
    // local fixture supplies one (k=99, absent from the right). This pins that `*` (and a
    // bare name) coalesces genuinely: a hypothetical right-only resolution would read
    // NULL here, so it distinguishes COALESCE(left,right) from Column(right) end-to-end,
    // just as the RIGHT-join cases distinguish it from Column(left).
    let mut db = mem();
    exec(&mut db, "CREATE TABLE l(k Int64 NULL,  a String NULL)");
    exec(&mut db, "INSERT INTO l VALUES (10,'p'),(99,'q')");
    exec(&mut db, "CREATE TABLE r(k Int64 NULL,  b String NULL)");
    exec(&mut db, "INSERT INTO r VALUES (10,'x')");
    // Bare name: the unmatched-left 'q' row's k is the present left value 99, not NULL.
    assert_rows(
        &mut db,
        "SELECT k, a FROM l LEFT JOIN r USING (k) ORDER BY a",
        &[vec![int(10), text("p")], vec![int(99), text("q")]],
    );
    // `*` agrees, at the coalesced [k, a, b] shape (the right copy of k dropped).
    assert_rows(
        &mut db,
        "SELECT * FROM l LEFT JOIN r USING (k) ORDER BY a",
        &[
            vec![int(10), text("p"), text("x")],
            vec![int(99), text("q"), null()],
        ],
    );
}

#[test]
fn natural_join_multiple_common_columns_matches() {
    // Two common columns (a, b): the implicit USING contains BOTH, so a row joins
    // only when a AND b are equal (§2, lines ~11168-11171).
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE m1(a Int64 NULL,  b Int64 NULL,  v1 String NULL)",
    );
    exec(
        &mut db,
        "INSERT INTO m1 VALUES (1,1,'p'),(1,2,'q'),(2,2,'r')",
    );
    exec(
        &mut db,
        "CREATE TABLE m2(a Int64 NULL,  b Int64 NULL,  v2 String NULL)",
    );
    exec(
        &mut db,
        "INSERT INTO m2 VALUES (1,1,'x'),(2,2,'y'),(1,3,'z')",
    );
    assert_rows(
        &mut db,
        "SELECT v1, v2 FROM m1 NATURAL JOIN m2 ORDER BY v1",
        &[vec![text("p"), text("x")], vec![text("r"), text("y")]],
    );
}

#[test]
fn using_join_multiple_columns_matches() {
    // Explicit USING (a, b) is the same multi-column equi-join as the NATURAL
    // case above.
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE m1(a Int64 NULL,  b Int64 NULL,  v1 String NULL)",
    );
    exec(
        &mut db,
        "INSERT INTO m1 VALUES (1,1,'p'),(1,2,'q'),(2,2,'r')",
    );
    exec(
        &mut db,
        "CREATE TABLE m2(a Int64 NULL,  b Int64 NULL,  v2 String NULL)",
    );
    exec(
        &mut db,
        "INSERT INTO m2 VALUES (1,1,'x'),(2,2,'y'),(1,3,'z')",
    );
    assert_rows(
        &mut db,
        "SELECT v1, v2 FROM m1 JOIN m2 USING (a, b) ORDER BY v1",
        &[vec![text("p"), text("x")], vec![text("r"), text("y")]],
    );
}

#[test]
fn natural_join_multiple_common_columns_single_shape() {
    // Both common columns are coalesced to a single copy each: joined columns are
    // a, b (from the left), v1, then v2 (m2's a and b omitted). Exercises the
    // omission over N>1 shared columns, not just one.
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE m1(a Int64 NULL,  b Int64 NULL,  v1 String NULL)",
    );
    exec(&mut db, "INSERT INTO m1 VALUES (1,1,'p')");
    exec(
        &mut db,
        "CREATE TABLE m2(a Int64 NULL,  b Int64 NULL,  v2 String NULL)",
    );
    exec(&mut db, "INSERT INTO m2 VALUES (1,1,'x')");
    assert_columns(
        &mut db,
        "SELECT * FROM m1 NATURAL JOIN m2",
        &["a", "b", "v1", "v2"],
    );
}

// ---------------------------------------------------------------------------
// USING/NATURAL coalescing across a THREE-table chain (§2). A join chain
// `t1 JOIN t2 USING(k) JOIN t3 USING(k)` is left-associative: the second join's
// left input is the ALREADY-coalesced `(t1 JOIN t2)` dataset, so its shared `k`
// coalesces the first join's `k` with t3's — i.e. the whole-chain value is
// COALESCE(t1.k, t2.k, t3.k), present wherever ANY of the three has it. The plan
// records ONE coalesced pair per step ({k: t1.k, t2.k} then {k: t1.k, t3.k}), so a
// resolution that used only the FIRST pair would fold to COALESCE(t1.k, t2.k) and
// DROP t3.k — reading NULL on a row present only in t3 (t1, t2 NULL-extended by the
// RIGHT join). These pin the N-ary fold over the whole chain, for both the bare name
// and `*`. The RIGHT JOIN onto t3 makes the third operand load-bearing: t3's k=30
// row matches nothing in (t1 JOIN t2), so t1.k and t2.k are NULL there and only
// COALESCE-ing t3.k in yields the documented present value.
// ---------------------------------------------------------------------------

/**
 * Three tables sharing a `k` column: t1/t2 match only at k=10/20, and t3 carries a
 * k=30 row that matches neither — the unmatched-right row a RIGHT join preserves.
 */
fn setup_using_chain() -> Connection {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t1(k Int64 NULL,  a String NULL)");
    exec(&mut db, "INSERT INTO t1 VALUES (10,'a10'),(20,'a20')");
    exec(&mut db, "CREATE TABLE t2(k Int64 NULL,  b String NULL)");
    exec(&mut db, "INSERT INTO t2 VALUES (10,'b10'),(20,'b20')");
    exec(&mut db, "CREATE TABLE t3(k Int64 NULL,  c String NULL)");
    exec(&mut db, "INSERT INTO t3 VALUES (10,'c10'),(30,'c30')");
    db
}

#[test]
fn using_chain_coalesces_bare_name_across_three_tables() {
    // Bare `k` over `t1 JOIN t2 USING(k) RIGHT JOIN t3 USING(k)` is the whole-chain
    // COALESCE(t1.k, t2.k, t3.k). On the RIGHT-preserved t3 row k=30, t1.k and t2.k are
    // NULL-extended, so k is the present t3 value 30 — NOT the NULL a two-operand
    // COALESCE(t1.k, t2.k) would read. (k=20 is dropped: it matches no t3 row and a
    // RIGHT join does not preserve the left.)
    let mut db = setup_using_chain();
    assert_rows(
        &mut db,
        "SELECT k, c FROM t1 JOIN t2 USING (k) RIGHT JOIN t3 USING (k) ORDER BY c",
        &[vec![int(10), text("c10")], vec![int(30), text("c30")]],
    );
}

#[test]
fn using_chain_coalesces_star_across_three_tables() {
    // `SELECT *` must carry the SAME whole-chain coalesced `k` as the bare name above:
    // one `k` column (t2's and t3's copies dropped), and on the k=30 row its value is the
    // present t3 value 30, with a and b NULL-extended. Coalesced shape is [k, a, b, c].
    let mut db = setup_using_chain();
    assert_rows(
        &mut db,
        "SELECT * FROM t1 JOIN t2 USING (k) RIGHT JOIN t3 USING (k) ORDER BY c",
        &[
            vec![int(10), text("a10"), text("b10"), text("c10")],
            vec![int(30), null(), null(), text("c30")],
        ],
    );
}

// ---------------------------------------------------------------------------
// The coalesced USING/NATURAL column is a first-class column: it can be a GROUP BY
// key, appear inside a compound projection expression over that key, and be filtered
// in HAVING — resolving to the single shared column throughout (§2, the shared column
// is unambiguous). These guard that the coalescing integrates with the grouping/
// aggregate path, not just with a bare projection. The INNER join keeps ann→10 and
// bob→20, giving two single-row groups (dept_id 10 and 20).
// ---------------------------------------------------------------------------

#[test]
fn coalesced_column_is_a_valid_group_by_key() {
    // GROUP BY over the coalesced dept_id groups by the single shared column; ORDER BY
    // dept_id names the output column (present in the SELECT list), so this is a clean
    // grouped read over the coalesced key.
    let mut db = setup();
    assert_rows(
        &mut db,
        "SELECT dept_id, count(*) FROM emp JOIN deptu USING (dept_id) \
         GROUP BY dept_id ORDER BY dept_id",
        &[vec![int(10), int(1)], vec![int(20), int(1)]],
    );
}

#[test]
fn coalesced_group_key_in_a_compound_projection() {
    // The coalesced dept_id resolves inside a compound projection (`dept_id + 100`) by
    // matching the GROUP BY key, so each group projects its key arithmetic. ORDER BY 1
    // sorts by the projected first column (avoiding an unrelated ORDER-BY-on-aggregate
    // path). Groups 10/20 → 110/120.
    let mut db = setup();
    assert_rows(
        &mut db,
        "SELECT dept_id + 100, count(*) FROM emp JOIN deptu USING (dept_id) \
         GROUP BY dept_id ORDER BY 1",
        &[vec![int(110), int(1)], vec![int(120), int(1)]],
    );
}

#[test]
fn coalesced_group_key_in_having() {
    // HAVING filters on the coalesced dept_id (resolved as the group key), keeping only
    // the dept_id=20 group.
    let mut db = setup();
    assert_rows(
        &mut db,
        "SELECT dept_id, count(*) FROM emp JOIN deptu USING (dept_id) \
         GROUP BY dept_id HAVING dept_id >= 20 ORDER BY dept_id",
        &[vec![int(20), int(1)]],
    );
}

#[test]
fn coalesced_group_key_star_projects_group_value() {
    // Both tables have ONLY the shared `k`, so `SELECT *` is exactly the coalesced key.
    // `ak` has k = 1 (×2), 2; `bk` has k = 1, 2 (×2); the inner USING join keeps every
    // equal-k pair, and GROUP BY k collapses to the distinct present keys {1, 2}. `*`
    // projects the single coalesced k = the group value, NOT the "must appear in GROUP
    // BY" error a register-only star lookup would raise (the coalesced key never enters
    // the register→group map, so `*` must match it the way a bare `k` does).
    let mut db = mem();
    exec(&mut db, "CREATE TABLE ak(k Int64 NULL)");
    exec(&mut db, "INSERT INTO ak VALUES (1),(1),(2)");
    exec(&mut db, "CREATE TABLE bk(k Int64 NULL)");
    exec(&mut db, "INSERT INTO bk VALUES (1),(2),(2)");
    assert_rows(
        &mut db,
        "SELECT * FROM ak JOIN bk USING (k) GROUP BY k ORDER BY k",
        &[vec![int(1)], vec![int(2)]],
    );
}

#[test]
fn coalesced_group_key_natural_star_projects_multiple_group_values() {
    // NATURAL over two shared columns (a, b) coalesces BOTH; with only those two columns
    // present, `SELECT *` is [a, b] and GROUP BY a, b makes each a coalesced group key.
    // Each star column must match its own group key (a→group a, b→group b), so the
    // grouped `*` reads [group a, group b] — the distinct present pairs {(1,1),(2,2)}.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE m1(a Int64 NULL,  b Int64 NULL)");
    exec(&mut db, "INSERT INTO m1 VALUES (1,1),(1,1),(2,2)");
    exec(&mut db, "CREATE TABLE m2(a Int64 NULL,  b Int64 NULL)");
    exec(&mut db, "INSERT INTO m2 VALUES (1,1),(2,2),(2,2)");
    assert_rows(
        &mut db,
        "SELECT * FROM m1 NATURAL JOIN m2 GROUP BY a, b ORDER BY a, b",
        &[vec![int(1), int(1)], vec![int(2), int(2)]],
    );
}

#[test]
fn natural_join_with_on_is_error() {
    // Pin the REASON, not merely that it errored: `emp NATURAL JOIN deptu` is valid on its
    // own (the sibling tests run it successfully), so the ONLY failure source is the illegal
    // NATURAL+ON combination. Asserting the message keeps an unrelated error from keeping
    // this case falsely passing.
    let mut db = setup();
    let e = assert_query_error(
        &mut db,
        "SELECT * FROM emp NATURAL JOIN deptu ON emp.dept_id=deptu.dept_id",
        ErrorCode::SyntaxError,
    );
    assert!(
        e.message().to_lowercase().contains("natural"),
        "expected the NATURAL+ON rejection, got: {e:?}",
    );
}

#[test]
fn natural_join_with_using_is_error() {
    // As above: only the illegal NATURAL+USING combination can make this valid join fail,
    // so pin that the error is about NATURAL rather than any error at all.
    let mut db = setup();
    let e = assert_query_error(
        &mut db,
        "SELECT * FROM emp NATURAL JOIN deptu USING (dept_id)",
        ErrorCode::SyntaxError,
    );
    assert!(
        e.message().to_lowercase().contains("natural"),
        "expected the NATURAL+USING rejection, got: {e:?}",
    );
}

// ---------------------------------------------------------------------------

// common type, so `ON r.k = t.b` is NO_COMMON_TYPE. The key
// is converted explicitly instead: `to_int64_or_null(t.b)` is Nullable(Int64), and the

// the full ON after each seek, so it keeps exactly the rows the ON keeps: '10' and

// convert to NULL ('30.0', 'abc', NULL) name no row.
// ---------------------------------------------------------------------------

#[test]
fn key_equijoin_on_a_string_key_is_no_common_type() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(b String NULL)");
    exec(&mut db, "CREATE TABLE r(k Int64, v String NULL)");
    assert_query_error(
        &mut db,
        "SELECT t.b, r.v FROM t JOIN r ON r.k = t.b",
        ErrorCode::NoCommonType,
    );
}

#[test]
fn key_equijoin_on_a_converted_string_key_returns_the_matching_rows() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(b String NULL)");
    exec(
        &mut db,
        "INSERT INTO t(b) VALUES ('10'),('20'),('30.0'),('99'),('abc'),(NULL)",
    );
    exec(&mut db, "CREATE TABLE r(k Int64, v String NULL)");
    exec(
        &mut db,
        "INSERT INTO r(k, v) VALUES (10,'ten'),(20,'twenty'),(30,'thirty')",
    );
    assert_rows_unordered(
        &mut db,
        "SELECT t.b, r.v FROM t JOIN r ON r.k = to_int64_or_null(t.b)",
        &[
            vec![text("10"), text("ten")],
            vec![text("20"), text("twenty")],
        ],
    );
}

#[test]
fn left_key_equijoin_on_a_converted_string_key_null_fills_a_missed_seek() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(b String NULL)");
    exec(&mut db, "INSERT INTO t(b) VALUES ('10'),('abc'),(NULL)");
    exec(&mut db, "CREATE TABLE r(k Int64, v String NULL)");
    exec(
        &mut db,
        "INSERT INTO r(k, v) VALUES (10,'ten'),(20,'twenty')",
    );
    assert_rows_unordered(
        &mut db,
        "SELECT t.b, r.v FROM t LEFT JOIN r ON r.k = to_int64_or_null(t.b)",
        &[
            vec![text("10"), text("ten")],
            vec![text("abc"), null()],
            vec![null(), null()],
        ],
    );
}

#[test]
fn dense_aggregate_over_hash_join_preserves_duplicate_build_matches() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE l(k Int64 NULL, v Float64)");
    exec(
        &mut db,
        "INSERT INTO l VALUES (1,10),(1,30),(2,50),(3,70),(NULL,100)",
    );
    exec(&mut db, "CREATE TABLE r(k Int64 NULL, g String)");
    exec(
        &mut db,
        "INSERT INTO r VALUES (1,'a'),(1,'a'),(1,'b'),(2,'b'),(NULL,'null')",
    );
    exec(
        &mut db,
        "INSERT INTO l SELECT 1000000 + number, 0 FROM numbers(262144)",
    );
    let sql = "SELECT r.g, count(), avg(l.v) FROM l INNER JOIN r ON l.k = r.k \
               GROUP BY r.g ORDER BY r.g";
    for workers in [1, 4] {
        assert_rows(
            &mut db,
            &format!("{sql} SETTINGS max_workers = {workers}, merge_min_rows_per_task = 1"),
            &[
                vec![text("a"), int(4), real(20.0)],
                vec![text("b"), int(3), real(30.0)],
            ],
        );
    }
}

#[test]
fn partitioned_hash_join_keeps_duplicate_build_rows() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE probes(k UInt64, kind UInt8)");
    exec(
        &mut db,
        "CREATE TABLE builds(k UInt64, kind UInt8, amount UInt64)",
    );
    exec(
        &mut db,
        "INSERT INTO probes SELECT number, number % 2 FROM numbers(150000)",
    );
    exec(
        &mut db,
        "INSERT INTO builds SELECT number % 65536, number % 2, 1 FROM numbers(131072)",
    );
    for workers in [1, 4] {
        let sql = format!(
            "SELECT sum(b.amount) FROM probes p INNER JOIN builds b ON p.k = b.k AND p.kind = b.kind SETTINGS max_workers = {workers}"
        );
        assert_rows(&mut db, &sql, &[vec![int(131072)]]);
    }
}

#[test]
fn fused_join_groups_composite_dimension_keys() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE fact(k UInt64, v UInt64)");
    exec(
        &mut db,
        "CREATE TABLE dim(k UInt64, region UInt64, label String)",
    );
    exec(
        &mut db,
        "INSERT INTO fact SELECT number, 2 FROM numbers(262145)",
    );
    exec(
        &mut db,
        "INSERT INTO dim VALUES (0,1,'a'),(0,1,'a'),(1,1,'b'),(2,2,'a')",
    );
    for workers in [1, 4] {
        let sql = format!(
            "SELECT d.region, d.label, sum(f.v) FROM fact f INNER JOIN dim d ON f.k = d.k GROUP BY d.region, d.label ORDER BY d.region, d.label SETTINGS max_workers = {workers}"
        );
        assert_rows(
            &mut db,
            &sql,
            &[
                vec![int(1), text("a"), int(4)],
                vec![int(1), text("b"), int(2)],
                vec![int(2), text("a"), int(2)],
            ],
        );
    }
}

#[test]
fn dense_aggregate_over_hash_join_emits_no_groups_without_matches() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE l(k Int64 NULL, v Float64)");
    exec(&mut db, "CREATE TABLE r(k Int64 NULL, g String)");
    let sql = "SELECT r.g, count(), avg(l.v) FROM l INNER JOIN r ON l.k = r.k GROUP BY r.g";
    assert_rows(&mut db, sql, EMPTY_ROWS);
    exec(&mut db, "INSERT INTO l VALUES (1,10),(NULL,20)");
    exec(&mut db, "INSERT INTO r VALUES (2,'other'),(NULL,'null')");
    assert_rows(&mut db, sql, EMPTY_ROWS);
}

#[test]
fn residual_join_preserves_outer_rows_and_first_matching_duplicate() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE p(k Int64 NULL, v Int64)");
    exec(&mut db, "CREATE TABLE b(k Int64 NULL, v Int64 NULL)");
    exec(&mut db, "INSERT INTO p VALUES (NULL,9),(1,2),(2,0),(3,0)");
    exec(
        &mut db,
        "INSERT INTO b VALUES (1,1),(1,NULL),(1,3),(1,4),(2,NULL),(NULL,6)",
    );
    let on = "ON p.k=b.k AND p.v<b.v";
    let matching = vec![vec![int(2), int(3)], vec![int(2), int(4)]];
    let missing_left = vec![
        vec![int(0), null()],
        vec![int(0), null()],
        vec![int(9), null()],
    ];
    let missing_right = vec![
        vec![null(), int(1)],
        vec![null(), null()],
        vec![null(), null()],
        vec![null(), int(6)],
    ];
    for (kind, expected) in [
        ("INNER", matching.clone()),
        ("LEFT", [matching.clone(), missing_left.clone()].concat()),
        ("RIGHT", [matching.clone(), missing_right.clone()].concat()),
        (
            "FULL",
            [matching, missing_left.clone(), missing_right].concat(),
        ),
        ("SEMI", vec![vec![int(2), int(3)]]),
        ("ANTI", missing_left),
    ] {
        assert_rows_unordered(
            &mut db,
            &format!("SELECT p.v,b.v FROM p {kind} JOIN b {on}"),
            &expected,
        );
    }
    exec(&mut db, "CREATE TABLE empty_b(k Int64 NULL, v Int64 NULL)");
    assert_scalar(
        &mut db,
        "SELECT count() FROM p LEFT JOIN empty_b b ON p.k=b.k AND p.v<b.v",
        int(4),
    );
    assert_scalar(
        &mut db,
        "SELECT count() FROM empty_b p FULL JOIN b ON p.k=b.k AND p.v<b.v",
        int(6),
    );
}

#[test]
fn residual_duplicate_chains_cross_batch_boundaries() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE p(k UInt64, v UInt64)");
    exec(&mut db, "INSERT INTO p VALUES (1,8190),(1,9000),(2,0)");
    exec(&mut db, "CREATE TABLE b(k UInt64, v UInt64)");
    exec(&mut db, "INSERT INTO b SELECT 1, number FROM numbers(9000)");
    for (kind, expected) in [
        ("INNER", 809),
        ("LEFT", 811),
        ("RIGHT", 9000),
        ("FULL", 9002),
        ("SEMI", 1),
        ("ANTI", 2),
    ] {
        assert_scalar(
            &mut db,
            &format!("SELECT count() FROM p {kind} JOIN b ON p.k=b.k AND p.v<b.v"),
            int(expected),
        );
    }
    assert_rows(
        &mut db,
        "SELECT b.v FROM p SEMI JOIN b ON p.k=b.k AND p.v<b.v",
        &[vec![int(8191)]],
    );
}

#[test]
fn filtered_join_groups_keep_groups_rejected_by_every_filter() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE f(k UInt64, v UInt64)");
    exec(
        &mut db,
        "INSERT INTO f SELECT number,number%2 FROM numbers(262144)",
    );
    exec(&mut db, "CREATE TABLE d(k UInt64, g UInt64)");
    exec(&mut db, "INSERT INTO d VALUES (0,4),(0,4),(1,5),(1,5)");
    for workers in [1, 4] {
        let sql = format!(
            "SELECT d.g, count() FILTER (WHERE f.v=1),sum(f.k) FILTER (WHERE f.v=1) \
            FROM f JOIN d ON f.k=d.k GROUP BY d.g ORDER BY d.g SETTINGS max_workers={workers}"
        );
        assert_rows(
            &mut db,
            &sql,
            &[vec![int(4), int(0), int(0)], vec![int(5), int(2), int(2)]],
        );
    }
}

#[test]
fn parallel_integer_build_preserves_sparse_duplicate_chains() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE p(k UInt64)");
    exec(&mut db, "CREATE TABLE b(k UInt64, v UInt64)");
    exec(&mut db, "INSERT INTO p VALUES (0),(1),(65537),(131074)");
    exec(
        &mut db,
        "INSERT INTO b SELECT (number%131072)*65537,number FROM numbers(262144)",
    );
    for workers in [1, 4] {
        let sql = format!(
            "SELECT p.k,b.v FROM p LEFT JOIN b ON p.k=b.k AND b.v>=p.k-p.k \
                          ORDER BY p.k,b.v SETTINGS max_workers={workers}"
        );
        assert_rows(
            &mut db,
            &sql,
            &[
                vec![int(0), int(0)],
                vec![int(0), int(131072)],
                vec![int(1), null()],
                vec![int(65537), int(1)],
                vec![int(65537), int(131073)],
                vec![int(131074), int(2)],
                vec![int(131074), int(131074)],
            ],
        );
    }
}

#[test]
fn ordered_aggregates_and_correlated_subqueries_keep_required_join_columns() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE a(id UInt64, tag String)");
    exec(
        &mut db,
        "CREATE TABLE b(id UInt64, seq UInt64, name String, tag String)",
    );
    exec(&mut db, "CREATE TABLE c(tag String, v UInt64)");
    exec(&mut db, "INSERT INTO a VALUES (1, 'x'), (2, 'y')");
    exec(
        &mut db,
        "INSERT INTO b VALUES (1, 20, 'second', 'keep'), (1, 10, 'first', 'drop'), (2, 5, 'only', 'keep')",
    );
    exec(&mut db, "INSERT INTO c VALUES ('keep', 100), ('x', 7)");

    // 1. Ordered aggregate over INNER JOIN whose ORDER BY column (`b.seq`) is not otherwise referenced.
    assert_rows(
        &mut db,
        "SELECT a.id, string_agg(b.name, ',' ORDER BY b.seq) \
         FROM a JOIN b ON a.id = b.id \
         GROUP BY a.id ORDER BY a.id",
        &[
            vec![int(1), text("first,second")],
            vec![int(2), text("only")],
        ],
    );

    // 2. Ordered-set aggregate over INNER JOIN and CROSS JOIN (`b.seq` only in WITHIN GROUP ORDER BY).
    assert_scalar(
        &mut db,
        "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY b.seq) FROM a JOIN b ON a.id = b.id",
        int(10),
    );
    assert_scalar(
        &mut db,
        "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY b.seq) FROM a CROSS JOIN b",
        int(10),
    );

    // 3. Correlated EXISTS / scalar subquery inside Aggregate over JOIN reading an unprojected join column (`b.tag`).
    assert_scalar(
        &mut db,
        "SELECT count() FILTER (WHERE EXISTS (SELECT 1 FROM c WHERE c.tag = b.tag)) \
         FROM a JOIN b ON a.id = b.id",
        int(2),
    );
    assert_scalar(
        &mut db,
        "SELECT sum((SELECT max(c.v) FROM c WHERE c.tag = b.tag)) \
         FROM a JOIN b ON a.id = b.id",
        int(200),
    );

    // 4. Correlated EXISTS inside residual JOIN ON reading an unprojected join column (`b.tag`).
    assert_rows(
        &mut db,
        "SELECT a.id, b.seq \
         FROM a JOIN b ON a.id = b.id AND EXISTS (SELECT 1 FROM c WHERE c.tag = b.tag) \
         ORDER BY a.id, b.seq",
        &[vec![int(1), int(20)], vec![int(2), int(5)]],
    );

    // 5. Correlated scalar subquery inside Project over Window Top-N reading outer column (`a.tag`).
    assert_rows(
        &mut db,
        "SELECT (SELECT max(c.v) FROM c WHERE c.tag = a.tag) AS mv \
         FROM (SELECT a.id, a.tag, row_number() OVER (ORDER BY a.id) AS rn FROM a) AS a \
         WHERE rn <= 1",
        &[vec![int(7)]],
    );
}
