mod conformance;

use conformance::*;
use coordinator::{Connection, ErrorCode};

// =============================================================================
// Section A — Ordinary (non-recursive) common table expressions (spec §2), and
// the materialization hints (§4), which are result-transparent.
// =============================================================================

#[test]
fn ordinary_cte_single_row() {
    // §2: an ordinary CTE is a view for the duration of the statement.
    let mut db = mem();
    assert_rows(
        &mut db,
        "WITH c AS (SELECT 1 AS n) SELECT n FROM c",
        &[vec![int(1)]],
    );
}

#[test]
fn ordinary_cte_output_column_name() {
    // The projected column keeps the name it was given inside the CTE body.
    let mut db = mem();
    assert_columns(&mut db, "WITH c AS (SELECT 1 AS n) SELECT n FROM c", &["n"]);
}

#[test]
fn ordinary_cte_values_with_column_name_list() {
    // cte-table-name may carry a "(col, col, ...)" list; VALUES supplies rows.
    let mut db = mem();
    assert_rows(
        &mut db,
        "WITH c(a,b) AS (VALUES (1,'x'),(2,'y')) SELECT a,b FROM c ORDER BY a",
        &[vec![int(1), text("x")], vec![int(2), text("y")]],
    );
}

#[test]
fn ordinary_cte_column_name_list_supplies_names() {
    // The "(a,b)" list names the CTE's output columns.
    let mut db = mem();
    assert_columns(
        &mut db,
        "WITH c(a,b) AS (VALUES (1,2)) SELECT a,b FROM c",
        &["a", "b"],
    );
}

#[test]
fn ordinary_cte_column_name_list_renames_body_columns() {
    // The column-name list renames the body's columns: body column `n` is exposed
    // as `x`.
    let mut db = mem();
    assert_rows(
        &mut db,
        "WITH c(x) AS (SELECT 1 AS n) SELECT x FROM c",
        &[vec![int(1)]],
    );
}

#[test]
fn ordinary_multiple_ctes_in_one_with_clause() {
    // A WITH clause may define several CTEs, each usable in the body.
    let mut db = mem();
    assert_rows(
        &mut db,
        "WITH c1 AS (SELECT 1 AS n), c2 AS (SELECT 2 AS n) \
         SELECT n FROM c1 UNION ALL SELECT n FROM c2 ORDER BY n",
        &[vec![int(1)], vec![int(2)]],
    );
}

#[test]
fn cte_name_shadows_a_base_table_of_the_same_name() {
    // §2 + the CTE name-resolution rule ("resolve CTE names in FROM ahead of base
    // tables"): when a CTE and a real table share a name, a FROM reference to that name
    // WITHIN the WITH statement resolves to the CTE, not the base table. Here the real
    // table `c` holds 9 while the CTE `c` yields 1, so `SELECT x FROM c` must read the
    // CTE's 1 — a regression that resolved the base table instead would return 9. This is
    // the only test that pins CTE-over-base-table PRECEDENCE (the others resolve a FROM
    // name that only a CTE defines, which cannot distinguish precedence from mere lookup).
    let mut db = mem();
    exec(&mut db, "CREATE TABLE c(x Int64 NULL)");
    exec(&mut db, "INSERT INTO c VALUES (9)");
    assert_rows(
        &mut db,
        "WITH c AS (SELECT 1 AS x) SELECT x FROM c",
        &[vec![int(1)]],
    );
}

#[test]
fn ordinary_cte_referenced_twice_in_self_join() {
    // The CTE `c` (a two-row set {1,2}) is referenced twice in a cross join, so the
    // result is the 2x2 Cartesian product ordered by (a.n, b.n).
    let mut db = mem();
    assert_rows(
        &mut db,
        "WITH c AS (SELECT 1 AS n UNION DISTINCT SELECT 2) \
         SELECT a.n, b.n FROM c a, c b ORDER BY a.n, b.n",
        &[
            vec![int(1), int(1)],
            vec![int(1), int(2)],
            vec![int(2), int(1)],
            vec![int(2), int(2)],
        ],
    );
}

#[test]
fn ordinary_cte_over_real_table() {
    // A CTE that filters a real base table behaves like a view over it.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(x Int64 NULL)");
    exec(&mut db, "INSERT INTO t(x) VALUES (10),(20),(30)");
    assert_rows(
        &mut db,
        "WITH big AS (SELECT x FROM t WHERE x>=20) SELECT x FROM big ORDER BY x",
        &[vec![int(20)], vec![int(30)]],
    );
}

#[test]
fn ordinary_cte_references_earlier_cte() {
    // §2: a CTE is a view visible to subsequent code, so a later CTE may reference
    // an earlier one. c1 = {3}; c2 = {n+1} = {4}.
    let mut db = mem();
    assert_rows(
        &mut db,
        "WITH c1 AS (SELECT 3 AS n), c2 AS (SELECT n+1 AS m FROM c1) SELECT m FROM c2",
        &[vec![int(4)]],
    );
}

#[test]
fn ordinary_cte_referenced_in_two_compound_arms() {
    // The single CTE `c` (value 5) is scanned in both arms of a compound select.
    let mut db = mem();
    assert_rows(
        &mut db,
        "WITH c AS (SELECT 5 AS n) SELECT n FROM c UNION ALL SELECT n*2 FROM c ORDER BY n",
        &[vec![int(5)], vec![int(10)]],
    );
}

#[test]
fn ordinary_cte_in_where_subquery() {
    // The CTE is used inside a subquery in the WHERE clause (a view usable anywhere
    // a table is). keep = {2,3}; rows of t whose x is in keep are 2 and 3.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(x Int64 NULL)");
    exec(&mut db, "INSERT INTO t(x) VALUES (1),(2),(3)");
    assert_rows(
        &mut db,
        "WITH keep AS (SELECT 2 AS v UNION DISTINCT SELECT 3) \
         SELECT x FROM t WHERE x IN (SELECT v FROM keep) ORDER BY x",
        &[vec![int(2)], vec![int(3)]],
    );
}

#[test]
fn ordinary_cte_at_start_of_scalar_subquery() {
    // §5: a WITH clause may appear at the beginning of a subquery. Here the subquery
    // is a scalar subquery in the SELECT list, so the test isolates WITH placement
    // without also requiring FROM-clause subquery support.
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT (WITH c AS (SELECT 42 AS v) SELECT v FROM c)",
        &[vec![int(42)]],
    );
}

#[test]
fn ordinary_cte_at_start_of_from_subquery() {
    // §5: a WITH clause may appear at the beginning of a FROM-clause subquery. The
    // inner CTE `c` is scoped to that subquery and must resolve when the enclosing
    // query computes the subquery `d`'s schema (Phase 1), not only at compile (Phase 2).
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT n FROM (WITH c(n) AS (SELECT 2) SELECT n FROM c) d",
        &[vec![int(2)]],
    );
}

#[test]
fn recursive_cte_at_start_of_from_subquery() {
    // by a WHERE belt, wrapped as a derived table `d`.
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT x FROM (WITH RECURSIVE cnt(x) AS \
         (SELECT 1 UNION ALL SELECT x+1 FROM cnt WHERE x < 3) SELECT x FROM cnt) d \
         ORDER BY x",
        &[vec![int(1)], vec![int(2)], vec![int(3)]],
    );
}

#[test]
fn recursive_keyword_does_not_force_recursion() {
    // §2: "The use of RECURSIVE does not force common table expressions to be
    // recursive." Here `c` is an ordinary (non-recursive) CTE under RECURSIVE.
    let mut db = mem();
    assert_rows(
        &mut db,
        "WITH RECURSIVE c AS (SELECT 7 AS n) SELECT n FROM c",
        &[vec![int(7)]],
    );
}

// ---- Materialized common table expressions ----------------------------------
// Materialization preserves the rows returned by the CTE's query.

#[test]
fn ordinary_cte_materialized_hint() {
    // The REALIZED hint forces an ephemeral table but is result-transparent.
    let mut db = mem();
    assert_rows(
        &mut db,
        "WITH c AS REALIZED (SELECT 1 AS n) SELECT n FROM c",
        &[vec![int(1)]],
    );
}

// =============================================================================
// Section B — Recursive common table expressions, WHERE-bounded (spec §3)
// =============================================================================

#[test]
fn recursive_counter_one_to_five() {
    // §3.1 counting pattern, bounded by `WHERE n<5`: seed 1, then n+1 up to 5.
    let mut db = mem();
    assert_rows(
        &mut db,
        "WITH RECURSIVE cnt(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM cnt WHERE n<5) \
         SELECT n FROM cnt ORDER BY n",
        &[
            vec![int(1)],
            vec![int(2)],
            vec![int(3)],
            vec![int(4)],
            vec![int(5)],
        ],
    );
}

#[test]
fn recursive_sum_one_to_ten() {
    // The recursive table holds 1..10 (bounded by `WHERE n<10`); sum is 55. sum()
    // over all-integer inputs is an integer.
    let mut db = mem();
    assert_scalar(
        &mut db,
        "WITH RECURSIVE cnt(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM cnt WHERE n<10) \
         SELECT sum(n) FROM cnt",
        int(55),
    );
}

#[test]
fn recursive_fibonacci_pairs() {
    // Two-column recursion carrying (a,b): (0,1)->(1,1)->(1,2)->(2,3)->(3,5)->
    // (5,8)->(8,13)->(13,21). The step stops when b>=20, so (13,21) is the last row
    // added (its b=21 fails `WHERE b<20`). Projecting `a` in ascending order:
    let mut db = mem();
    assert_rows(
        &mut db,
        "WITH RECURSIVE fib(a,b) AS (SELECT 0,1 UNION ALL SELECT b,a+b FROM fib WHERE b<20) \
         SELECT a FROM fib ORDER BY a",
        &[
            vec![int(0)],
            vec![int(1)],
            vec![int(1)],
            vec![int(2)],
            vec![int(3)],
            vec![int(5)],
            vec![int(8)],
            vec![int(13)],
        ],
    );
}

#[test]
fn recursive_values_seed() {
    // §3.1 uses `VALUES(1)` as the initial-select. Bounded by `WHERE x<4`.
    let mut db = mem();
    assert_rows(
        &mut db,
        "WITH RECURSIVE cnt(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM cnt WHERE x<4) \
         SELECT x FROM cnt ORDER BY x",
        &[vec![int(1)], vec![int(2)], vec![int(3)], vec![int(4)]],
    );
}

#[test]
fn recursive_countdown() {
    // Decreasing recursion bounded by `WHERE n>1`: 5,4,3,2,1.
    let mut db = mem();
    assert_rows(
        &mut db,
        "WITH RECURSIVE c(n) AS (SELECT 5 UNION ALL SELECT n-1 FROM c WHERE n>1) \
         SELECT n FROM c ORDER BY n DESC",
        &[
            vec![int(5)],
            vec![int(4)],
            vec![int(3)],
            vec![int(2)],
            vec![int(1)],
        ],
    );
}

#[test]
fn recursive_selects_after_the_first_all_run_every_round() {
    // 26.8, only the first SELECT is the seed: `SELECT 2` belongs to
    // the step and yields 2 in every round, so the recursion never runs dry. Rounds:
    // [1], [2, 3], [2, 4, 5], ... An outer LIMIT stops it; a query that needs every
    // row fails after 1000 rounds.
    let mut db = mem();
    let body = "WITH RECURSIVE t(n) AS (\
            SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT n+2 FROM t WHERE n<5\
         ) SELECT n FROM t";
    assert_rows(
        &mut db,
        &format!("{body} LIMIT 6"),
        &[
            vec![int(1)],
            vec![int(2)],
            vec![int(3)],
            vec![int(2)],
            vec![int(4)],
            vec![int(5)],
        ],
    );
    assert_query_error(
        &mut db,
        &format!("{body} ORDER BY n"),
        ErrorCode::TooDeepRecursion,
    );
}

#[test]
fn the_recursive_step_may_read_the_cte_twice_or_in_a_subquery() {
    // 26.8, every reference in the step reads the rows of the
    // previous round: a self-join doubles 1 into 2, 4 and 8; an IN subquery and a
    // FROM subquery read the CTE as well.
    let mut db = mem();
    assert_rows(
        &mut db,
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT a.n + b.n FROM c AS a, c AS b WHERE a.n < 8) \
         SELECT n FROM c ORDER BY n",
        &[vec![int(1)], vec![int(2)], vec![int(4)], vec![int(8)]],
    );
    exec(&mut db, "CREATE TABLE t(x Int64)");
    exec(&mut db, "INSERT INTO t VALUES (1), (2), (3), (4), (5)");
    assert_rows(
        &mut db,
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT x FROM t WHERE x - 1 IN (SELECT n FROM c)) \
         SELECT n FROM c ORDER BY n",
        &(1..=5).map(|n| vec![int(n)]).collect::<Vec<_>>(),
    );
    assert_rows(
        &mut db,
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM (SELECT n FROM c) AS s WHERE n < 4) \
         SELECT n FROM c ORDER BY n",
        &(1..=4).map(|n| vec![int(n)]).collect::<Vec<_>>(),
    );
    // A subquery nested in another one, and a NOT IN next to an IN, read the same round.
    assert_rows(
        &mut db,
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT x FROM t \
         WHERE x IN (SELECT x FROM t WHERE x - 1 IN (SELECT n FROM c))) SELECT n FROM c ORDER BY n",
        &(1..=5).map(|n| vec![int(n)]).collect::<Vec<_>>(),
    );
    assert_rows(
        &mut db,
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT x FROM t \
         WHERE x - 1 IN (SELECT n FROM c) AND x NOT IN (SELECT n FROM c)) SELECT n FROM c ORDER BY n",
        &(1..=5).map(|n| vec![int(n)]).collect::<Vec<_>>(),
    );
}

#[test]
fn a_scalar_or_exists_subquery_in_the_step_reads_the_current_round() {
    // A scalar and an EXISTS subquery over the CTE see the rows of the previous round,
    // like every other reference. the reference engine (26.8) differs here: it folds such a subquery
    // to a constant over the still empty CTE, so the first query gives 1, 1 there and the
    // second gives 1.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(x Int64)");
    exec(&mut db, "INSERT INTO t VALUES (1), (2), (3), (4), (5)");
    assert_rows(
        &mut db,
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT x FROM t WHERE x = (SELECT max(n) FROM c) + 1) \
         SELECT n FROM c ORDER BY n",
        &(1..=5).map(|n| vec![int(n)]).collect::<Vec<_>>(),
    );
    assert_rows(
        &mut db,
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE EXISTS (SELECT 1 FROM c WHERE n < 3)) \
         SELECT n FROM c ORDER BY n",
        &[vec![int(1)], vec![int(2)], vec![int(3)]],
    );
}

#[test]
fn a_cte_without_recursive_cannot_name_itself() {
    // 26.8, only WITH RECURSIVE lets a CTE read itself; without
    // it, the name inside the body is no table yet.
    let mut db = mem();
    let e = assert_query_error(
        &mut db,
        "WITH cnt(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM cnt WHERE n<3) \
         SELECT n FROM cnt ORDER BY n",
        ErrorCode::UnknownTable,
    );
    assert!(e.message().contains("cnt"));
}

#[test]
fn recursive_limit_zero_cuts_every_round() {
    // The recursive SELECT returns no row in its first round, so only the initial
    // row is left.
    let mut db = mem();
    assert_rows(
        &mut db,
        "WITH RECURSIVE cnt(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM cnt WHERE n<5 LIMIT 0) \
         SELECT n FROM cnt",
        &[vec![int(1)]],
    );
}

#[test]
fn recursive_body_limit_cuts_each_round() {
    // Each round adds 1..5 to every row of the last round, keeps the two largest
    // sums, and stops after the first sum past 20.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(x Int64)");
    exec(&mut db, "INSERT INTO t VALUES (1), (2), (3), (4), (5)");
    assert_rows(
        &mut db,
        "WITH RECURSIVE w(n) AS \
            (SELECT 1 UNION ALL SELECT n + x FROM w, t WHERE n < 20 ORDER BY n + x DESC LIMIT 2) \
         SELECT n FROM w",
        &[1, 6, 5, 11, 10, 16, 15, 21, 20]
            .iter()
            .map(|&n| vec![int(n)])
            .collect::<Vec<_>>(),
    );
}

#[test]
fn recursive_offset_skips_rows_of_each_round() {
    // Each round keeps the second largest sum. A round of one row loses it to the
    // OFFSET, so the counter below stops after its initial row.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(x Int64)");
    exec(&mut db, "INSERT INTO t VALUES (1), (2), (3), (4), (5)");
    assert_rows(
        &mut db,
        "WITH RECURSIVE w(n) AS \
            (SELECT 1 UNION ALL SELECT n + x FROM w, t WHERE n < 20 ORDER BY n + x DESC LIMIT 1 OFFSET 1) \
         SELECT n FROM w",
        &[1, 5, 9, 13, 17, 21]
            .iter()
            .map(|&n| vec![int(n)])
            .collect::<Vec<_>>(),
    );
    assert_rows(
        &mut db,
        "WITH RECURSIVE cnt(n) AS \
            (SELECT 1 UNION ALL SELECT n+1 FROM cnt WHERE n<5 LIMIT 3 OFFSET 2) \
         SELECT n FROM cnt ORDER BY n",
        &[vec![int(1)]],
    );
}

// ---- UNION vs UNION ALL in recursion (whole-row dedup) -----------------------
// A diamond DAG e: 5->2, 5->4, 4->2. Node 2 is reachable by two paths (5->2 and

// UNION admits each whole row only once. The graph is acyclic, so BOTH forms
// terminate without any WHERE/LIMIT — the contrast is purely the dedup.

/** Create edge table `e(a, b)` holding the diamond DAG 5->2, 5->4, 4->2. */
fn insert_diamond_dag(db: &mut Connection) {
    exec(db, "CREATE TABLE e(a Int64 NULL,  b Int64 NULL)");
    exec(db, "INSERT INTO e(a,b) VALUES (5,2),(5,4),(4,2)");
}

#[test]
fn recursive_union_all_keeps_duplicate_paths() {
    // Reachable-from-5 with UNION ALL: 5 (seed), then 2,4 (from 5), then 2 (from 4).
    // Node 2 appears twice.
    let mut db = mem();
    insert_diamond_dag(&mut db);
    assert_rows(
        &mut db,
        "WITH RECURSIVE t(n) AS (\
            SELECT 5 UNION ALL SELECT e.b FROM e JOIN t ON e.a = t.n\
         ) SELECT n FROM t ORDER BY n",
        &[vec![int(2)], vec![int(2)], vec![int(4)], vec![int(5)]],
    );
}

#[test]
fn recursive_union_distinct_is_unsupported() {
    // 26.8, a recursive CTE recurses only over UNION ALL: the same

    // bare UNION is no operator at all.
    let mut db = mem();
    insert_diamond_dag(&mut db);
    let e = assert_query_error(
        &mut db,
        "WITH RECURSIVE t(n) AS (\
            SELECT 5 UNION DISTINCT SELECT e.b FROM e JOIN t ON e.a = t.n\
         ) SELECT n FROM t ORDER BY n",
        ErrorCode::UnsupportedFeature,
    );
    assert_eq!(
        e.message(),
        "the recursive common table expression \"t\" joins its selects with UNION DISTINCT; only UNION ALL is supported"
    );
    assert_query_error(
        &mut db,
        "WITH RECURSIVE t(n) AS (SELECT 5 UNION SELECT e.b FROM e JOIN t ON e.a = t.n) SELECT n FROM t",
        ErrorCode::ExpectedAllOrDistinct,
    );
    assert_query_error(
        &mut db,
        "WITH RECURSIVE c(n) AS (SELECT 1 EXCEPT ALL SELECT n FROM c) SELECT n FROM c",
        ErrorCode::UnsupportedFeature,
    );
}

/** Create `org(name, boss)` holding the seven-person tree rooted at Alice (spec §3.4). */
fn insert_org_tree(db: &mut Connection) {
    // The org data from spec §3.4 (chain-of-command tree).
    exec(db, "CREATE TABLE org(name String NULL,  boss String NULL)");
    exec(db, "INSERT INTO org VALUES('Alice',NULL)");
    exec(db, "INSERT INTO org VALUES('Bob','Alice')");
    exec(db, "INSERT INTO org VALUES('Cindy','Alice')");
    exec(db, "INSERT INTO org VALUES('Dave','Bob')");
    exec(db, "INSERT INTO org VALUES('Emma','Bob')");
    exec(db, "INSERT INTO org VALUES('Fred','Cindy')");
    exec(db, "INSERT INTO org VALUES('Gail','Cindy')");
}

#[test]
fn recursive_hierarchy_names_and_levels() {
    // fully determined by the tree; the WITHIN-level order is not (spec §3.4), so
    // this asserts the multiset.
    let mut db = mem();
    insert_org_tree(&mut db);
    // Built via `concat!` of adjacent literals because each fragment here starts
    // with a LEADING space, and a `\` line-continuation eats the newline plus the
    // next line's leading whitespace — which would glue `ALL` onto `SELECT`. (The
    // `\` style used elsewhere is safe: those breaks place the space BEFORE the `\`,
    // which is preserved.)
    assert_rows_unordered(
        &mut db,
        concat!(
            "WITH RECURSIVE under_alice(name, level) AS (",
            " VALUES('Alice', 0)",
            " UNION ALL",
            " SELECT org.name, under_alice.level+1",
            " FROM org JOIN under_alice ON org.boss = under_alice.name",
            ") SELECT name, level FROM under_alice",
        ),
        &[
            vec![text("Alice"), int(0)],
            vec![text("Bob"), int(1)],
            vec![text("Cindy"), int(1)],
            vec![text("Dave"), int(2)],
            vec![text("Emma"), int(2)],
            vec![text("Fred"), int(2)],
            vec![text("Gail"), int(2)],
        ],
    );
}

#[test]
fn recursive_hierarchy_subtree_count() {
    // Aggregation OVER a recursive CTE's result (allowed; only the recursive-select

    let mut db = mem();
    insert_org_tree(&mut db);
    assert_scalar(
        &mut db,
        concat!(
            "WITH RECURSIVE chain(name) AS (",
            " VALUES('Bob')",
            " UNION ALL",
            " SELECT org.name FROM org JOIN chain ON org.boss = chain.name",
            ") SELECT count(*) FROM chain",
        ),
        int(3),
    );
}

// =============================================================================
// Section C — Recursions bounded by the outer LIMIT or the depth limit (isolated;
// see module note)
// =============================================================================
// Each case below relies on the engine to bound a recursion that has no WHERE
// stop predicate. They are isolated in their own `#[test]` fns: if the engine
// cannot bound one and loops, only that case is affected.

#[test]
fn recursive_cycle_runs_until_the_outer_limit_or_the_depth_limit() {
    // 26.8, UNION ALL keeps every row, so the directed cycle
    // 1->2->3->1 never runs dry: an outer LIMIT stops it, and a query that needs
    // every row fails after 1000 rounds.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE edge(a Int64 NULL,  b Int64 NULL)");
    exec(&mut db, "INSERT INTO edge(a,b) VALUES (1,2),(2,3),(3,1)");
    let walk = "WITH RECURSIVE nodes(x) AS (\
            SELECT 1 UNION ALL SELECT edge.b FROM edge JOIN nodes ON edge.a = nodes.x\
         ) SELECT x FROM nodes";
    assert_rows(
        &mut db,
        &format!("{walk} LIMIT 7"),
        &[
            vec![int(1)],
            vec![int(2)],
            vec![int(3)],
            vec![int(1)],
            vec![int(2)],
            vec![int(3)],
            vec![int(1)],
        ],
    );
    let e = assert_query_error(
        &mut db,
        &format!("{walk} ORDER BY x"),
        ErrorCode::TooDeepRecursion,
    );
    assert_eq!(
        e.message(),
        "Maximum recursive CTE evaluation depth (1000) exceeded, during evaluation of nodes"
    );
}

#[test]
fn recursive_outer_limit_bounds_infinite_recursion() {
    // Spec §3.1: the second counting example relies on LIMIT to stop an otherwise
    // unbounded recursion. Here `cnt` has no WHERE, and the outer `LIMIT 3` must
    // bound it to the first three rows (the optimizer streams each recursive row
    // straight to the result, so only three are ever produced).
    //
    // Asserted as a MULTISET: without an `ORDER BY`, §3 (2653-2658) leaves the
    // queue-extraction order undefined, so the spec-faithful claim is the set
    // {1,2,3}, not a fixed sequence. We deliberately do NOT add `ORDER BY n` to pin
    // an order, because sorting would force the full (infinite) result to be
    // collected first, defeating the very streaming that lets `LIMIT` bound the
    // recursion. (This linear recursion holds only one queue row at a time, so the
    // set is deterministically {1,2,3} regardless of extraction order.)
    let mut db = mem();
    assert_rows_unordered(
        &mut db,
        "WITH RECURSIVE cnt(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM cnt) \
         SELECT n FROM cnt LIMIT 3",
        &[vec![int(1)], vec![int(2)], vec![int(3)]],
    );
}

#[test]
fn recursive_outer_limit_stops_a_recursion_with_its_own_limit() {
    // The body's `LIMIT 5` cuts each round of one row and so bounds nothing; the
    // outer `LIMIT 10` stops the recursion after ten rows.
    let mut db = mem();
    assert_rows(
        &mut db,
        "WITH RECURSIVE cnt(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM cnt LIMIT 5) \
         SELECT n FROM cnt LIMIT 10",
        &(1..=10).map(|n| vec![int(n)]).collect::<Vec<_>>(),
    );
}

// ---- Negative / NULL body LIMIT ---------------------------------------------
// The LIMIT of a recursive SELECT follows the reference engine (26.8) like any LIMIT and
// applies to the rows of every round: a negative count takes the last rows of the
// round, and NULL is no number, so it is INVALID_LIMIT_EXPRESSION. Each case keeps
// a `WHERE` belt so it terminates.

#[test]
fn recursive_negative_limit_takes_the_last_rows_of_each_round() {
    // Every round of the counter has one row, which LIMIT -1 keeps, so it runs to
    // its WHERE stop. A round of two rows keeps only the larger one: 1, then 12 of
    // {11, 12}, then 122 of {121, 122}.
    let mut db = mem();
    assert_rows(
        &mut db,
        "WITH RECURSIVE cnt(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM cnt WHERE n<5 LIMIT -1) \
         SELECT n FROM cnt ORDER BY n",
        &[
            vec![int(1)],
            vec![int(2)],
            vec![int(3)],
            vec![int(4)],
            vec![int(5)],
        ],
    );
    assert_rows(
        &mut db,
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n * 10 + d FROM c, \
         (SELECT 1 AS d UNION ALL SELECT 2) AS ds WHERE n < 100 ORDER BY n * 10 + d LIMIT -1) \
         SELECT n FROM c ORDER BY n",
        &[vec![int(1)], vec![int(12)], vec![int(122)]],
    );
}

#[test]
fn recursive_null_limit_is_an_invalid_limit_expression() {
    // The rule of a top-level `LIMIT NULL` holds inside a recursive SELECT.
    let mut db = mem();
    let e = assert_query_error(
        &mut db,
        "WITH RECURSIVE cnt(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM cnt WHERE n<5 LIMIT NULL) \
         SELECT n FROM cnt",
        ErrorCode::InvalidLimitExpression,
    );
    assert_eq!(
        e.message(),
        "LIMIT expression must be constant with numeric type"
    );
}
