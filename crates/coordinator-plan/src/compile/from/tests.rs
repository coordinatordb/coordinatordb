use coordinator_catalog::{ColumnDef, StorageBinding, TableDef};
use coordinator_expr::EvalExpr;
use coordinator_sql::{FromClause, SelectBody, SelectCore, Statement, parse};
use coordinator_types::{ComparisonOp, DataType, Error, ErrorCode};

use super::resolve_from;
use crate::{CtePlan, Join, JoinStrategy, JoinType, Plan, PlanNode, Planner, QueryPlanner};

use coordinator_catalog::CatalogSnapshot as TestCatalog;

/** The nullable 64-bit integer the tests use for an untyped-number column. */
const INT: &str = "Nullable(Int64)";
/** The nullable string the tests use for a text column. */
const TEXT: &str = "Nullable(String)";

/** A column `name` of the type named `ty`, with no collation. */
fn col(name: &str, ty: &str) -> ColumnDef {
    ColumnDef::new(name, coordinator_types::DataType::from_name(ty).unwrap())
}

fn tdef(name: &str, columns: Vec<ColumnDef>) -> TableDef {
    TableDef {
        name: name.to_string(),
        columns,

        checks: Vec::new(),
        constraints: Default::default(),
        storage: StorageBinding::default(),
    }
}

fn cat() -> TestCatalog {
    TestCatalog::single(
        coordinator_types::DatabaseId::DEFAULT,
        vec![
            tdef("t", vec![col("a", INT), col("b", TEXT)]),
            tdef("u", vec![col("c", INT), col("d", TEXT)]),
            tdef("v", vec![col("e", INT), col("f", TEXT)]),
            tdef("w", vec![col("a", INT), col("g", TEXT)]),
            tdef("y", vec![col("n", "UInt32"), col("dt", "Date")]),
            tdef("z", vec![col("m", INT), col("ts", "DateTime")]),
        ],
    )
}

/** Plan the first statement of `sql` against [`cat`]; panics on any error. */
fn plan(sql: &str) -> Plan {
    let c = cat();
    let ast = parse(sql).expect("parse ok");
    let stmt = ast.statements.first().expect("one statement");
    QueryPlanner::new().plan(stmt, &c).expect("plan ok")
}

/** Plan the first statement of `sql` against [`cat`], expecting it to fail. */
fn plan_err(sql: &str) -> Error {
    let c = cat();
    let ast = parse(sql).expect("parse ok");
    let stmt = ast.statements.first().expect("one statement");
    QueryPlanner::new().plan(stmt, &c).expect_err("plan fails")
}

fn under_project(root: &PlanNode) -> &PlanNode {
    match root {
        PlanNode::Project { input, .. } => input,
        other => panic!("expected Project at root, got {other:?}"),
    }
}

/** The `Join` payload of `n`; panics on any other node. */
fn expect_join(n: &PlanNode) -> &Join {
    match n {
        PlanNode::Join(j) => j,
        other => panic!("expected Join, got {other:?}"),
    }
}

/** Assert `e` is `Compare(op, Column(l), Column(r))` (a column=column equijoin ON). */
fn assert_col_cmp(e: &EvalExpr, op: ComparisonOp, l: usize, r: usize) {
    match e {
        EvalExpr::Compare {
            op: got,
            left,
            right,
            ..
        } => {
            assert_eq!(*got, op, "compare op");
            assert!(
                matches!(left.as_ref(), EvalExpr::Column(i) if *i == l),
                "left Column({l}), got {left:?}"
            );
            assert!(
                matches!(right.as_ref(), EvalExpr::Column(i) if *i == r),
                "right Column({r}), got {right:?}"
            );
        }
        other => panic!("expected a Column-vs-Column Compare, got {other:?}"),
    }
}

/** Assert `e` is exactly `Column(n)`. */
fn assert_column(e: &EvalExpr, n: usize) {
    assert!(
        matches!(e, EvalExpr::Column(i) if *i == n),
        "expected Column({n}), got {e:?}"
    );
}

/**
 * The Hash strategy's `(left_keys, right_keys, key_collations.len())`, or a panic if
 * the join is not a hash join.
 */
fn expect_hash(j: &Join) -> (&[EvalExpr], &[EvalExpr], usize) {
    match &j.strategy {
        JoinStrategy::Hash {
            left_keys,
            right_keys,
            key_types,
            key_collations,
        } => {
            assert_eq!(
                left_keys.len(),
                right_keys.len(),
                "left/right key vectors are parallel"
            );
            assert_eq!(left_keys.len(), key_types.len(), "one type per key pair");
            assert_eq!(
                left_keys.len(),
                key_collations.len(),
                "one collation per key pair"
            );
            (
                left_keys.as_slice(),
                right_keys.as_slice(),
                key_collations.len(),
            )
        }
        other => panic!("expected a Hash strategy, got {other:?}"),
    }
}

/**
 * Assert `j` is a single-key Hash whose equi-key equates COMBINED-space `Column(l)`
 * (the left key, taken verbatim) with `Column(r)` (the right operand), and that the
 * key was STRIPPED from `on` (a pure equijoin leaves no residual). The right key is
 * stored rebased into the standalone right row, so it reads as `Column(r -
 * j.left_width)` (every test here is at `base_offset == 0`, where the rebase is
 * exactly `left_width`). This pins the same registers the old full-`on` `Compare`
 * did, now that the equi-key lives in the hash strategy and `on` is `None`.
 */
fn assert_hash_equikey_combined(j: &Join, l: usize, r: usize) {
    let (lk, rk, ncoll) = expect_hash(j);
    assert_eq!(lk.len(), 1, "one hash key");
    assert_eq!(ncoll, 1, "one collation");
    assert_column(&lk[0], l);
    assert_column(&rk[0], r - j.left_width);
    assert!(
        j.on.is_none(),
        "a pure equijoin strips its only conjunct → residual `on` is None, got {:?}",
        j.on
    );
}

#[test]
fn inner_join_on_builds_left_deep_join() {
    // t(a,b) width 3, u(c,d) width 3. `t.a=u.c` binds to Column(0) vs Column(3).
    let p = plan("SELECT * FROM t JOIN u ON t.a = u.c");
    let j = expect_join(under_project(&p.root));
    assert!(matches!(j.join_type, JoinType::Inner));
    assert_eq!(j.left_width, 2);
    assert_eq!(j.right_width, 2);
    // `t.a = u.c` is a hash-safe equijoin (two Nullable(Int64) columns), so the planner
    // picks Hash over the O(left*right) nested loop.
    let (lk, rk, ncoll) = expect_hash(j);
    assert_eq!(lk.len(), 1);
    assert_column(&lk[0], 0); // t.a
    assert_column(&rk[0], 0); // u.c: combined index 3, rebased by -left_width(3) → 0
    assert_eq!(ncoll, 1);
    // The consumed equi-key is STRIPPED from `on` (a pure equijoin → residual None);
    // the equality now lives in the hash keys asserted above, not a per-pair recheck.
    assert!(
        j.on.is_none(),
        "pure equijoin strips `on` to None, got {:?}",
        j.on
    );

    assert_eq!(p.result_columns, vec!["a", "b", "c", "d"]);
}

#[test]
fn equijoin_rebases_the_right_key_by_left_width() {
    // The right key's `Column`s are shifted down by `left_width` so they index the
    // STANDALONE right row. u.d is u's SECOND column: combined index 4, rebased to
    // Column(1). This pins the general rebase offset with two string columns.
    let p = plan("SELECT * FROM t JOIN u ON t.b = u.d");
    let j = expect_join(under_project(&p.root));
    let (lk, rk, _) = expect_hash(j);
    assert_column(&lk[0], 1); // t.b (combined index 1, left side, unchanged)
    assert_column(&rk[0], 1); // u.d: combined index 4, rebased by -3 → 1
}

#[test]
fn equijoin_classifies_by_operand_content_not_position() {
    // Operands reversed (`u.c = t.a`): classification is by CONTENT, so the left key
    // is still t.a and the right key still u.c regardless of textual order.
    let p = plan("SELECT * FROM t JOIN u ON u.c = t.a");
    let j = expect_join(under_project(&p.root));
    let (lk, rk, _) = expect_hash(j);
    assert_column(&lk[0], 0); // t.a
    assert_column(&rk[0], 0); // u.c rebased 3 → 0
}

#[test]
fn multi_key_equijoin_builds_parallel_key_vectors() {
    // Two hash-safe equijoins (integer = integer and TEXT=TEXT) yield two key pairs, in
    // discovery order, each right key rebased by -left_width.
    let p = plan("SELECT * FROM t JOIN u ON t.a = u.c AND t.b = u.d");
    let j = expect_join(under_project(&p.root));
    let (lk, rk, ncoll) = expect_hash(j);
    assert_eq!(lk.len(), 2);
    assert_eq!(ncoll, 2);
    assert_column(&lk[0], 0); // t.a
    assert_column(&lk[1], 1); // t.b
    assert_column(&rk[0], 0); // u.c rebased 3 → 0
    assert_column(&rk[1], 1); // u.d rebased 4 → 1
    // Both conjuncts became hash keys → the residual `on` is empty (None).
    assert!(
        j.on.is_none(),
        "multi-key equijoin strips every conjunct, got {:?}",
        j.on
    );
}

#[test]
fn only_the_equality_conjunct_becomes_a_hash_key() {
    // `t.a = u.c AND t.a > u.c`: the `=` is one hash key (stripped from `on`); the `>`
    // is not an equality, so it survives as the RESIDUAL the executor re-checks.
    let p = plan("SELECT * FROM t JOIN u ON t.a = u.c AND t.a > u.c");
    let j = expect_join(under_project(&p.root));
    let (lk, rk, ncoll) = expect_hash(j);
    assert_eq!(lk.len(), 1, "one hash key from the `=` only");
    assert_eq!(ncoll, 1);
    assert_column(&lk[0], 0);
    assert_column(&rk[0], 0);
    // Only the residual `>` remains on the node — the `=` moved into the hash key
    // above — so `on` is exactly the surviving `t.a > u.c` (Column(0) > Column(3)).
    assert_col_cmp(
        j.on.as_ref().expect("residual `>` retained"),
        ComparisonOp::Greater,
        0,
        2,
    );
}

#[test]
fn equijoin_and_a_non_hashable_equality_keeps_it_as_residual() {
    // `y.n = z.m AND y.dt = z.ts`: two integers hash on their common type, so the first
    // `=` is the hash key (stripped). The SECOND `=` compares a Date with a DateTime,
    // which equal only through a conversion the hash does not make, so it MUST survive
    // as the residual `on`: dropping it would silently over-emit.
    let p = plan("SELECT * FROM y JOIN z ON y.n = z.m AND y.dt = z.ts");
    let j = expect_join(under_project(&p.root));
    let (lk, _rk, ncoll) = expect_hash(j);
    assert_eq!(lk.len(), 1, "only the integer `=` is a hash key");
    assert_eq!(ncoll, 1);
    assert_col_cmp(
        j.on.as_ref().expect("the Date = DateTime `=` retained"),
        ComparisonOp::Equals,
        1,
        3,
    );
}

#[test]
fn a_non_equijoin_stays_nested_loop() {
    // `t.a > u.c` has no equality conjunct, so there is no hash key.
    let p = plan("SELECT * FROM t JOIN u ON t.a > u.c");
    let j = expect_join(under_project(&p.root));
    assert!(
        matches!(j.strategy, JoinStrategy::NestedLoop),
        "got {:?}",
        j.strategy
    );
}

#[test]
fn a_cross_join_stays_nested_loop() {
    // A comma join has no `on`, so no equijoin and thus no hash strategy.
    let p = plan("SELECT * FROM t, u");
    let j = expect_join(under_project(&p.root));
    assert!(j.on.is_none(), "a comma join has no ON predicate");
    assert!(
        matches!(j.strategy, JoinStrategy::NestedLoop),
        "got {:?}",
        j.strategy
    );
}

#[test]
fn a_left_join_equijoin_is_hash_and_keeps_its_join_type() {
    // Hash is correct for LEFT (the executor null-fills unmatched left rows); the
    // strategy choice does not depend on the join type, only on the equijoin key.
    let p = plan("SELECT * FROM t LEFT JOIN u ON t.a = u.c");
    let j = expect_join(under_project(&p.root));
    assert!(matches!(j.join_type, JoinType::Left), "join type preserved");
    let (lk, rk, _) = expect_hash(j);
    assert_column(&lk[0], 0); // t.a
    assert_column(&rk[0], 0); // u.c rebased 3 → 0
}

#[test]
fn a_mixed_integer_equijoin_hashes_on_the_common_type() {
    // `t.a = y.n`: Nullable(Int64) with UInt32 compares by value, and both convert
    // exactly to Int64, so the key pair hashes as Int64: t.a as is, y.n converted.
    let p = plan("SELECT * FROM t JOIN y ON t.a = y.n");
    let j = expect_join(under_project(&p.root));
    let JoinStrategy::Hash {
        left_keys,
        right_keys,
        key_types,
        ..
    } = &j.strategy
    else {
        panic!("expected a Hash strategy, got {:?}", j.strategy);
    };
    assert_eq!(key_types, &[DataType::Int64]);
    assert_column(&left_keys[0], 0);
    match &right_keys[0] {
        EvalExpr::Cast { caster, operand } => {
            assert_column(operand, 0); // y.n rebased 3 → 0
            assert_eq!(
                caster.result_type(),
                &DataType::Nullable(std::sync::Arc::new(DataType::Int64))
            );
        }
        other => panic!("expected y.n converted to Int64, got {other:?}"),
    }
    assert!(
        j.on.is_none(),
        "the hash key is stripped from `on`, got {:?}",
        j.on
    );
}

#[test]
fn a_date_vs_datetime_equijoin_stays_nested_loop() {
    // `y.dt = z.ts` equals through a conversion the hash does not make, so it is no
    // hash key: the join stays a nested loop, with the `on` recheck.
    let p = plan("SELECT * FROM y JOIN z ON y.dt = z.ts");
    let j = expect_join(under_project(&p.root));
    assert!(
        matches!(j.strategy, JoinStrategy::NestedLoop),
        "a Date = DateTime equijoin must not become a hash key, got {:?}",
        j.strategy
    );
    assert_col_cmp(
        j.on.as_ref().expect("an ON predicate"),
        ComparisonOp::Equals,
        1,
        3,
    );
}

#[test]
fn a_string_and_an_integer_column_have_no_common_type() {
    let err = plan_err("SELECT * FROM t JOIN u ON t.a = u.d");
    assert_eq!(err.error_code(), ErrorCode::NoCommonType, "got {err:?}");
}

#[test]
fn left_join_maps_to_join_type_left() {
    let p = plan("SELECT * FROM t LEFT JOIN u ON t.a = u.c");
    let j = expect_join(under_project(&p.root));
    assert!(matches!(j.join_type, JoinType::Left));
    // The equi-key t.a=u.c is stripped into the hash strategy (residual `on` is None).
    assert_hash_equikey_combined(j, 0, 2);
}

#[test]
fn comma_join_is_cross_with_no_on() {
    let p = plan("SELECT * FROM t, u");
    let j = expect_join(under_project(&p.root));
    assert!(matches!(j.join_type, JoinType::Cross));
    assert!(j.on.is_none(), "a comma join has no ON predicate");
    assert_eq!(j.left_width, 2);
    assert_eq!(j.right_width, 2);
}

#[test]
fn using_builds_an_equality_on() {
    // t(a,b) and w(a,g) share `a`: USING(a) => `t.a = w.a` => Column(0) vs Column(3).
    // That synthesized equality is a hash key (integer = integer), so it lives in the
    // hash strategy (`on` stripped to None) rather than a retained `on` Compare.
    let p = plan("SELECT * FROM t JOIN w USING (a)");
    let j = expect_join(under_project(&p.root));
    assert!(matches!(j.join_type, JoinType::Inner));
    assert_hash_equikey_combined(j, 0, 2);
}

#[test]
fn natural_join_builds_equality_on_common_column() {
    // t(a,b) NATURAL JOIN w(a,g): the only common column is `a` => `t.a = w.a`, a hash
    // key (integer = integer) that lives in the hash strategy (`on` stripped to None).
    let p = plan("SELECT * FROM t NATURAL JOIN w");
    let j = expect_join(under_project(&p.root));
    assert!(matches!(j.join_type, JoinType::Inner));
    assert_hash_equikey_combined(j, 0, 2);
}

#[test]
fn natural_join_with_no_common_column_is_a_cross() {
    // t(a,b) and u(c,d) share nothing => NATURAL degrades to a cross product.
    let p = plan("SELECT * FROM t NATURAL JOIN u");
    let j = expect_join(under_project(&p.root));
    assert!(
        j.on.is_none(),
        "no common columns => no ON => cross product"
    );
}

/**
 * The FROM clause of a parsed single-SELECT query, for exercising Phase-1
 * [`resolve_from`] directly (its `(sources, coalesced)` output) without compiling a
 * whole plan.
 */
fn from_of(sql: &str) -> Option<FromClause> {
    let ast = parse(sql).expect("parse ok");
    let Statement::Select(sel) = ast.statements.into_iter().next().expect("one statement") else {
        panic!("not a SELECT: {sql}");
    };
    // Match by reference and clone: `SelectBody` implements `Drop` (iterative
    // teardown in `coordinator-sql`), so its fields cannot be moved out by pattern.
    let SelectBody::Select(SelectCore::Query { from, .. }) = &sel.body else {
        panic!("not a query core: {sql}");
    };
    from.clone()
}

#[test]
fn resolve_from_records_the_using_coalesced_register_pair() {
    // column `a` coalesces to ONE output column pairing the LEFT copy (reg 0) with the
    // RIGHT copy (reg 3). This localizes `collect_coalesced`'s register math — a wrong
    // left/right would otherwise only surface indirectly as a wrong conformance value.
    let cat = cat();
    let (_sources, coalesced) =
        resolve_from(&cat, &from_of("SELECT * FROM t JOIN w USING (a)"), 0, None).expect("resolve");
    assert_eq!(coalesced.len(), 1, "one shared column, got {coalesced:?}");
    assert_eq!(coalesced[0].name, "a");
    assert_eq!((coalesced[0].left, coalesced[0].right), (0, 2));
}

#[test]
fn resolve_from_records_natural_common_column_but_not_an_on_join() {
    // t(a,b) NATURAL JOIN w(a,g): `a` is the only common name -> one Coalesced pair
    // {left:0,right:3}; b/g are not shared, so nothing else coalesces.
    let cat = cat();
    let (_s, nat) =
        resolve_from(&cat, &from_of("SELECT * FROM t NATURAL JOIN w"), 0, None).unwrap();
    assert_eq!(nat.len(), 1, "only `a` is common, got {nat:?}");
    assert_eq!(
        (nat[0].name.as_str(), nat[0].left, nat[0].right),
        ("a", 0, 2)
    );
    // An explicit ON join coalesces nothing (its shared name STAYS ambiguous by design).
    let (_s2, on) = resolve_from(
        &cat,
        &from_of("SELECT * FROM t JOIN w ON t.a = w.a"),
        0,
        None,
    )
    .unwrap();
    assert!(
        on.is_empty(),
        "an ON join records no coalesced columns, got {on:?}"
    );
}

#[test]
fn resolve_from_offsets_coalesced_registers_by_base_offset() {
    // The Coalesced registers are ABSOLUTE: at base_offset 10, t.a is reg 10 and w.a is

    // correlated/nested placement doesn't mis-register the coalesce operands.
    let cat = cat();
    let (_s, c) =
        resolve_from(&cat, &from_of("SELECT * FROM t JOIN w USING (a)"), 10, None).unwrap();
    assert_eq!(
        (c[0].left, c[0].right),
        (10, 12),
        "registers carry base_offset, got {c:?}"
    );
}

#[test]
fn three_table_join_nests_left_deep() {
    // t JOIN u ON t.a=u.c JOIN v ON u.d>v.f. Top: left=(t⋈u) width 6, right=v.
    let p = plan("SELECT * FROM t JOIN u ON t.a = u.c JOIN v ON u.d > v.f");
    let top = expect_join(under_project(&p.root));
    assert_eq!(top.left_width, 4, "left combined width is t(3)+u(3)");
    assert_eq!(top.right_width, 2);
    // u.d is register 4 (u@3, col 1); v.f is register 7 (v@6, col 1).
    assert_col_cmp(
        top.on.as_ref().expect("top ON"),
        ComparisonOp::Greater,
        3,
        5,
    );
    // The left child is itself the inner t⋈u join; its `t.a=u.c` equi-key is a hash
    // key stripped from `on` (the top `u.d>v.f` is no equality, so it stays on the
    // node — asserted above).
    let inner = expect_join(top.left.as_ref());
    assert_eq!(inner.left_width, 2);
    assert_eq!(inner.right_width, 2);
    assert_hash_equikey_combined(inner, 0, 2);
}

#[test]
fn where_over_join_folds_into_the_join() {
    // For an INNER join a single-table WHERE `t.b = 'x'` pushes down onto the left
    // input (mirroring right-side pushdown), while a cross-table WHERE `t.b > u.d`
    // folds into the join node's `ON` rather than sitting in a separate Filter above
    // the join; the `t.a = u.c` equijoin is the hash key.
    let p = plan("SELECT * FROM t JOIN u ON t.a = u.c WHERE t.b = 'x'");
    let j = expect_join(under_project(&p.root));
    assert!(j.on.is_none(), "single-table left WHERE pushed into j.left");
    match j.left.as_ref() {
        PlanNode::Filter { predicate, .. } => match predicate {
            EvalExpr::Compare { left, .. } => {
                assert!(
                    matches!(left.as_ref(), EvalExpr::Column(1)),
                    "t.b is register 1, got {left:?}"
                );
            }
            other => panic!("expected a Compare filter on j.left, got {other:?}"),
        },
        other => panic!("expected Filter on j.left, got {other:?}"),
    }

    let p2 = plan("SELECT * FROM t JOIN u ON t.a = u.c WHERE t.b > u.d");
    let j2 = expect_join(under_project(&p2.root));
    match j2
        .on
        .as_ref()
        .expect("cross-table WHERE folded into the join's ON")
    {
        EvalExpr::Compare { left, right, .. } => {
            assert!(
                matches!(left.as_ref(), EvalExpr::Column(1)),
                "t.b is register 1, got {left:?}"
            );
            assert!(
                matches!(right.as_ref(), EvalExpr::Column(3)),
                "u.d is register 3, got {right:?}"
            );
        }
        other => panic!("expected a Compare ON, got {other:?}"),
    }
}

#[test]
fn qualified_where_column_over_join_binds_to_the_right_side() {
    // A single right-table WHERE `u.d = 'x'` pushes down onto the right input as a
    // Filter, where u.d is the right table's LOCAL register 1 (u.c=0, u.d=1).
    let p = plan("SELECT * FROM t JOIN u ON t.a = u.c WHERE u.d = 'x'");
    let j = expect_join(under_project(&p.root));
    match j.right.as_ref() {
        PlanNode::Filter { predicate, .. } => match predicate {
            EvalExpr::Compare { left, .. } => {
                assert!(
                    matches!(left.as_ref(), EvalExpr::Column(1)),
                    "u.d is right-local register 1, got {left:?}"
                );
            }
            other => panic!("expected Compare, got {other:?}"),
        },
        other => panic!("expected a Filter pushed onto the right input, got {other:?}"),
    }
}

#[test]
fn ambiguous_join_column_is_a_loud_error() {
    // `a` exists in both t and w: an unqualified reference is ambiguous.
    let c = cat();
    let ast = parse("SELECT a FROM t JOIN w ON t.a = w.a").unwrap();
    let stmt = ast.statements.first().unwrap();
    let err = QueryPlanner::new().plan(stmt, &c).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::AmbiguousColumn, "got {err:?}");
    assert_eq!(err.message(), "ambiguous column name: a");
}

#[test]
fn using_missing_column_is_a_loud_error() {
    // `z` is in neither table.
    let c = cat();
    let ast = parse("SELECT * FROM t JOIN u USING (z)").unwrap();
    let stmt = ast.statements.first().unwrap();
    let err = QueryPlanner::new().plan(stmt, &c).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnknownColumn, "got {err:?}");
    assert_eq!(
        err.message(),
        "cannot join using column z - column not present in both tables"
    );
}

#[test]
fn single_table_from_is_unchanged() {
    // No join: a bare table still compiles to a plain scan under the Project.
    let p = plan("SELECT a, b FROM t");
    assert!(
        matches!(under_project(&p.root), PlanNode::SeqScan(_)),
        "single table stays a SeqScan"
    );
}

// ----- Derived tables: FROM (SELECT ...) [AS] alias -----

/**
 * `p.ctes[0]` as a `Materialized { name, column_count }`, returning `(name,
 * column_count, body)` or a panic. Pins the single-derived-table registration.
 */
fn only_materialized(p: &Plan) -> (&str, usize, &PlanNode) {
    assert_eq!(
        p.ctes.len(),
        1,
        "expected exactly one registered CTE/derived table"
    );
    match &p.ctes[0] {
        CtePlan::Materialized {
            name,
            column_count,
            body,
        } => (name.as_str(), *column_count, body),
        other => panic!("expected a Materialized CTE, got {other:?}"),
    }
}

#[test]
fn derived_sole_from_is_inlined() {
    // The derived body is inlined; the outer projection binds d.a -> Column(0),
    // d.b -> Column(1).
    let p = plan("SELECT a, b FROM (SELECT a, b FROM t) d");

    let (name, cc, body) = only_materialized(&p);
    assert_eq!(name, "d", "the CTE takes the derived table's exposed name");
    assert_eq!(cc, 2, "declared column layout");
    // The body is the inner SELECT's plan: a Project over a scan of t.
    assert!(
        matches!(under_project(body), PlanNode::SeqScan(s) if s.table == "t"),
        "derived body scans t, got {body:?}"
    );

    // The FROM access leaf is the inlined projection over the base table.
    match under_project(&p.root) {
        PlanNode::Project { input, .. } => assert!(
            matches!(input.as_ref(), PlanNode::SeqScan(s) if s.table == "t"),
            "derived input scans t, got {input:?}"
        ),
        other => panic!("expected the inlined derived projection, got {other:?}"),
    }

    // The outer projection reads the derived row directly (base 0): a,b at Column 0,1.
    match &p.root {
        PlanNode::Project { exprs, .. } => {
            assert_eq!(exprs.len(), 2);
            assert_column(&exprs[0], 0);
            assert_column(&exprs[1], 1);
        }
        other => panic!("expected a Project root, got {other:?}"),
    }
    assert_eq!(p.result_columns, vec!["a", "b"]);
}

#[test]
fn derived_column_binds_by_its_exposed_alias_not_the_base_name() {
    // Inner aliases rename the outputs: (SELECT a AS x, b AS y FROM t) d exposes x,y.
    // Selecting `y` binds to the SECOND derived column (Column(1)), proving name
    // resolution goes through the derived schema — not the underlying table.
    let p = plan("SELECT y FROM (SELECT a AS x, b AS y FROM t) d");
    assert_eq!(only_materialized(&p).1, 2, "x,y -> width 2");
    match &p.root {
        PlanNode::Project { exprs, .. } => {
            assert_eq!(exprs.len(), 1);
            assert_column(&exprs[0], 1); // y is the 2nd derived column
        }
        other => panic!("expected a Project root, got {other:?}"),
    }
    assert_eq!(p.result_columns, vec!["y"]);

    // The underlying base name `a` is NOT visible through the aliased derived table.
    let c = cat();
    let ast = parse("SELECT a FROM (SELECT a AS x FROM t) d").unwrap();
    let stmt = ast.statements.first().unwrap();
    let err = QueryPlanner::new().plan(stmt, &c).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnknownColumn, "got {err:?}");
    assert_eq!(err.message(), "Unknown expression identifier a");
}

#[test]
fn derived_inner_star_expands_the_inner_base_schema() {
    // derived table is width 2 and the outer `*` projects a,b.
    let p = plan("SELECT * FROM (SELECT * FROM t) d");
    assert_eq!(only_materialized(&p).1, 2);
    match under_project(&p.root) {
        PlanNode::Project { input, .. } => assert!(
            matches!(input.as_ref(), PlanNode::SeqScan(s) if s.table == "t"),
            "derived input scans t, got {input:?}"
        ),
        other => panic!("expected the inlined derived projection, got {other:?}"),
    }
    assert_eq!(p.result_columns, vec!["a", "b"]);
}

#[test]
fn derived_from_values_names_columns_positionally() {
    // and its width is the row arity. `(VALUES (1,2),(3,4)) v` -> column1, column2.
    let p = plan("SELECT column1, column2 FROM (VALUES (1, 2), (3, 4)) v");
    assert_eq!(only_materialized(&p).1, 2, "VALUES arity 2 -> width 2");
    match &p.root {
        PlanNode::Project { exprs, .. } => {
            assert_column(&exprs[0], 0);
            assert_column(&exprs[1], 1);
        }
        other => panic!("expected a Project root, got {other:?}"),
    }
    assert_eq!(p.result_columns, vec!["column1", "column2"]);
}

#[test]
fn derived_joined_to_base_table_offsets_registers() {
    // (SELECT c, d FROM u) x JOIN t ON x.c = t.a : the derived x is the LEFT leaf at
    // base 0 (width 2, inlined); t is the right base table at base 2 (width 3, incl

    // derived-in-join produces (the strategy is the join planner's contract, not asserted).
    let p = plan("SELECT * FROM (SELECT c, d FROM u) x JOIN t ON x.c = t.a");
    assert_eq!(only_materialized(&p).0, "x");

    let j = expect_join(under_project(&p.root));
    assert_eq!(j.left_width, 2, "declared column layout");
    assert_eq!(j.right_width, 2, "declared column layout");
    assert!(
        matches!(
            j.left.as_ref(),
            PlanNode::Project { input, .. }
                if matches!(input.as_ref(), PlanNode::SeqScan(s) if s.table == "u")
        ),
        "left leaf is the inlined derived projection, got {:?}",
        j.left
    );
    // x.c (derived, of t.a's type) = t.a is a hash key; the register
    // offsets it pins now live in the hash keys (x.c=Column(0), t.a=Column(2)).
    assert_hash_equikey_combined(j, 0, 2);
    assert_eq!(p.result_columns, vec!["c", "d", "a", "b"]);
}

#[test]
fn base_table_joined_to_derived_offsets_registers() {
    // Symmetric: t JOIN (SELECT c, d FROM u) x — t is the LEFT base at base 0 (width
    // 3), the derived x is the RIGHT leaf at base 3 (width 2, inlined). t.a ->

    let p = plan("SELECT * FROM t JOIN (SELECT c, d FROM u) x ON t.a = x.c");
    let j = expect_join(under_project(&p.root));
    assert_eq!(j.left_width, 2);
    assert_eq!(j.right_width, 2);
    assert!(
        matches!(j.left.as_ref(), PlanNode::SeqScan(s) if s.table == "t"),
        "left base scan"
    );
    assert!(
        matches!(
            j.right.as_ref(),
            PlanNode::Project { input, .. }
                if matches!(input.as_ref(), PlanNode::SeqScan(s) if s.table == "u")
        ),
        "right leaf is the inlined derived projection, got {:?}",
        j.right
    );
    // t.a=x.c is a hash key; its register offsets (t.a=Column(0), x.c=Column(3)) now
    // live in the hash keys, `on` stripped to None.
    assert_hash_equikey_combined(j, 0, 2);
    assert_eq!(p.result_columns, vec!["a", "b", "c", "d"]);
}

#[test]
fn nested_derived_tables_register_inner_cte_first() {
    // (SELECT a FROM (SELECT a, b FROM t) inner) outer : the INNER derived table
    // compiles and registers its plan (id 0) BEFORE the outer captures its own id
    // (1). Execution recursively inlines both bodies instead of scanning either CTE.
    let p = plan("SELECT a FROM (SELECT a FROM (SELECT a, b FROM t) inr) outr");
    assert_eq!(
        p.ctes.len(),
        2,
        "one CTE per derived table, inner then outer"
    );
    // ctes[0] is the inner (width 2: a,b); ctes[1] is the outer (width 1: a).
    match &p.ctes[0] {
        CtePlan::Materialized {
            name, column_count, ..
        } => {
            assert_eq!(name, "inr");
            assert_eq!(*column_count, 2);
        }
        other => panic!("ctes[0] should be the inner derived table, got {other:?}"),
    }
    match &p.ctes[1] {
        CtePlan::Materialized {
            name,
            column_count,
            body,
        } => {
            assert_eq!(name, "outr");
            assert_eq!(*column_count, 1);
            // The outer body contains the inlined inner projection.
            match under_project(body) {
                PlanNode::Project { input, .. } => assert!(
                    matches!(input.as_ref(), PlanNode::SeqScan(s) if s.table == "t"),
                    "outer body reads the inlined base scan, got {input:?}"
                ),
                other => panic!("expected the inlined inner projection, got {other:?}"),
            }
        }
        other => panic!("ctes[1] should be the outer derived table, got {other:?}"),
    }
    // The top-level FROM leaf is the recursively inlined outer projection.
    match under_project(&p.root) {
        PlanNode::Project { input, .. } => assert!(
            matches!(input.as_ref(), PlanNode::Project { .. }),
            "top FROM contains the inlined outer projection, got {input:?}"
        ),
        other => panic!("expected the inlined outer projection, got {other:?}"),
    }
    assert_eq!(p.result_columns, vec!["a"]);
}

#[test]
fn derived_table_where_pushes_into_the_inlined_scan() {
    // A WHERE over a pass-through derived projection is pushed into its base scan.
    let p = plan("SELECT a FROM (SELECT a, b FROM t) d WHERE a = 1");
    match under_project(&p.root) {
        PlanNode::Project { input, .. } => match input.as_ref() {
            PlanNode::Filter { input, predicate } => {
                assert!(
                    matches!(input.as_ref(), PlanNode::SeqScan(s) if s.table == "t"),
                    "filter sits over the base scan, got {input:?}"
                );
                match predicate {
                    EvalExpr::Compare { left, .. } => assert_column(left, 0),
                    other => panic!("expected a Compare predicate, got {other:?}"),
                }
            }
            other => panic!("expected a Filter over the base scan, got {other:?}"),
        },
        other => panic!("expected the inlined derived projection, got {other:?}"),
    }
}

// ----- Parenthesized joins in FROM: `( join-clause )` as a table-or-subquery -----
//
// The register bases are the #1 risk: a mis-based nested source silently reads the
// wrong registers. These pin the Source bases (Phase 1) and the built `Join` tree's
// `left_width` + each `on`'s register space (Phase 2). The KEY invariant is that a
// parenthesization changes only the join-tree SHAPE, never the flat left-to-right
// source order — and that a RIGHT-operand sub-join binds its own `on` in a LOCAL
// 0-based space while the enclosing `on` binds in the absolute scope.

#[test]
fn resolve_from_paren_join_keeps_the_flat_source_bases() {
    // A parenthesization does NOT change the flat register order: whether the
    // sub-join sits on the left `(t JOIN u) JOIN v` or the right `t JOIN (u JOIN v)`,
    // the sources are t@0, u@3, v@6 — identical to the flat `t JOIN u JOIN v`.
    let cat = cat();
    for sql in [
        "SELECT * FROM t JOIN u ON t.a = u.c JOIN v ON u.d = v.f", // flat baseline
        "SELECT * FROM t JOIN (u JOIN v ON u.d = v.f) ON t.a = u.c", // paren on right
        "SELECT * FROM (t JOIN u ON t.a = u.c) JOIN v ON u.d = v.f", // paren on left
    ] {
        let (sources, _coalesced) = resolve_from(&cat, &from_of(sql), 0, None)
            .unwrap_or_else(|e| panic!("resolve {sql}: {e:?}"));
        let bases: Vec<usize> = sources.iter().map(|s| s.base()).collect();
        let names: Vec<&str> = sources.iter().map(|s| s.exposed_name()).collect();
        assert_eq!(
            bases,
            vec![0, 2, 4],
            "flat source bases unchanged for `{sql}`"
        );
        assert_eq!(
            names,
            vec!["t", "u", "v"],
            "flat source order unchanged for `{sql}`"
        );
    }
}

#[test]
fn paren_join_on_right_binds_nested_on_local_and_outer_on_absolute() {
    // `t JOIN (u JOIN v ON u.d = v.f) ON t.a = v.e`. Absolute layout: t@0, u@3, v@6.
    // The OUTER `on` (t.a = v.e) binds in the ABSOLUTE scope: t.a = Column(0),
    // v.e = Column(6). The NESTED `on` (u.d = v.f) binds in the sub-join's own LOCAL
    // 0-based space (u@0, v@3): u.d = Column(1), v.f = Column(4) — NOT the absolute
    // Column(4)/Column(7). This is the crux: the executor evaluates the sub-join
    // standalone, so its `on` MUST read local registers.
    let p = plan("SELECT * FROM t JOIN (u JOIN v ON u.d = v.f) ON t.a = v.e");
    let top = expect_join(under_project(&p.root));
    assert_eq!(
        top.left_width, 2,
        "left operand is the single table t (width 3)"
    );
    assert_eq!(
        top.right_width, 4,
        "right operand is the (u JOIN v) sub-join (width 6)"
    );
    // Outer equi-key reads ABSOLUTE registers (t.a=Column(0), v.e=Column(6)); both
    // `t.a=v.e` and the nested `u.d=v.f` are hash keys, so each `on` is stripped to None
    // and the register binding is pinned through the hash keys instead.
    assert_hash_equikey_combined(top, 0, 4);
    // The right child IS the nested join, its equi-key in LOCAL registers (u.d=1, v.f=4).
    let inner = expect_join(top.right.as_ref());
    assert_eq!(inner.left_width, 2, "nested left u (width 3)");
    assert_eq!(inner.right_width, 2, "nested right v (width 3)");
    assert_hash_equikey_combined(inner, 1, 3);
    // A parenthesized right operand is a sub-join, never a single base table, so it

    // it takes a hash/nested strategy via choose_join_strategy.
    assert_eq!(p.result_columns, vec!["a", "b", "c", "d", "e", "f"]);
}

#[test]
fn paren_join_under_right_join_threads_join_type_and_keeps_flat_bases() {
    // LEFT/RIGHT/FULL are the join types; the paren planner path is join-type-agnostic for

    // t.a=u.c) RIGHT JOIN v ON t.a=v.e`: left is the (t JOIN u) sub-join (width 6),
    // right is v (width 3), join_type is Right, and the outer ON is absolute
    // t.a=Column(0), v.e=Column(6). RIGHT/FULL never uses IndexNestedLoop (the executor
    // rejects it), so the strategy is hash/nested here too.
    let p = plan("SELECT * FROM (t JOIN u ON t.a = u.c) RIGHT JOIN v ON t.a = v.e");
    let top = expect_join(under_project(&p.root));
    assert!(
        matches!(top.join_type, JoinType::Right),
        "RIGHT threaded from op.kind, got {:?}",
        top.join_type
    );
    assert_eq!(top.left_width, 4, "left (t JOIN u) sub-join width 6");
    assert_eq!(top.right_width, 2, "right v width 3");
    // The RIGHT-join equi-key is a hash key too (Hash serves Right); its absolute
    // registers (t.a=Column(0), v.e=Column(6)) are pinned through the hash keys.
    assert_hash_equikey_combined(top, 0, 4);
    // The left child is the (t JOIN u) sub-join; its `t.a=u.c` equi-key is a hash key
    // in the sub-join's own local register space (t.a=Column(0), u.c=Column(3)).
    let inner = expect_join(top.left.as_ref());
    assert_eq!(inner.left_width, 2);
    assert_eq!(inner.right_width, 2);
    assert_hash_equikey_combined(inner, 0, 2);
}

#[test]
fn paren_join_on_left_builds_a_left_child_subjoin() {
    // `(t JOIN u ON t.a = u.c) JOIN v ON u.d > v.f`. The left operand is the sub-join,
    // so the top join's `left_width` is the COMBINED t+u width (6), and its left child
    // is itself a Join. The outer `on` (u.d > v.f) is absolute: u.d = Column(4) (u@3,
    // col 1), v.f = Column(7). A left-position sub-join's local base is 0 (it is
    // leftmost), so its inner `on` (t.a = u.c) is Column(0) = Column(3).
    let p = plan("SELECT * FROM (t JOIN u ON t.a = u.c) JOIN v ON u.d > v.f");
    let top = expect_join(under_project(&p.root));
    assert_eq!(
        top.left_width, 4,
        "left operand is the (t JOIN u) sub-join (width 6)"
    );
    assert_eq!(
        top.right_width, 2,
        "right operand is the single table v (width 3)"
    );
    // The outer `u.d>v.f` is no equality, so it stays on the node in full.
    assert_col_cmp(
        top.on.as_ref().expect("outer ON"),
        ComparisonOp::Greater,
        3,
        5,
    );
    // The inner `t.a=u.c` IS a hash key, stripped into the strategy.
    let inner = expect_join(top.left.as_ref());
    assert_eq!(inner.left_width, 2);
    assert_eq!(inner.right_width, 2);
    assert_hash_equikey_combined(inner, 0, 2);
}

#[test]
fn sole_paren_join_is_the_whole_from_and_matches_the_flat_join() {
    // `FROM (t JOIN u ON t.a = u.c)` — a parenthesized join as the ENTIRE FROM.
    // Wrapping the whole FROM changes nothing, so the plan equals `FROM t JOIN u`:
    // one Join, left_width 3, right_width 3, on Column(0) = Column(3).
    let p = plan("SELECT * FROM (t JOIN u ON t.a = u.c)");
    let j = expect_join(under_project(&p.root));
    assert_eq!(j.left_width, 2);
    assert_eq!(j.right_width, 2);
    assert_hash_equikey_combined(j, 0, 2);
    assert_eq!(p.result_columns, vec!["a", "b", "c", "d"]);
}

#[test]
fn both_operands_parenthesized_builds_two_subjoin_children() {
    // `(t JOIN u ON t.a=u.c) JOIN (v JOIN w ON v.e=w.a) ON t.a = v.e`. Absolute:
    // t@0, u@3, v@6, w@9. BOTH operands are sub-joins: top.left_width = 6 (t+u),
    // top.right_width = 6 (v+w). The outer `on` (t.a = v.e) is absolute: Column(0) =
    // Column(6). The RIGHT sub-join's `on` (v.e = w.a) is LOCAL (v@0, w@3):
    // Column(0) = Column(3), NOT the absolute Column(6)=Column(9).
    let p = plan("SELECT * FROM (t JOIN u ON t.a = u.c) JOIN (v JOIN w ON v.e = w.a) ON t.a = v.e");
    let top = expect_join(under_project(&p.root));
    assert_eq!(top.left_width, 4, "left (t JOIN u) width 6");
    assert_eq!(top.right_width, 4, "right (v JOIN w) width 6");
    // All three equi-keys are integer = integer hash keys. The outer key is pinned in
    // ABSOLUTE registers (t.a=Column(0), v.e=Column(6)); each sub-join's key is pinned
    // in its own LOCAL 0-based space (Column(0)=Column(3)).
    assert_hash_equikey_combined(top, 0, 4);
    let left = expect_join(top.left.as_ref());
    assert_hash_equikey_combined(left, 0, 2);
    let right = expect_join(top.right.as_ref());
    assert_hash_equikey_combined(right, 0, 2);
}

#[test]
fn derived_schema_inherits_bare_column_collation() {
    use super::derived_schema;
    use coordinator_types::Collation;

    let string_col = col("s", TEXT);
    let c = TestCatalog::single(
        coordinator_types::DatabaseId::DEFAULT,
        vec![
            tdef("t", vec![col("a", INT), col("b", TEXT)]),
            tdef("tc", vec![string_col]),
        ],
    );
    let schema = |sql: &str| {
        let ast = parse(sql).expect("parse ok");
        let stmt = ast.statements.into_iter().next().expect("one statement");
        let Statement::Select(sel) = stmt else {
            panic!("expected a SELECT: {sql}")
        };
        derived_schema(&c, &sel).expect("derived_schema ok")
    };

    let s = schema("SELECT a, b AS x FROM t");
    let names: Vec<&str> = s.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["a", "x"]);
    assert!(
        s.iter().all(|c| c.data_type == super::pending_type()),
        "types are pending"
    );

    let s = schema("SELECT * FROM tc");
    assert_eq!(
        s[0].collation,
        Collation::Binary,
        "`*` uses binary equality"
    );
    let s = schema("SELECT s FROM tc");
    assert_eq!(
        s[0].collation,
        Collation::Binary,
        "bare `s` uses binary equality"
    );
    let s = schema("SELECT concat(s, '') AS z FROM tc");
    assert_eq!(
        s[0].collation,
        Collation::Binary,
        "an expression's collation is BINARY"
    );
}

#[test]
fn join_side_classification_handles_non_capturing_and_capturing_lambdas() {
    let c = TestCatalog::single(
        coordinator_types::DatabaseId::DEFAULT,
        vec![
            tdef("a", vec![col("id", "Int64"), col("arr", "Array(Int64)")]),
            tdef("b", vec![col("id", "Int64"), col("arr", "Array(Int64)")]),
        ],
    );
    let plan_with = |sql: &str| {
        let ast = parse(sql).expect("parse ok");
        let stmt = ast.statements.first().expect("one statement");
        QueryPlanner::new().plan(stmt, &c).expect("plan ok")
    };

    // Non-capturing lambda on the right side is RightOnly, so the join uses a hash
    // key and preserves the lambda parameter register (`Column(0)`) instead of
    // mistaking it for left-table column 0 or rebasing it.
    let p = plan_with("SELECT a.id FROM a JOIN b ON a.arr = array_map(x -> x + 1, b.arr)");
    let j = expect_join(under_project(&p.root));
    let JoinStrategy::Hash { right_keys, .. } = &j.strategy else {
        panic!("expected hash join, got {:?}", j.strategy);
    };
    let EvalExpr::HigherOrderFunc { args, lambdas, .. } = &right_keys[0] else {
        panic!(
            "expected HigherOrderFunc right key, got {:?}",
            right_keys[0]
        );
    };
    assert!(matches!(args[0], EvalExpr::Column(1)), "b.arr rebased to 1");
    assert!(!lambdas[0].captures);
    assert_eq!(lambdas[0].parameter_base, 0);

    // Capturing lambda whose body ignores its parameter still depends on the full
    // combined row width (`parameter_base`), so it must stay in the combined `on`
    // rather than rebasing onto a narrower standalone right row.
    let p = plan_with("SELECT a.id FROM a JOIN b ON a.arr = array_map(x -> b.id, b.arr)");
    let j = expect_join(under_project(&p.root));
    assert!(
        matches!(j.strategy, JoinStrategy::NestedLoop),
        "capturing lambda must not be rebased into a standalone right hash key"
    );
}
