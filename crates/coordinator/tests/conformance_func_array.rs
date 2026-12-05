/*! Native array and higher-order functions checked through the public SQL API. */

mod conformance;

use conformance::*;
use coordinator::Value;

#[test]
fn array_map_applies_a_typed_lambda_to_each_element() {
    eval_eq(
        "array_map(x -> x + 1, [1, 2, 3])",
        Value::Array(Box::new([uint(2), uint(3), uint(4)])),
    );
    assert_eq!(eval_type("array_map(x -> x + 1, [1, 2])"), "Array(UInt16)");
}

#[test]
fn array_map_captures_outer_columns_and_shadows_them_with_parameters() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(x Int64, a Array(Int64)) ENGINE = Memory",
    );
    exec(&mut db, "INSERT INTO t VALUES (10, [1, 2]), (20, [3])");
    assert_rows(
        &mut db,
        "SELECT array_map(x -> x + a[1], a) FROM t ORDER BY a[1]",
        &[
            &[Value::Array(Box::new([int(2), int(3)]))],
            &[Value::Array(Box::new([int(6)]))],
        ],
    );
    assert_rows(
        &mut db,
        "SELECT array_map(a -> a + x, a) FROM t ORDER BY a[1]",
        &[
            &[Value::Array(Box::new([int(11), int(12)]))],
            &[Value::Array(Box::new([int(23)]))],
        ],
    );
}

#[test]
fn lambda_sort_returns_elements_ordered_by_computed_keys() {
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT array_sort(x -> -x, [1,2,3]), array_sort_descending(x -> -x, [1,2,3])",
        &[&[
            Value::Array(Box::new([uint(3), uint(2), uint(1)])),
            Value::Array(Box::new([uint(1), uint(2), uint(3)])),
        ]],
    );
}

#[test]
fn array_fold_threads_the_accumulator_through_every_lambda_call() {
    eval_eq(
        "array_fold((acc,x) -> acc + x * 2, [1,2,3,4], 3::Int64)",
        int(23),
    );
    eval_eq(
        "array_fold((acc,x,y) -> acc + x * y, [1,2,3], [4,5,6], 0::Int64)",
        int(32),
    );
}

#[test]
fn array_join_reuses_only_an_identical_expansion() {
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT array_expand_rows([1,2]) AS x, x + 10",
        &[&[uint(1), uint(11)], &[uint(2), uint(12)]],
    );
    assert_rows(
        &mut db,
        "SELECT array_expand_rows(a) FROM (SELECT [0,1,2] AS a) WHERE array_expand_rows(a) > 1",
        &[&[uint(2)]],
    );
    assert_rows(
        &mut db,
        "SELECT array_expand_rows(a), array_expand_rows(array_concat(a, [])) FROM (SELECT [1,2] AS a)",
        &[
            &[uint(1), uint(1)],
            &[uint(1), uint(2)],
            &[uint(2), uint(1)],
            &[uint(2), uint(2)],
        ],
    );
}

#[test]
fn array_join_and_window_results_use_distinct_registers() {
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT array_expand_rows(a), row_number() OVER () FROM (SELECT [10,20] AS a)",
        &[&[uint(10), uint(1)], &[uint(20), uint(1)]],
    );
}
