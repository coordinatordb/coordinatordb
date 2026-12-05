/*! Bounded ordering matches an independent stable reference and a full sort for numeric, nullable, text, and multi-column keys. */

mod conformance;

use std::cmp::Ordering;

use conformance::*;
use coordinator::{Connection, Value};

#[derive(Clone)]
struct R {
    seq: i64,
    k: Option<i64>,
    a: i64,
    b: i64,
    t: String,
}

fn dataset() -> Vec<R> {
    let pool = [
        "banana", "Apple", "cherry", "Date", "apple", "Banana", "CHERRY", "date",
    ];
    (0..200i64)
        .map(|seq| R {
            seq,
            k: if seq % 17 == 0 {
                None
            } else {
                Some((seq * 37 + 13) % 30)
            },
            a: (seq * 7) % 12,
            b: (seq * 101 + 5) % 200,
            t: pool[(seq as usize) % pool.len()].to_string(),
        })
        .collect()
}

fn populate(db: &mut Connection, data: &[R]) {
    exec(
        db,
        "CREATE TABLE big(seq Int64 NULL,  k Int64 NULL,  a Int64 NULL,  b Int64 NULL,  t String NULL)",
    );
    for r in data {
        let kv = r.k.map_or_else(|| "NULL".to_string(), |v| v.to_string());
        exec(
            db,
            &format!(
                "INSERT INTO big(seq, k, a, b, t) VALUES ({}, {}, {}, {}, '{}')",
                r.seq, kv, r.a, r.b, r.t
            ),
        );
    }
}

fn big() -> (Connection, Vec<R>) {
    let data = dataset();
    let mut db = mem();
    populate(&mut db, &data);
    (db, data)
}

fn stable<F: FnMut(&R, &R) -> Ordering>(data: &[R], mut cmp: F) -> Vec<R> {
    let mut v = data.to_vec();
    v.sort_by(|x, y| cmp(x, y));
    v
}

fn kval(k: &Option<i64>) -> Value {
    match k {
        Some(v) => int(*v),
        None => null(),
    }
}

fn proj_k_seq(rows: &[R]) -> Vec<Vec<Value>> {
    rows.iter().map(|r| vec![kval(&r.k), int(r.seq)]).collect()
}

fn proj_a_b(rows: &[R]) -> Vec<Vec<Value>> {
    rows.iter().map(|r| vec![int(r.a), int(r.b)]).collect()
}

fn proj_t_seq(rows: &[R]) -> Vec<Vec<Value>> {
    rows.iter().map(|r| vec![text(&r.t), int(r.seq)]).collect()
}

fn k_asc(x: &R, y: &R) -> Ordering {
    match (&x.k, &y.k) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Greater,
        (Some(_), None) => Ordering::Less,
        (Some(a), Some(b)) => a.cmp(b),
    }
}

fn k_desc(x: &R, y: &R) -> Ordering {
    match (&x.k, &y.k) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Greater,
        (Some(_), None) => Ordering::Less,
        (Some(a), Some(b)) => b.cmp(a),
    }
}

fn k_asc_nulls_first(x: &R, y: &R) -> Ordering {
    match (&x.k, &y.k) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        (Some(a), Some(b)) => a.cmp(b),
    }
}

fn a_asc_b_desc(x: &R, y: &R) -> Ordering {
    x.a.cmp(&y.a).then_with(|| y.b.cmp(&x.b))
}

fn t_bytes(x: &R, y: &R) -> Ordering {
    x.t.as_bytes().cmp(y.t.as_bytes())
}

fn assert_prefix(bounded: &[Vec<Value>], full: &[Vec<Value>], n: usize, ctx: &str) {
    let want = &full[..n.min(full.len())];
    assert_eq!(bounded.len(), want.len(), "{ctx}: row count");
    for (i, (g, e)) in bounded.iter().zip(want).enumerate() {
        assert!(
            g.len() == e.len() && g.iter().zip(e).all(|(x, y)| value_eq(x, y)),
            "{ctx}: row {i}: bounded {g:?} != full-sort-truncated {e:?}"
        );
    }
}

#[test]
fn reference_matches_the_engine_full_sort() {
    let (mut db, data) = big();
    assert_rows(
        &mut db,
        "SELECT k, seq FROM big ORDER BY k",
        &proj_k_seq(&stable(&data, k_asc)),
    );
    assert_rows(
        &mut db,
        "SELECT k, seq FROM big ORDER BY k DESC",
        &proj_k_seq(&stable(&data, k_desc)),
    );
    assert_rows(
        &mut db,
        "SELECT k, seq FROM big ORDER BY k NULLS FIRST",
        &proj_k_seq(&stable(&data, k_asc_nulls_first)),
    );
    assert_rows(
        &mut db,
        "SELECT a, b FROM big ORDER BY a, b DESC",
        &proj_a_b(&stable(&data, a_asc_b_desc)),
    );
    assert_rows(
        &mut db,
        "SELECT t, seq FROM big ORDER BY t",
        &proj_t_seq(&stable(&data, t_bytes)),
    );
}

#[test]
fn orderby_k_limit_5() {
    let (mut db, data) = big();
    let want = proj_k_seq(&stable(&data, k_asc)[..5]);
    assert_rows(&mut db, "SELECT k, seq FROM big ORDER BY k LIMIT 5", &want);
}

#[test]
fn orderby_k_limit_5_offset_3() {
    let (mut db, data) = big();
    let want = proj_k_seq(&stable(&data, k_asc)[3..8]);
    assert_rows(
        &mut db,
        "SELECT k, seq FROM big ORDER BY k LIMIT 5 OFFSET 3",
        &want,
    );
}

#[test]
fn orderby_k_desc_limit_5() {
    let (mut db, data) = big();
    let want = proj_k_seq(&stable(&data, k_desc)[..5]);
    assert_rows(
        &mut db,
        "SELECT k, seq FROM big ORDER BY k DESC LIMIT 5",
        &want,
    );
}

#[test]
fn orderby_k_nulls_first_limit_5() {
    let (mut db, data) = big();
    let want = proj_k_seq(&stable(&data, k_asc_nulls_first)[..5]);
    assert_rows(
        &mut db,
        "SELECT k, seq FROM big ORDER BY k NULLS FIRST LIMIT 5",
        &want,
    );
}

#[test]
fn orderby_two_key_a_asc_b_desc_limit_5() {
    let (mut db, data) = big();
    let want = proj_a_b(&stable(&data, a_asc_b_desc)[..5]);
    assert_rows(
        &mut db,
        "SELECT a, b FROM big ORDER BY a, b DESC LIMIT 5",
        &want,
    );
}

#[test]
fn limit_0_returns_no_rows() {
    let (mut db, _data) = big();
    let empty: &[Vec<Value>] = &[];
    assert_rows(&mut db, "SELECT k, seq FROM big ORDER BY k LIMIT 0", empty);
}

#[test]
fn limit_beyond_row_count_returns_all_ordered() {
    let (mut db, data) = big();
    let want = proj_k_seq(&stable(&data, k_asc));
    assert_eq!(want.len(), 200, "sanity: the dataset has 200 rows");
    assert_rows(
        &mut db,
        "SELECT k, seq FROM big ORDER BY k LIMIT 1000",
        &want,
    );
}

#[test]
fn tie_stability_bounded_equals_unbounded_truncated() {
    let (mut db, _data) = big();
    let full_asc = query(&mut db, "SELECT k, seq FROM big ORDER BY k").rows;
    for n in [1usize, 5, 20, 50, 137, 199, 200, 500] {
        let bounded = query(
            &mut db,
            &format!("SELECT k, seq FROM big ORDER BY k LIMIT {n}"),
        )
        .rows;
        assert_prefix(&bounded, &full_asc, n, &format!("ORDER BY k LIMIT {n}"));
    }
    let full_desc = query(&mut db, "SELECT k, seq FROM big ORDER BY k DESC").rows;
    for n in [1usize, 5, 20, 50] {
        let bounded = query(
            &mut db,
            &format!("SELECT k, seq FROM big ORDER BY k DESC LIMIT {n}"),
        )
        .rows;
        assert_prefix(
            &bounded,
            &full_desc,
            n,
            &format!("ORDER BY k DESC LIMIT {n}"),
        );
    }
}

#[test]
fn tie_stability_bounded_equals_unbounded_with_offset() {
    let (mut db, _data) = big();
    let full = query(&mut db, "SELECT k, seq FROM big ORDER BY k").rows;
    for (off, lim) in [(0usize, 10usize), (3, 7), (25, 25), (100, 50)] {
        let bounded = query(
            &mut db,
            &format!("SELECT k, seq FROM big ORDER BY k LIMIT {lim} OFFSET {off}"),
        )
        .rows;
        let want: Vec<Vec<Value>> = full.iter().skip(off).take(lim).cloned().collect();
        assert_prefix(
            &bounded,
            &want,
            want.len(),
            &format!("LIMIT {lim} OFFSET {off}"),
        );
    }
}

#[test]
fn dynamic_null_ordering_under_bound_preserves_type() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE num(v Dynamic)");
    exec(
        &mut db,
        "INSERT INTO num VALUES (3), (NULL), (1.5), (2), (0.5), (1)",
    );
    assert_rows(
        &mut db,
        "SELECT v FROM num ORDER BY v LIMIT 4",
        &[vec![real(0.5)], vec![real(1.5)], vec![int(1)], vec![int(2)]],
    );
    assert_rows(
        &mut db,
        "SELECT dynamic_type(v) FROM num ORDER BY v",
        &[
            vec![text("Float64")],
            vec![text("Float64")],
            vec![text("UInt8")],
            vec![text("UInt8")],
            vec![text("UInt8")],
            vec![text("None")],
        ],
    );

    let full = query(&mut db, "SELECT v FROM num ORDER BY v").rows;
    let bounded = query(&mut db, "SELECT v FROM num ORDER BY v LIMIT 4").rows;
    assert_prefix(&bounded, &full, 4, "num ORDER BY v LIMIT 4");
}

#[test]
fn int_real_equal_value_tie_under_bound_matches_full_sort() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE tievals(v Float64 NULL)");
    exec(&mut db, "INSERT INTO tievals VALUES (2), (2.0), (5), (2)");
    let full = query(&mut db, "SELECT v FROM tievals ORDER BY v").rows;
    for n in [1usize, 2, 3] {
        let bounded = query(
            &mut db,
            &format!("SELECT v FROM tievals ORDER BY v LIMIT {n}"),
        )
        .rows;
        assert_prefix(&bounded, &full, n, &format!("tievals LIMIT {n}"));
    }
}

#[test]
fn orderby_text_limit_5() {
    let (mut db, data) = big();
    let want = proj_t_seq(&stable(&data, t_bytes)[..5]);
    assert_rows(&mut db, "SELECT t, seq FROM big ORDER BY t LIMIT 5", &want);
}

#[test]
fn numeric_topn_threshold_matches_full_sort_across_workers() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE topn(seq UInt64, k UInt64, score Float64 NULL)",
    );
    let values = (0..256u64)
        .map(|seq| {
            let score = if seq % 29 == 0 {
                "NULL".to_string()
            } else if seq % 31 == 0 {
                "sqrt(-1)".to_string()
            } else {
                ((seq * 37 % 17) / 2).to_string()
            };
            format!("({seq}, {}, {score})", seq % 5)
        })
        .collect::<Vec<_>>()
        .join(",");
    exec(&mut db, &format!("INSERT INTO topn VALUES {values}"));
    for workers in [1, 2, 4, 8] {
        let settings = format!("SETTINGS max_workers = {workers}, merge_min_rows_per_task = 1");
        let full = query(
            &mut db,
            &format!("SELECT seq, k, score FROM topn ORDER BY score DESC, k ASC {settings}"),
        )
        .rows;
        let bounded = query(
            &mut db,
            &format!(
                "SELECT seq, k, score FROM topn ORDER BY score DESC, k ASC \
                 LIMIT 20 OFFSET 3 {settings}"
            ),
        )
        .rows;
        assert_prefix(
            &bounded,
            &full[3..],
            20,
            &format!("numeric top-n with {workers} workers"),
        );
    }
}
