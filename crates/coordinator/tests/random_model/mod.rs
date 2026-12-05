#![allow(dead_code)]
/*!
 * Seeded row models for storage integration tests. Predicates retain an executable
 * Rust tree beside their SQL, so expected rows never come from another SQL engine.
 * Shared type codecs construct values; query planning, evaluation and storage are
 * exercised only by the subject connection.
 */

use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::OnceLock;

use coordinator::{Connection, Value};
use coordinator_types::{Collation, DataType, NullOrder, compare_values, read_text};

/** A reproducible SplitMix64 stream. */
pub struct Random(pub u64);

impl Random {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

#[derive(Clone, Copy)]
pub enum Kind {
    Integer,
    String,
    Date,
    Enumeration,
    Address,
    Identifier,
    Float,
}

pub const KINDS: &[Kind] = &[
    Kind::Integer,
    Kind::String,
    Kind::Date,
    Kind::Enumeration,
    Kind::Address,
    Kind::Identifier,
    Kind::Float,
];

impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Integer => "Int64",
            Self::String => "String",
            Self::Date => "Date",
            Self::Enumeration => "Enum8('x' = -1, 'y' = 0, 'z' = 5)",
            Self::Address => "IPv4",
            Self::Identifier => "UUID",
            Self::Float => "Float64",
        }
    }

    fn ty(self) -> DataType {
        static TYPES: OnceLock<[DataType; 7]> = OnceLock::new();
        TYPES.get_or_init(|| {
            std::array::from_fn(|index| DataType::from_name(KINDS[index].name()).unwrap())
        })[self as usize]
            .clone()
    }

    fn key(self, random: &mut Random, special: bool) -> Key {
        let text = match self {
            Self::Integer => (random.below(60) as i64 - 30).to_string(),
            Self::String => (0..random.below(3))
                .map(|_| (b'a' + random.below(3) as u8) as char)
                .collect(),
            Self::Date => format!("2024-01-{:02}", random.below(28) + 1),
            Self::Enumeration => ["x", "y", "z"][random.below(3) as usize].into(),
            Self::Address => format!("10.0.{}.{}", random.below(2), random.below(20)),
            Self::Identifier => format!(
                "{:08x}-0000-0000-0000-{:012x}",
                random.below(3),
                random.below(16)
            ),
            Self::Float if special => match random.below(10) {
                0 => "nan".into(),
                1 => "inf".into(),
                2 => "-inf".into(),
                3 => "-0.0".into(),
                _ => ((random.below(40) as f64 - 20.0) / 2.0).to_string(),
            },
            Self::Float => ((random.below(40) as f64 - 20.0) / 2.0).to_string(),
        };
        let sql = match self {
            Self::Integer => text.clone(),
            Self::Float => format!("to_float64('{text}')"),
            _ => format!("'{text}'"),
        };
        Key {
            value: read_text(&self.ty(), text.as_bytes()).unwrap(),
            sql,
        }
    }
}

#[derive(Clone)]
struct Key {
    value: Value,
    sql: String,
}

#[derive(Clone)]
struct Record {
    key: Key,
    j: i64,
    v: String,
    w: i64,
}

impl Record {
    fn values(&self) -> Vec<Value> {
        vec![
            self.key.value.clone(),
            Value::Int64(self.j),
            Value::string(&self.v),
            Value::Int64(self.w),
        ]
    }

    fn sql(&self) -> String {
        format!("({}, {}, '{}', {})", self.key.sql, self.j, self.v, self.w)
    }
}

/** SQL comparisons are partial for floating NaN, unlike the total sorting order. */
fn compare(kind: Kind, a: &Value, b: &Value) -> Option<Ordering> {
    match (a, b) {
        (Value::Float64(a), Value::Float64(b)) => a.partial_cmp(b),
        _ => Some(compare_values(
            &kind.ty(),
            a,
            b,
            NullOrder::Greatest,
            Collation::Binary,
        )),
    }
}

/** The engine hash joins compare floating keys by their representation, including NaN. */
fn join_equal(kind: Kind, a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Float64(a), Value::Float64(b)) => a.to_bits() == b.to_bits(),
        _ => compare(kind, a, b) == Some(Ordering::Equal),
    }
}

#[derive(Clone)]
enum Condition {
    Key(u8, Value),
    In(Vec<Value>, bool),
    Between(Value, Value),
    Remainder(i64, i64),
    Text(String),
    After(i64),
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
    Not(Box<Self>),
}

impl Condition {
    fn holds(&self, kind: Kind, row: &Record) -> bool {
        match self {
            Self::Key(op, key) => {
                let cmp = compare(kind, &row.key.value, key);
                match op {
                    0 => cmp == Some(Ordering::Equal),
                    1 => cmp == Some(Ordering::Less),
                    2 => matches!(cmp, Some(Ordering::Less | Ordering::Equal)),
                    3 => cmp == Some(Ordering::Greater),
                    _ => matches!(cmp, Some(Ordering::Greater | Ordering::Equal)),
                }
            }
            Self::In(keys, negated) => {
                keys.iter()
                    .any(|key| compare(kind, &row.key.value, key) == Some(Ordering::Equal))
                    != *negated
            }
            Self::Between(low, high) => {
                matches!(
                    compare(kind, &row.key.value, low),
                    Some(Ordering::Greater | Ordering::Equal)
                ) && matches!(
                    compare(kind, &row.key.value, high),
                    Some(Ordering::Less | Ordering::Equal)
                )
            }
            Self::Remainder(divisor, remainder) => row.j % divisor == *remainder,
            Self::Text(value) => row.v == *value,
            Self::After(value) => row.j > *value,
            Self::And(a, b) => a.holds(kind, row) && b.holds(kind, row),
            Self::Or(a, b) => a.holds(kind, row) || b.holds(kind, row),
            Self::Not(inner) => !inner.holds(kind, row),
        }
    }
}

struct Predicate {
    sql: String,
    condition: Condition,
}

impl Predicate {
    fn sql(&self, alias: &str) -> String {
        self.sql.replace("{a}", alias)
    }
    fn holds(&self, kind: Kind, row: &Record) -> bool {
        self.condition.holds(kind, row)
    }
}

fn predicate(random: &mut Random, kind: Kind, depth: usize) -> Predicate {
    let form = random.below(10);
    let first = kind.key(random, false);
    let (sql, condition) = match form {
        0..=4 => {
            let operator = ["=", "<", "<=", ">", ">="][form as usize];
            (
                format!("{{a}}.k {operator} {}", first.sql),
                Condition::Key(form as u8, first.value),
            )
        }
        5 | 6 => {
            let second = kind.key(random, false);
            (
                format!(
                    "{{a}}.k {}IN ({}, {})",
                    if form == 6 { "NOT " } else { "" },
                    first.sql,
                    second.sql
                ),
                Condition::In(vec![first.value, second.value], form == 6),
            )
        }
        7 => {
            let second = kind.key(random, false);
            (
                format!("{{a}}.k BETWEEN {} AND {}", first.sql, second.sql),
                Condition::Between(first.value, second.value),
            )
        }
        8 => {
            let remainder = random.below(3) as i64;
            (
                format!("{{a}}.j % 3 = {remainder}"),
                Condition::Remainder(3, remainder),
            )
        }
        _ => {
            let value = format!("v{}", random.below(5));
            (format!("{{a}}.v = '{value}'"), Condition::Text(value))
        }
    };
    if depth == 0 || random.below(3) == 0 {
        return Predicate { sql, condition };
    }
    let other = predicate(random, kind, depth - 1);
    let (sql, condition) = match random.below(3) {
        0 => (
            format!("({sql} AND {})", other.sql),
            Condition::And(Box::new(condition), Box::new(other.condition)),
        ),
        1 => (
            format!("({sql} OR {})", other.sql),
            Condition::Or(Box::new(condition), Box::new(other.condition)),
        ),
        _ => (
            format!("NOT ({sql} AND {})", other.sql),
            Condition::Not(Box::new(Condition::And(
                Box::new(condition),
                Box::new(other.condition),
            ))),
        ),
    };
    Predicate { sql, condition }
}

fn execute(db: &mut Connection, seed: u64, sql: &str) {
    db.execute(sql)
        .unwrap_or_else(|error| panic!("seed {seed}: {sql}: {error:?}"));
}

fn assert_rows(db: &mut Connection, seed: u64, sql: &str, expected: Vec<Vec<Value>>) {
    let got = db
        .query(sql)
        .unwrap_or_else(|error| panic!("seed {seed}: {sql}: {error:?}"));
    assert_eq!(got.rows, expected, "seed {seed}: {sql}");
}

fn ordered(kind: Kind, rows: &[Record]) -> Vec<Record> {
    let mut rows = rows.to_vec();
    let ty = kind.ty();
    rows.sort_by(|a, b| {
        compare_values(
            &ty,
            &a.key.value,
            &b.key.value,
            NullOrder::Greatest,
            Collation::Binary,
        )
        .then(a.j.cmp(&b.j))
        .then(a.v.cmp(&b.v))
        .then(a.w.cmp(&b.w))
    });
    rows
}

fn create(db: &mut Connection, seed: u64, table: &str, engine: &str, kind: Kind, granularity: u64) {
    let key = if engine == "MergeColumns" {
        format!(" ORDER BY (k, j) SETTINGS index_step = {granularity}, max_merge_parts = 3")
    } else {
        String::new()
    };
    execute(
        db,
        seed,
        &format!(
            "CREATE TABLE {table}(k {}, j Int64, v String, w Int64) ENGINE = {engine}{key}",
            kind.name()
        ),
    );
}

fn fresh(random: &mut Random, kind: Kind, sequence: &mut i64) -> Vec<Record> {
    (0..1 + random.below(30))
        .map(|_| {
            *sequence += 1;
            Record {
                key: kind.key(random, true),
                j: *sequence,
                v: format!("v{}", random.below(5)),
                w: *sequence,
            }
        })
        .collect()
}

fn append(db: &mut Connection, seed: u64, table: &str, rows: &[Record]) {
    if !rows.is_empty() {
        execute(
            db,
            seed,
            &format!(
                "INSERT INTO {table} VALUES {}",
                rows.iter().map(Record::sql).collect::<Vec<_>>().join(", ")
            ),
        );
    }
}

/** Compare random reads, joins, correlated subqueries, aggregates and physical key order. */
pub fn reads(engine: &str, kind: Kind, seed: u64) {
    let mut random = Random(seed);
    let mut db = Connection::open_in_memory().unwrap();
    let granularity = 1 + random.below(8);
    for table in ["m", "n"] {
        create(&mut db, seed, table, engine, kind, granularity);
    }
    let (mut left, mut right, mut sequence) = (Vec::new(), Vec::new(), 0);
    for _ in 0..8 {
        let rows = fresh(&mut random, kind, &mut sequence);
        let (table, model) = if random.below(3) == 0 {
            ("n", &mut right)
        } else {
            ("m", &mut left)
        };
        append(&mut db, seed, table, &rows);
        model.extend(rows);
        if random.below(3) == 0 {
            execute(&mut db, seed, &format!("OPTIMIZE TABLE {table} FINAL"));
        }
    }
    for _ in 0..40 {
        let p = predicate(&mut random, kind, 2);
        let matching: Vec<Record> = left
            .iter()
            .filter(|row| p.holds(kind, row))
            .cloned()
            .collect();
        let sql = p.sql("x");
        match random.below(8) {
            0 => assert_rows(
                &mut db,
                seed,
                &format!("SELECT k, j, v, w FROM m x WHERE {sql} ORDER BY k, j, v, w"),
                ordered(kind, &matching)
                    .iter()
                    .map(Record::values)
                    .collect(),
            ),
            1 => assert_rows(
                &mut db,
                seed,
                &format!("SELECT count() FROM m x WHERE {sql}"),
                vec![vec![Value::UInt64(matching.len() as u64)]],
            ),
            2 => assert_rows(
                &mut db,
                seed,
                &format!("SELECT 1 FROM m x WHERE {sql}"),
                vec![vec![Value::UInt64(1)]; matching.len()],
            ),
            3 => {
                let q = predicate(&mut random, kind, 1);
                let mut pairs = Vec::new();
                for a in &matching {
                    for b in right.iter().filter(|b| q.holds(kind, b)) {
                        if join_equal(kind, &a.key.value, &b.key.value) {
                            pairs.push((a.j, b.j));
                        }
                    }
                }
                pairs.sort_unstable();
                assert_rows(
                    &mut db,
                    seed,
                    &format!(
                        "SELECT x.j, y.j FROM m x JOIN n y ON x.k = y.k WHERE {sql} AND {} ORDER BY x.j, y.j",
                        q.sql("y")
                    ),
                    pairs
                        .into_iter()
                        .map(|(a, b)| vec![Value::Int64(a), Value::Int64(b)])
                        .collect(),
                );
            }
            4 => {
                let q = predicate(&mut random, kind, 0);
                let mut triples = Vec::new();
                for a in &matching {
                    for b in &right {
                        if !join_equal(kind, &a.key.value, &b.key.value) {
                            continue;
                        }
                        for c in left
                            .iter()
                            .filter(|c| q.holds(kind, c) && b.j % 7 == c.j % 7)
                        {
                            triples.push((a.j, b.j, c.j));
                        }
                    }
                }
                triples.sort_unstable();
                triples.truncate(200);
                assert_rows(
                    &mut db,
                    seed,
                    &format!(
                        "SELECT x.j, y.j, z.j FROM (m x JOIN n y ON x.k = y.k) JOIN m z ON y.j % 7 = z.j % 7 WHERE {sql} AND {} ORDER BY x.j, y.j, z.j LIMIT 200",
                        q.sql("z")
                    ),
                    triples
                        .into_iter()
                        .map(|(a, b, c)| vec![Value::Int64(a), Value::Int64(b), Value::Int64(c)])
                        .collect(),
                );
            }
            5 => {
                let q = predicate(&mut random, kind, 1);
                let mut expected: Vec<_> = matching
                    .iter()
                    .map(|a| {
                        let count = right
                            .iter()
                            .filter(|b| {
                                compare(kind, &a.key.value, &b.key.value) == Some(Ordering::Equal)
                                    && q.holds(kind, b)
                            })
                            .count();
                        (a.j, count as u64)
                    })
                    .collect();
                expected.sort_unstable();
                assert_rows(
                    &mut db,
                    seed,
                    &format!(
                        "SELECT x.j, (SELECT count() FROM n y WHERE y.k = x.k AND {}) FROM m x WHERE {sql} ORDER BY x.j",
                        q.sql("y")
                    ),
                    expected
                        .into_iter()
                        .map(|(j, count)| vec![Value::Int64(j), Value::UInt64(count)])
                        .collect(),
                );
            }
            6 => {
                let mut expected: Vec<_> = left
                    .iter()
                    .filter(|a| {
                        right.iter().any(|b| {
                            compare(kind, &a.key.value, &b.key.value) == Some(Ordering::Equal)
                                && p.holds(kind, b)
                        })
                    })
                    .map(|a| a.j)
                    .collect();
                expected.sort_unstable();
                assert_rows(
                    &mut db,
                    seed,
                    &format!(
                        "SELECT x.j FROM m x WHERE EXISTS (SELECT 1 FROM n y WHERE y.k = x.k AND {}) ORDER BY x.j",
                        p.sql("y")
                    ),
                    expected
                        .into_iter()
                        .map(|j| vec![Value::Int64(j)])
                        .collect(),
                );
            }
            _ => {
                let mut groups: HashMap<Value, (u64, String)> = HashMap::new();
                for row in &matching {
                    let (count, max) = groups.entry(row.key.value.clone()).or_default();
                    *count += 1;
                    if row.v > *max {
                        *max = row.v.clone();
                    }
                }
                let mut groups: Vec<_> = groups.into_iter().collect();
                groups.sort_by(|(a, _), (b, _)| {
                    compare_values(&kind.ty(), a, b, NullOrder::Greatest, Collation::Binary)
                        .then_with(|| match (a, b) {
                            (Value::Float64(a), Value::Float64(b)) => {
                                a.to_string().cmp(&b.to_string())
                            }
                            _ => Ordering::Equal,
                        })
                });
                assert_rows(
                    &mut db,
                    seed,
                    &format!(
                        "SELECT k, count(), max(v) FROM m x WHERE {sql} GROUP BY k ORDER BY k, to_string(k)"
                    ),
                    groups
                        .into_iter()
                        .map(|(key, (count, max))| {
                            vec![key, Value::UInt64(count), Value::string(max)]
                        })
                        .collect(),
                );
            }
        }
    }
    execute(&mut db, seed, "OPTIMIZE TABLE m FINAL");
    if engine == "MergeColumns" {
        assert_rows(
            &mut db,
            seed,
            "SELECT k, j, v, w FROM m",
            ordered(kind, &left).iter().map(Record::values).collect(),
        );
    }
}

/** Compare every mutation step with an independently updated vector of rows. */
pub fn changes(engine: &str, kind: Kind, seed: u64, steps: u64) {
    changes_impl(engine, kind, seed, steps, false);
}

/** Exercise the same independent model through on-disk snapshot and journal reopen loops. */
pub fn persistent_reopens(kind: Kind, seed: u64, steps: u64) {
    changes_impl("Memory", kind, seed, steps, true);
}

fn changes_impl(engine: &str, kind: Kind, seed: u64, steps: u64, disk: bool) {
    let mut random = Random(seed);
    let path = disk.then(|| {
        std::env::temp_dir().join(format!(
            "coordinator-memory-random-{}-{seed}",
            std::process::id()
        ))
    });
    if let Some(path) = &path {
        let _ = std::fs::remove_dir_all(path);
    }
    let mut db = match &path {
        Some(path) => Connection::open(path).unwrap(),
        None => Connection::open_in_memory().unwrap(),
    };
    create(&mut db, seed, "m", engine, kind, 1 + random.below(8));
    let (mut model, mut sequence) = (Vec::<Record>::new(), 0);
    let sync = if engine == "MergeColumns" {
        " SETTINGS wait_for_mutations = 2"
    } else {
        ""
    };
    for step in 0..steps {
        let p = predicate(&mut random, kind, 1);
        let condition = p.sql("m");
        match random.below(10) {
            0 | 1 => {
                let rows = fresh(&mut random, kind, &mut sequence);
                append(&mut db, seed, "m", &rows);
                model.extend(rows);
            }
            2 | 3 => {
                let query = if engine == "MergeColumns" && step % 2 == 0 {
                    format!("DELETE FROM m WHERE {condition}")
                } else {
                    format!("CHANGE TABLE m DELETE WHERE {condition}{sync}")
                };
                execute(&mut db, seed, &query);
                model.retain(|row| !p.holds(kind, row));
            }
            4 => {
                execute(
                    &mut db,
                    seed,
                    &format!("CHANGE TABLE m UPDATE v = 'u{step}' WHERE {condition}{sync}"),
                );
                for row in &mut model {
                    if p.holds(kind, row) {
                        row.v = format!("u{step}");
                    }
                }
            }
            5 => {
                let key = kind.key(&mut random, true);
                if engine == "MergeColumns" {
                    let mut found: Vec<_> = model
                        .iter()
                        .filter(|row| p.holds(kind, row))
                        .cloned()
                        .collect();
                    execute(&mut db, seed, &format!("DELETE FROM m WHERE {condition}"));
                    model.retain(|row| !p.holds(kind, row));
                    for row in &mut found {
                        row.key = key.clone();
                    }
                    append(&mut db, seed, "m", &found);
                    model.extend(found);
                } else {
                    execute(
                        &mut db,
                        seed,
                        &format!(
                            "CHANGE TABLE m UPDATE k = {}, j = j + 1000 WHERE {condition}",
                            key.sql
                        ),
                    );
                    for row in &mut model {
                        if p.holds(kind, row) {
                            row.key = key.clone();
                            row.j += 1000;
                        }
                    }
                }
            }
            6 => {
                execute(
                    &mut db,
                    seed,
                    &format!(
                        "CHANGE TABLE m UPDATE w = w + length(v) + 1000, v = v || 'x' WHERE {condition}{sync}"
                    ),
                );
                for row in &mut model {
                    if p.holds(kind, row) {
                        row.w += row.v.len() as i64 + 1000;
                        row.v.push('x');
                    }
                }
            }
            7 => {
                let maxima: Vec<String> = (0..5)
                    .map(|group| {
                        model
                            .iter()
                            .filter(|row| row.j % 5 == group)
                            .map(|row| row.v.as_str())
                            .max()
                            .unwrap_or("")
                            .to_string()
                            + "f"
                    })
                    .collect();
                let cases = (0..5)
                    .map(|group| {
                        format!(
                            "WHEN {group} THEN (SELECT max(v) || 'f' FROM m WHERE j % 5 = {group})"
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(" ");
                execute(
                    &mut db,
                    seed,
                    &format!(
                        "CHANGE TABLE m UPDATE v = CASE j % 5 {cases} END WHERE {condition}{sync}"
                    ),
                );
                for row in &mut model {
                    if p.holds(kind, row) {
                        row.v = maxima[(row.j % 5) as usize].clone();
                    }
                }
            }
            8 => {
                let mut found: Vec<_> = model
                    .iter()
                    .filter(|row| p.holds(kind, row))
                    .cloned()
                    .collect();
                execute(
                    &mut db,
                    seed,
                    &format!("INSERT INTO m SELECT k, j + 100000, v, w FROM m WHERE {condition}"),
                );
                for row in &mut found {
                    row.j += 100000;
                }
                model.extend(found);
            }
            _ => execute(&mut db, seed, "OPTIMIZE TABLE m FINAL"),
        }
        assert_rows(
            &mut db,
            seed,
            "SELECT k, j, v, w FROM m ORDER BY k, j, v, w",
            ordered(kind, &model).iter().map(Record::values).collect(),
        );
        assert_rows(
            &mut db,
            seed,
            "SELECT count() FROM m",
            vec![vec![Value::UInt64(model.len() as u64)]],
        );
        let q = predicate(&mut random, kind, 1);
        let count = model.iter().filter(|row| q.holds(kind, row)).count();
        assert_rows(
            &mut db,
            seed,
            &format!("SELECT count() FROM m WHERE {}", q.sql("m")),
            vec![vec![Value::UInt64(count as u64)]],
        );
        if disk && step % 7 == 6 {
            drop(db);
            db = Connection::open(path.as_ref().unwrap()).unwrap();
            assert_rows(
                &mut db,
                seed,
                "SELECT k, j, v, w FROM m ORDER BY k, j, v, w",
                ordered(kind, &model).iter().map(Record::values).collect(),
            );
        }
    }
    execute(&mut db, seed, "OPTIMIZE TABLE m FINAL");
    assert_rows(
        &mut db,
        seed,
        "SELECT k, j, v, w FROM m ORDER BY k, j, v, w",
        ordered(kind, &model).iter().map(Record::values).collect(),
    );
    drop(db);
    if let Some(path) = &path {
        let _ = std::fs::remove_dir_all(path);
    }
}
