/*! Concurrent readers verify each engine against a Rust write log while inserts, mutations, merges and DDL run. */

use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use coordinator::ErrorCode;
use coordinator_engine::Engine;
use coordinator_types::{Error, QueryResult, Value};

const TOTAL: i128 = 10 * 1000;

const ACCOUNTS: i64 = 10;

const BALANCE: i64 = 1000;

const SIDE_ROWS: i128 = 3;

enum Changes {
    ByMutation,

    ByAlter,
}

struct Family {
    name: &'static str,

    rows: &'static str,

    accounts: &'static str,

    changes: Changes,
}

const FAMILIES: [Family; 2] = [
    Family {
        name: "ColumnStore",
        rows: "m",
        accounts: "acct_mc",
        changes: Changes::ByMutation,
    },
    Family {
        name: "MemoryStore",
        rows: "mem",
        accounts: "acct_mem",
        changes: Changes::ByAlter,
    },
];

impl Family {
    fn delete(&self, seq: i64) -> String {
        let Family { rows, changes, .. } = self;
        match changes {
            Changes::ByMutation => format!("DELETE FROM {rows} WHERE seq = {seq}"),
            Changes::ByAlter => format!("ALTER TABLE {rows} DELETE WHERE seq = {seq}"),
        }
    }

    fn transfer(&self, from: i64, to: i64, amount: i64) -> String {
        let Family {
            accounts, changes, ..
        } = self;
        let balance = format!(
            "balance + CASE id WHEN {from} THEN -{amount} WHEN {to} THEN {amount} ELSE 0 END"
        );
        let which = format!("id IN ({from}, {to})");
        match changes {
            Changes::ByMutation => format!(
                "ALTER TABLE {accounts} UPDATE balance = {balance} WHERE {which} SETTINGS wait_for_mutations = 2"
            ),
            Changes::ByAlter => {
                format!("ALTER TABLE {accounts} UPDATE balance = {balance} WHERE {which}")
            }
        }
    }
}

fn duration() -> Duration {
    let seconds = std::env::var("COORDINATOR_STRESS_SECONDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(3);
    Duration::from_secs(seconds)
}

struct Dir(PathBuf);

impl Dir {
    fn new(tag: &str) -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "coordinator_stress_{tag}_{}_{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        Dir(path)
    }

    fn open(&self) -> Box<dyn Engine> {
        coordinator_engine::open(&self.0).expect("open on disk")
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Default)]
struct Progress {
    committed: AtomicI64,

    started: AtomicI64,
}

struct Shared {
    stop: AtomicBool,

    progress: [Progress; 2],

    side: AtomicU64,

    aux_rows: AtomicI64,

    failures: Mutex<Vec<String>>,

    reads: AtomicU64,
}

const MAX_FAILURES: usize = 20;

impl Shared {
    fn new() -> Shared {
        Shared {
            stop: AtomicBool::new(false),
            progress: Default::default(),
            side: AtomicU64::new(0),
            aux_rows: AtomicI64::new(0),
            failures: Mutex::new(Vec::new()),
            reads: AtomicU64::new(0),
        }
    }

    fn note(&self, what: String) {
        let mut failures = self.failures.lock().unwrap_or_else(|e| e.into_inner());
        if failures.len() < MAX_FAILURES {
            failures.push(what);
        }
    }

    fn fail(&self, what: String) {
        self.note(what);
        self.stop.store(true, Ordering::SeqCst);
    }

    fn stopped(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }
}

fn int(value: &Value) -> Option<i128> {
    match value {
        Value::Null => None,
        Value::Int64(n) => Some(i128::from(*n)),
        Value::UInt64(n) => Some(i128::from(*n)),
        other => panic!("not a number: {other:?}"),
    }
}

fn row(result: &QueryResult) -> Vec<Option<i128>> {
    assert_eq!(result.rows.len(), 1, "one row");
    result.rows[0].iter().map(int).collect()
}

fn deletes(seq: i64) -> bool {
    seq % 10 == 0
}

fn steps_that_deleted(seq: i128) -> i128 {
    seq.max(0) / 10
}

fn check_rows(family: &Family, count: Option<i128>, max: Option<i128>) -> Result<i128, String> {
    let table = family.rows;
    let (Some(count), Some(max)) = (count, max) else {
        return Err(format!("{table}: count {count:?}, max(seq) {max:?}"));
    };
    let (done, undone) = (
        max + 1 - steps_that_deleted(max),
        max + 1 - steps_that_deleted(max - 1),
    );
    if count != done && count != undone {
        return Err(format!(
            "{table}: {count} rows with max(seq) {max}, not {done} or {undone}"
        ));
    }
    Ok(max)
}

fn check_filtered(family: &Family, filtered: Option<i128>, max: i128) -> Result<(), String> {
    let want = (max + 7) / 10;
    if filtered != Some(want) {
        return Err(format!(
            "{}: {filtered:?} rows of v3 with max(seq) {max}, not {want}",
            family.rows
        ));
    }
    Ok(())
}

fn check_sum(family: &Family, sum: Option<i128>) -> Result<(), String> {
    if sum != Some(TOTAL) {
        return Err(format!(
            "sum(balance) of {} is {sum:?}, not {TOTAL}",
            family.accounts
        ));
    }
    Ok(())
}

fn snapshot(family: &Family) -> String {
    let Family { rows, accounts, .. } = family;
    format!(
        "SELECT (SELECT count() FROM {rows}), (SELECT max(seq) FROM {rows}), \
         (SELECT count() FROM {rows} WHERE v = 'v3'), (SELECT sum(balance) FROM {accounts})"
    )
}

fn check_snapshot(family: &Family, values: &[Option<i128>]) -> Result<i128, String> {
    let [count, max, filtered, sum] = values else {
        return Err(format!("{} columns", values.len()));
    };
    let max = check_rows(family, *count, *max)?;
    check_filtered(family, *filtered, max)?;
    check_sum(family, *sum)?;
    Ok(max)
}

fn setup(dir: &Dir) -> [Box<dyn Engine>; 2] {
    let mut db = dir.open();
    let mut statements = vec![
        "CREATE TABLE m(seq Int64, v String) ENGINE = ColumnStore ORDER BY seq SETTINGS index_step = 64".to_string(),
        "CREATE TABLE mem(seq Int64, v String) ENGINE = MemoryStore".to_string(),
        "CREATE TABLE acct_mc(id Int64, balance Int64) ENGINE = ColumnStore ORDER BY id".to_string(),
        "CREATE TABLE acct_mem(id Int64, balance Int64) ENGINE = MemoryStore".to_string(),
        "CREATE DATABASE aux".to_string(),
        "CREATE TABLE aux.c(n Int64) ENGINE = MemoryStore".to_string(),
    ];
    for family in &FAMILIES {
        statements.push(format!("INSERT INTO {} VALUES (0, 'v0')", family.rows));
        let values: Vec<String> = (0..ACCOUNTS)
            .map(|id| format!("({id}, {BALANCE})"))
            .collect();
        statements.push(format!(
            "INSERT INTO {} VALUES {}",
            family.accounts,
            values.join(", ")
        ));
    }
    for sql in statements {
        db.execute(&sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let mut aux = dir.open();
    aux.execute("USE aux").expect("aux current database");
    [db, aux]
}

fn write(
    db: &mut Box<dyn Engine>,
    shared: &Shared,
    family: &Family,
    _until: Instant,
    sql: &str,
) -> bool {
    if shared.stopped() {
        return false;
    }
    match db.execute(sql) {
        Ok(()) => true,
        Err(error) => {
            shared.fail(format!("{} writer: {sql}: {error}", family.name));
            false
        }
    }
}

struct Log {
    last: i64,

    gone: Vec<i64>,

    balances: Vec<i64>,
}

fn writer(which: usize, dir: &Dir, shared: &Shared, until: Instant) -> Log {
    let family = &FAMILIES[which];
    let progress = &shared.progress[which];
    let Family { rows, accounts, .. } = family;
    let mut db = dir.open();
    let mut aux_db = (which == 0).then(|| {
        let mut db = dir.open();
        db.execute("USE aux").expect("USE aux");
        db
    });
    let mut log = Log {
        last: 0,
        gone: Vec::new(),
        balances: vec![BALANCE; ACCOUNTS as usize],
    };
    let write = |db: &mut Box<dyn Engine>, sql: &str| write(db, shared, family, until, sql);
    while Instant::now() < until && !shared.stopped() {
        let seq = log.last + 1;
        progress.started.store(seq, Ordering::SeqCst);
        if !write(
            &mut db,
            &format!("INSERT INTO {rows} VALUES ({seq}, 'v{}')", seq % 10),
        ) {
            break;
        }
        log.last = seq;
        progress.committed.store(seq, Ordering::SeqCst);
        if deletes(seq) {
            let gone = seq - 5;
            if !write(&mut db, &family.delete(gone)) {
                break;
            }
            log.gone.push(gone);
        }

        let (from, to) = (seq % ACCOUNTS, (seq * 7 + 3) % ACCOUNTS);
        let amount = seq % 13 + 1;
        if !write(&mut db, &family.transfer(from, to, amount)) {
            break;
        }
        log.balances[from as usize] -= amount;
        log.balances[to as usize] += amount;
        let mut chores: Vec<String> = Vec::new();
        if let Some(aux_db) = &mut aux_db {
            let aux_row = shared.aux_rows.load(Ordering::SeqCst);
            if !write(aux_db, &format!("INSERT INTO c VALUES ({aux_row})")) {
                break;
            }
            shared.aux_rows.store(aux_row + 1, Ordering::SeqCst);
            if seq % 5 == 0 {
                let side = shared.side.load(Ordering::SeqCst) + 1;
                let engine = ["ColumnStore ORDER BY x", "MemoryStore"][(side % 2) as usize];
                chores.push(format!(
                    "CREATE TABLE side_{side} ENGINE = {engine} AS SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3"
                ));
                if side > 1 {
                    chores.push(format!("DROP TABLE side_{}", side - 1));
                }
            }
        }
        if seq % 6 == 0 {
            let final_ = if seq % 18 == 0 { " FINAL" } else { "" };
            chores.push(format!("OPTIMIZE TABLE {rows}{final_}"));
            chores.push(format!("OPTIMIZE TABLE {accounts}{final_}"));
        }
        for chore in chores {
            if !write(&mut db, &chore) {
                return log;
            }
            if chore.starts_with("CREATE TABLE side_") {
                shared.side.fetch_add(1, Ordering::SeqCst);
            }
        }
    }
    log
}

fn read(
    db: &mut Box<dyn Engine>,
    shared: &Shared,
    sql: &str,
) -> Option<Result<QueryResult, Error>> {
    (!shared.stopped()).then(|| db.query(sql))
}

fn check_family(
    db: &mut Box<dyn Engine>,
    shared: &Shared,
    which: usize,
    n: u64,
    seen_max: &mut i128,
) -> Result<bool, String> {
    let family = &FAMILIES[which];
    let Family { rows, accounts, .. } = family;
    let progress = &shared.progress[which];
    let floor = i128::from(progress.committed.load(Ordering::SeqCst));
    let mut read = |sql: &str| match read(db, shared, sql) {
        None => Ok(None),
        Some(Ok(result)) => Ok(Some(result)),
        Some(Err(e)) => Err(format!("{sql}: {e}")),
    };
    let max = if n.is_multiple_of(5) {
        let once = snapshot(family);
        let Some(result) = read(&format!("{once} UNION ALL {once}"))? else {
            return Ok(false);
        };
        let [first, second] = &result.rows[..] else {
            return Err(format!("{once} twice: {} rows", result.rows.len()));
        };
        if first != second {
            return Err(format!(
                "{}: one statement read {first:?} then {second:?}",
                family.name
            ));
        }
        check_snapshot(family, &first.iter().map(int).collect::<Vec<_>>())?
    } else if n.is_multiple_of(2) {
        let Some(result) = read(&format!("SELECT count(), max(seq) FROM {rows}"))? else {
            return Ok(false);
        };
        let values = row(&result);
        let max = check_rows(family, values[0], values[1])?;
        let Some(result) = read(&format!("SELECT count(), sum(balance) FROM {accounts}"))? else {
            return Ok(false);
        };
        let values = row(&result);
        if values[0] != Some(i128::from(ACCOUNTS)) {
            return Err(format!("{accounts}: {:?} rows, not {ACCOUNTS}", values[0]));
        }
        check_sum(family, values[1])?;
        max
    } else {
        let Some(result) = read(&snapshot(family))? else {
            return Ok(false);
        };
        check_snapshot(family, &row(&result))?
    };
    let ceiling = i128::from(progress.started.load(Ordering::SeqCst));
    if max < floor {
        return Err(format!(
            "{rows}: max(seq) {max} misses seq {floor}, written before the read began"
        ));
    }
    if max > ceiling {
        return Err(format!(
            "{rows}: max(seq) {max} is past {ceiling}, the newest the writer began"
        ));
    }
    if max < *seen_max {
        return Err(format!(
            "{rows}: max(seq) went back from {seen_max} to {max}"
        ));
    }
    *seen_max = max;
    Ok(true)
}

fn reader(id: usize, dir: &Dir, shared: &Shared) {
    let fail = |what: String| shared.fail(format!("reader {id}: {what}"));
    let mut db = dir.open();
    let mut seen_max = [0i128; 2];
    let mut seen_aux = 0i128;
    let mut n = 0u64;
    while !shared.stopped() {
        n += 1;
        if id == 1 && n.is_multiple_of(50) {
            db = dir.open();
        }
        for (which, seen) in seen_max.iter_mut().enumerate() {
            match check_family(&mut db, shared, which, n, seen) {
                Ok(true) => {}
                Ok(false) => return,
                Err(e) => return fail(e),
            }
        }
        if n.is_multiple_of(3) {
            let newest = shared.side.load(Ordering::SeqCst);
            for side in [newest, newest.saturating_sub(1)] {
                if side == 0 {
                    continue;
                }
                let sql = format!("SELECT count() FROM side_{side}");
                match read(&mut db, shared, &sql) {
                    None => return,
                    Some(Ok(result)) if row(&result) == [Some(SIDE_ROWS)] => {}
                    Some(Ok(result)) => return fail(format!("{sql}: {:?}", result.rows)),
                    Some(Err(e)) if e.error_code() == ErrorCode::UnknownTable => {}
                    Some(Err(e)) => return fail(format!("{sql}: {e}")),
                }
            }
        }
        if id == 0 {
            let floor = i128::from(shared.aux_rows.load(Ordering::SeqCst));
            let sql = "SELECT count(), max(n) FROM aux.c";
            match read(&mut db, shared, sql) {
                None => return,
                Some(Ok(result)) => {
                    let values = row(&result);
                    let count = values[0].unwrap_or(0);
                    if count < floor
                        || count < seen_aux
                        || (count > 0 && values[1] != Some(count - 1))
                    {
                        return fail(format!(
                            "{sql}: {values:?} (at least {floor}, seen {seen_aux})"
                        ));
                    }
                    seen_aux = count;
                }
                Some(Err(e)) => return fail(format!("{sql}: {e}")),
            }
        }
        shared.reads.fetch_add(1, Ordering::Relaxed);
    }
}

fn column(result: &QueryResult) -> Vec<i64> {
    result
        .rows
        .iter()
        .map(|row| int(&row[0]).expect("not NULL") as i64)
        .collect()
}

fn run(readers: usize) {
    let dir = Dir::new("native");
    let keep = setup(&dir);
    let shared = Shared::new();
    let until = Instant::now() + duration();
    let logs: Vec<Log> = std::thread::scope(|scope| {
        let writers: Vec<_> = (0..FAMILIES.len())
            .map(|which| {
                let (dir, shared) = (&dir, &shared);
                scope.spawn(move || writer(which, dir, shared, until))
            })
            .collect();
        for id in 0..readers {
            let (dir, shared) = (&dir, &shared);
            scope.spawn(move || reader(id, dir, shared));
        }
        let ended: Vec<_> = writers.into_iter().map(|writer| writer.join()).collect();
        shared.stop.store(true, Ordering::SeqCst);
        ended
            .into_iter()
            .map(|result| result.expect("writer"))
            .collect()
    });
    let failures = shared
        .failures
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    assert!(
        failures.is_empty(),
        "{} failures: {failures:#?}",
        failures.len()
    );
    assert!(shared.reads.load(Ordering::Relaxed) > 0, "no read finished");
    let mut db = dir.open();
    for (family, log) in FAMILIES.iter().zip(&logs) {
        let Family {
            name,
            rows,
            accounts,
            ..
        } = family;
        assert!(log.last > 0, "the {name} writer wrote nothing");
        let want: Vec<i64> = (0..=log.last)
            .filter(|seq| log.gone.binary_search(seq).is_err())
            .collect();
        assert_eq!(
            column(
                &db.query(&format!("SELECT seq FROM {rows} ORDER BY seq"))
                    .expect("rows")
            ),
            want,
            "{rows}"
        );
        let values = row(&db.query(&snapshot(family)).expect("final snapshot"));
        assert_eq!(check_snapshot(family, &values), Ok(i128::from(log.last)));
        let balances = db
            .query(&format!("SELECT balance FROM {accounts} ORDER BY id"))
            .expect("balances");
        assert_eq!(column(&balances), log.balances, "{accounts}");
    }
    let aux = row(&db.query("SELECT count() FROM aux.c").expect("aux rows"));
    assert_eq!(
        aux,
        [Some(i128::from(shared.aux_rows.load(Ordering::SeqCst)))]
    );
    let steps: Vec<String> = FAMILIES
        .iter()
        .zip(&logs)
        .map(|(family, log)| format!("{} {}", family.name, log.last))
        .collect();
    eprintln!(
        "steps: {}; {} checked reads by {readers} readers",
        steps.join(", "),
        shared.reads.load(Ordering::Relaxed)
    );
    drop(keep);
}

#[test]
fn readers_see_complete_published_versions_while_both_engines_write() {
    run(4);
}

#[test]
fn ddl_and_reopened_readers_share_the_catalog_under_load() {
    run(8);
}
