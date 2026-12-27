/*! System metadata equals an independent object model after random table, view, column and row changes. */

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use coordinator::{Connection, ErrorCode};
use coordinator_types::{TextStyle, write_text};

fn run(db: &mut Connection, sql: &[&str]) {
    for statement in sql {
        db.execute(statement)
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
}

fn rows(db: &mut Connection, sql: &str) -> Vec<String> {
    let result = db.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    result
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .zip(&result.types)
                .map(|(value, ty)| {
                    let mut out = Vec::new();
                    write_text(ty, value, TextStyle::Escaped, &mut out);
                    String::from_utf8_lossy(&out).into_owned()
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "coordinator-system-tables-{}-{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        Dir(path)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn path_text(dir: &Path) -> String {
    if let Ok(canon) = std::fs::canonicalize(dir) {
        return format!("{}/", canon.to_string_lossy());
    }
    // Virtual paths inside `<db>-head.cdb` / `<db>-data-N.cdb` do not exist as OS directories: canonicalize the
    // existing database root ancestor and append the remaining virtual components.
    let mut tail = Vec::new();
    let mut cur = dir;
    while !cur.exists() {
        tail.push(cur.file_name().expect("path component").to_os_string());
        cur = cur.parent().expect("existing ancestor");
    }
    let mut full = std::fs::canonicalize(cur).expect("existing directory");
    for comp in tail.into_iter().rev() {
        full.push(comp);
    }
    format!("{}/", full.to_string_lossy())
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        ((self.0 >> 33) % n as u64) as usize
    }
}

#[derive(Clone)]
struct Object {
    engine: &'static str,

    columns: Vec<(String, String)>,

    parts: Vec<u64>,
}

type Model = BTreeMap<(String, String), Object>;

const TYPES: &[&str] = &[
    "Int64",
    "String",
    "Nullable(Int32)",
    "Float64",
    "Array(UInt8)",
];

const ENGINES: &[&str] = &["MemoryStore", "ColumnStore"];

fn sql_name(database: &str, name: &str) -> String {
    match database {
        "" => name.to_string(),
        _ => format!("{database}.{name}"),
    }
}

fn step(db: &mut Connection, model: &mut Model, rng: &mut Rng, next: &mut usize) {
    let databases = ["default", "aux", ""];
    let database = databases[rng.below(databases.len())].to_string();
    *next += 1;
    match rng.below(10) {
        0..=3 => {
            let engine = if database.is_empty() {
                "MemoryStore"
            } else {
                ENGINES[rng.below(ENGINES.len())]
            };
            let name = format!("t{next}");

            let mut columns = vec![("c0".to_string(), "Int64".to_string())];
            for i in 1..=rng.below(4) {
                columns.push((format!("c{i}"), TYPES[rng.below(TYPES.len())].to_string()));
            }
            let list = columns
                .iter()
                .map(|(n, t)| format!("{n} {t}"))
                .collect::<Vec<_>>()
                .join(", ");
            let clause = match engine {
                "ColumnStore" => " ENGINE = ColumnStore ORDER BY c0".to_string(),
                other => format!(" ENGINE = {other}"),
            };
            let sql = match database.as_str() {
                "" => format!("CREATE TEMPORARY TABLE {name}({list}){clause}"),
                _ => format!("CREATE TABLE {database}.{name}({list}){clause}"),
            };
            run(db, &[&sql]);
            model.insert(
                (database, name),
                Object {
                    engine,
                    columns,
                    parts: Vec::new(),
                },
            );
        }
        4 => {
            if database.is_empty() {
                return;
            }
            let name = format!("v{next}");
            let sql = match database.as_str() {
                "" => unreachable!("temporary view was skipped"),
                _ => format!("CREATE VIEW {database}.{name} AS SELECT 1 AS one, 'x' AS s"),
            };
            run(db, &[&sql]);
            let columns = vec![
                ("one".to_string(), "UInt8".to_string()),
                ("s".to_string(), "String".to_string()),
            ];
            model.insert(
                (database, name),
                Object {
                    engine: "View",
                    columns,
                    parts: Vec::new(),
                },
            );
        }
        5 => {
            let Some(key) = pick(model, rng, |_| true) else {
                return;
            };
            let object = model.remove(&key).expect("picked");
            let kind = if object.engine == "View" {
                "VIEW"
            } else {
                "TABLE"
            };
            let sql = if key.0.is_empty() {
                format!("DROP TEMPORARY TABLE {}", key.1)
            } else {
                format!("DROP {kind} {}.{}", key.0, key.1)
            };
            run(db, &[&sql]);
        }
        6 => {
            let Some(key) = pick(model, rng, |o| o.engine != "View") else {
                return;
            };
            let column = format!("a{next}");
            run(
                db,
                &[&format!(
                    "ALTER TABLE {} ADD COLUMN {column} Int64 NULL",
                    sql_name(&key.0, &key.1)
                )],
            );
            model
                .get_mut(&key)
                .expect("picked")
                .columns
                .push((column, "Nullable(Int64)".to_string()));
        }
        _ => {
            let Some(key) = pick(model, rng, |o| o.engine != "View") else {
                return;
            };
            let count = 1 + rng.below(3);
            let values = (0..count)
                .map(|i| format!("({})", *next * 10 + i))
                .collect::<Vec<_>>()
                .join(", ");
            run(
                db,
                &[&format!(
                    "INSERT INTO {}(c0) VALUES {values}",
                    sql_name(&key.0, &key.1)
                )],
            );
            let object = model.get_mut(&key).expect("picked");
            if object.engine == "ColumnStore" {
                object.parts.push(count as u64);
            }
        }
    }
}

fn pick(model: &Model, rng: &mut Rng, keep: impl Fn(&Object) -> bool) -> Option<(String, String)> {
    let keys: Vec<_> = model
        .iter()
        .filter(|(_, o)| keep(o))
        .map(|(k, _)| k.clone())
        .collect();
    (!keys.is_empty()).then(|| keys[rng.below(keys.len())].clone())
}

#[track_caller]
fn assert_matches(db: &mut Connection, model: &Model, step: usize) {
    assert_eq!(
        rows(
            db,
            "SELECT object_name FROM system.database_catalog ORDER BY object_name"
        ),
        ["aux", "default", "system"],
        "step {step}"
    );
    let tables: Vec<String> = model
        .iter()
        .map(|((database, name), o)| {
            format!(
                "{database}|{name}|{}|{}",
                o.engine,
                u8::from(database.is_empty())
            )
        })
        .collect();
    assert_eq!(
        rows(
            db,
            "SELECT database_name, object_name, engine_name, is_session_scoped FROM system.table_catalog WHERE database_name != 'system' ORDER BY database_name, object_name"
        ),
        tables,
        "step {step}"
    );
    let columns: Vec<String> = model
        .iter()
        .flat_map(|((database, name), o)| {
            o.columns
                .iter()
                .enumerate()
                .map(move |(i, (column, ty))| format!("{database}|{name}|{column}|{ty}|{}", i + 1))
        })
        .collect();
    assert_eq!(
        rows(
            db,
            "SELECT database_name, table_name, column_name, data_type, ordinal FROM system.column_catalog \
             WHERE database_name != 'system' ORDER BY database_name, table_name, ordinal"
        ),
        columns,
        "step {step}"
    );

    let parts: Vec<String> = model
        .iter()
        .filter(|(_, o)| !o.parts.is_empty())
        .map(|((database, name), o)| {
            format!(
                "{database}|{name}|{}|{}",
                o.parts.len(),
                o.parts.iter().sum::<u64>()
            )
        })
        .collect();
    assert_eq!(
        rows(
            db,
            "SELECT database_name, table_name, count(), sum(row_count) FROM system.data_parts \
             WHERE is_active GROUP BY database_name, table_name ORDER BY database_name, table_name"
        ),
        parts,
        "step {step}"
    );
}

#[track_caller]
fn assert_filters_keep_the_rows(db: &mut Connection, database: &str, table: &str) {
    let (d, t) = (format!("'{database}'"), format!("'{table}'"));
    for (system, columns, key) in [
        (
            "table_catalog",
            "database_name, object_name, engine_name, row_count, create_statement",
            "object_name",
        ),
        (
            "column_catalog",
            "database_name, table_name, column_name, data_type, ordinal, default_clause_kind, compressed_bytes",
            "table_name",
        ),
        (
            "data_parts",
            "database_name, table_name, data_part_name, row_count, storage_bytes, mark_count, compressed_bytes",
            "table_name",
        ),
    ] {
        let named = format!(
            "SELECT {columns} FROM system.{system} WHERE database_name = {d} AND {key} IN ({t}, 'none')"
        );
        let unnamed = format!(
            "SELECT {columns} FROM system.{system} WHERE concat(database_name, '') = {d} AND concat({key}, '') IN ({t}, 'none')"
        );

        assert_eq!(rows(db, &named), rows(db, &unnamed), "{named}");
    }
    let named = format!(
        "SELECT object_name, engine_name, data_directory FROM system.database_catalog WHERE object_name = {d}"
    );
    let unnamed = format!(
        "SELECT object_name, engine_name, data_directory FROM system.database_catalog WHERE concat(object_name, '') = {d}"
    );
    assert_eq!(rows(db, &named), rows(db, &unnamed), "{named}");
}

#[test]
fn rows_follow_random_ddl_over_every_database() {
    let mut db = Connection::open_in_memory().expect("open");

    run(&mut db, &["CREATE DATABASE aux", "SYSTEM STOP MERGES"]);
    let (mut model, mut rng, mut next) = (Model::new(), Rng(0x5eed), 0);
    for n in 0..300 {
        step(&mut db, &mut model, &mut rng, &mut next);
        assert_matches(&mut db, &model, n);
        if n % 10 == 0
            && let Some((database, name)) = pick(&model, &mut rng, |_| true)
        {
            assert_filters_keep_the_rows(&mut db, &database, &name);
        }
    }
    assert!(
        model.len() > 20,
        "the sequence leaves objects to compare: {}",
        model.len()
    );
    assert!(
        model.values().any(|o| o.parts.len() > 1),
        "the sequence leaves parts to compare"
    );
}

#[test]
fn a_columnstore_table_shows_its_text_and_sizes() {
    let mut db = Connection::open_in_memory().expect("open");
    run(
        &mut db,
        &[
            "CREATE TABLE mt(k Int64, v String DEFAULT 'x', w Nullable(Float64)) ENGINE = ColumnStore \
         ORDER BY (k, v) PRIMARY KEY k SETTINGS part_limit = 10",
            "SYSTEM STOP MERGES mt",
            "INSERT INTO mt(k, w) VALUES (1, 0.5), (2, NULL), (3, 1.5)",
            "INSERT INTO mt VALUES (4, 'd', 2.5)",
        ],
    );

    assert_eq!(
        rows(&mut db, "SHOW CREATE TABLE mt"),
        [
            "CREATE TABLE default.mt\\n(\\n    `k` Int64,\\n    `v` String DEFAULT \\'x\\',\\n    `w` Nullable(Float64)\\n)\\n\
         ENGINE = ColumnStore\\nPRIMARY KEY k\\nORDER BY (k, v)\\nSETTINGS part_limit = 10, index_step = 8192"
        ]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT engine_clause, sort_expression, primary_key_expression FROM system.table_catalog WHERE table_name = 'mt'"
        ),
        [
            "ColumnStore PRIMARY KEY k ORDER BY (k, v) SETTINGS part_limit = 10, index_step = 8192|k, v|k"
        ]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT column_name, used_in_sort_key, used_in_primary_key FROM system.column_catalog WHERE table_name = 'mt' ORDER BY ordinal"
        ),
        ["k|1|1", "v|1|0", "w|0|0"]
    );

    let parts = rows(
        &mut db,
        "SELECT count(), sum(row_count), sum(storage_bytes), sum(mark_count), sum(compressed_bytes), sum(mark_file_bytes) \
         FROM system.data_parts WHERE table_name = 'mt' AND is_active",
    );
    let [count, total_rows, bytes, marks, compressed, marks_bytes] = parts[0]
        .split('|')
        .map(|v| v.parse::<u64>().expect("a number"))
        .collect::<Vec<_>>()[..]
    else {
        panic!("{parts:?}")
    };
    assert_eq!((count, total_rows), (2, 4));
    assert_eq!(
        rows(
            &mut db,
            "SELECT part_count, active_part_count, row_count, storage_bytes, mark_count FROM system.table_catalog WHERE table_name = 'mt'"
        ),
        [format!("{count}|{count}|{total_rows}|{bytes}|{marks}")]
    );

    assert_eq!(
        rows(
            &mut db,
            "SELECT sum(compressed_bytes), sum(mark_file_bytes) FROM system.column_catalog WHERE table_name = 'mt'"
        ),
        [format!("{compressed}|{marks_bytes}")]
    );
    assert!(
        0 < compressed && compressed + marks_bytes < bytes,
        "{parts:?}"
    );

    run(
        &mut db,
        &[
            "CREATE TABLE b(a Int64) ENGINE = MemoryStore",
            "INSERT INTO b VALUES (1)",
        ],
    );
    let memory = rows(
        &mut db,
        "SELECT part_count, row_count, storage_bytes FROM system.table_catalog WHERE table_name = 'b'",
    );
    let cells: Vec<_> = memory[0].split('|').collect();
    assert_eq!(&cells[..2], &["\\N", "1"]);
    assert!(
        cells[2]
            .parse::<u64>()
            .expect("Memory reports its allocated column bytes")
            > 0
    );
}

#[test]
fn uncompressed_sizes_and_on_read_counts_come_from_parts() {
    let mut db = Connection::open_in_memory().expect("open");
    run(
        &mut db,
        &[
            "CREATE TABLE mt(k UInt64, v UInt64) ENGINE = ColumnStore ORDER BY k SETTINGS index_step = 1",
            "SYSTEM STOP MERGES mt",
            "INSERT INTO mt SELECT number, number FROM numbers(10)",
        ],
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT uncompressed_bytes, reference_count FROM system.data_parts WHERE table_name = 'mt'",
        ),
        ["160|1"]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT uncompressed_bytes FROM system.column_catalog WHERE table_name = 'mt' AND column_name = 'k'",
        ),
        ["80"]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT uncompressed_bytes FROM system.table_catalog WHERE table_name = 'mt'",
        ),
        ["160"]
    );
    run(
        &mut db,
        &["ALTER TABLE mt UPDATE v = v + 10 WHERE k = 0 SETTINGS wait_for_mutations = 0"],
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT on_read_data_change_count FROM system.table_catalog WHERE table_name = 'mt'",
        ),
        ["1"]
    );
    run(
        &mut db,
        &[
            "SYSTEM START MERGES mt",
            "ALTER TABLE mt UPDATE v = v WHERE 0 SETTINGS wait_for_mutations = 2",
        ],
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT on_read_data_change_count FROM system.table_catalog WHERE table_name = 'mt'",
        ),
        ["0"]
    );
}

#[test]
fn keys_show_as_written() {
    let mut db = Connection::open_in_memory().expect("open");
    let cases = [
        ("ORDER BY tuple()", "ORDER BY tuple()", "|"),
        ("ORDER BY ()", "ORDER BY tuple()", "|"),
        ("ORDER BY (k)", "ORDER BY (k)", "(k)|(k)"),
        ("ORDER BY ((k))", "ORDER BY (k)", "(k)|(k)"),
        ("ORDER BY (k,)", "ORDER BY tuple(k)", "k|k"),
        ("ORDER BY tuple(k)", "ORDER BY tuple(k)", "k|k"),
        ("ORDER BY tuple(k, v)", "ORDER BY tuple(k, v)", "k, v|k, v"),
        (
            "ORDER BY (k) PRIMARY KEY (k)",
            "PRIMARY KEY (k) ORDER BY (k)",
            "(k)|(k)",
        ),
        ("PRIMARY KEY (k)", "PRIMARY KEY (k) ORDER BY (k)", "(k)|(k)"),
        (
            "PRIMARY KEY (k, v)",
            "PRIMARY KEY (k, v) ORDER BY (k, v)",
            "k, v|k, v",
        ),
        (
            "ORDER BY (k, v) PRIMARY KEY tuple(k)",
            "PRIMARY KEY tuple(k) ORDER BY (k, v)",
            "k, v|k",
        ),
    ];
    for (n, (written, shown, keys)) in cases.iter().enumerate() {
        run(
            &mut db,
            &[&format!(
                "CREATE TABLE t{n}(k Int64, v Int64) ENGINE = ColumnStore {written}"
            )],
        );
        assert_eq!(
            rows(
                &mut db,
                &format!(
                    "SELECT engine_clause, sort_expression, primary_key_expression FROM system.table_catalog WHERE table_name = 't{n}'"
                )
            ),
            [format!(
                "ColumnStore {shown} SETTINGS index_step = 8192|{keys}"
            )],
            "{written}"
        );
        let create = rows(&mut db, &format!("SHOW CREATE TABLE t{n}"));
        let clause = shown
            .replace(" PRIMARY", "\\nPRIMARY")
            .replace(" ORDER", "\\nORDER");
        assert!(
            create[0].contains(&format!("ENGINE = ColumnStore\\n{clause}\\nSETTINGS")),
            "{written}: {create:?}"
        );
    }
}

#[test]
fn a_replaced_part_counts_only_where_reference_counts_it() {
    let dir = Dir::new();
    let mut db = Connection::open(&dir.0).expect("open");
    run(
        &mut db,
        &[
            "CREATE TABLE mt(k Int64) ENGINE = ColumnStore ORDER BY k SETTINGS index_step = 1",
            "SYSTEM STOP MERGES mt",
            "INSERT INTO mt VALUES (1), (2)",
            "INSERT INTO mt VALUES (3)",
            "SYSTEM START MERGES mt",
            "OPTIMIZE TABLE mt FINAL",
        ],
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT data_part_name, is_active FROM system.data_parts WHERE table_name = 'mt' ORDER BY data_part_name"
        ),
        ["all_1_1_0|0", "all_1_2_1|1", "all_2_2_0|0"]
    );
    let marks = rows(
        &mut db,
        "SELECT sum(mark_count) FROM system.data_parts WHERE table_name = 'mt'",
    )
    .remove(0);
    let active = rows(
        &mut db,
        "SELECT sum(row_count), sum(storage_bytes), sum(compressed_bytes), sum(mark_file_bytes) \
         FROM system.data_parts WHERE table_name = 'mt' AND is_active",
    );
    let [total_rows, bytes, compressed, marks_bytes] = active[0].split('|').collect::<Vec<_>>()[..]
    else {
        panic!("{active:?}")
    };
    assert_eq!(total_rows, "3");
    assert_eq!(
        rows(
            &mut db,
            "SELECT part_count, active_part_count, mark_count, row_count, storage_bytes FROM system.table_catalog WHERE table_name = 'mt'"
        ),
        [format!("3|1|{marks}|{total_rows}|{bytes}")]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT compressed_bytes, mark_file_bytes FROM system.column_catalog WHERE table_name = 'mt'"
        ),
        [format!("{compressed}|{marks_bytes}")]
    );
}

#[test]
fn parts_stay_whole_while_background_merges_run() {
    const ROWS: u64 = 8;
    let numbers = |row: &str| {
        row.split('|')
            .map(|v| v.parse::<u64>().expect("a number"))
            .collect::<Vec<_>>()
    };
    let dir = Dir::new();
    let mut db = Connection::open(&dir.0).expect("open on disk");
    run(
        &mut db,
        &["CREATE TABLE t(k Int64) ENGINE = ColumnStore ORDER BY k SETTINGS index_step = 1"],
    );
    for k in 0..ROWS {
        run(&mut db, &[&format!("INSERT INTO t VALUES ({k})")]);
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let parts = rows(
            &mut db,
            "SELECT count(), sum(row_count), min(is_active), max(merge_depth) FROM system.data_parts WHERE table_name = 't' AND is_active",
        );
        let [count, rows_in_parts, active, level] = numbers(&parts[0])[..] else {
            panic!("{parts:?}")
        };
        assert_eq!((rows_in_parts, active), (ROWS, 1), "{parts:?}");
        assert_eq!(rows(&mut db, "SELECT count() FROM t"), [ROWS.to_string()]);
        if count < ROWS {
            assert!(level >= 1, "a merged part is one level up: {parts:?}");
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no background merge published a part in time"
        );
        std::thread::sleep(std::time::Duration::from_millis(2));
    }

    let outdated = rows(
        &mut db,
        "SELECT count(), sum(row_count), max(is_active) FROM system.data_parts WHERE table_name = 't' AND NOT is_active",
    );
    let [count, rows_in_parts, active] = numbers(&outdated[0])[..] else {
        panic!("{outdated:?}")
    };
    assert!(
        count >= 2 && rows_in_parts >= 2,
        "the parts a merge replaced are listed: {outdated:?}"
    );
    assert_eq!(active, 0, "{outdated:?}");
}

#[test]
fn disks_report_the_local_file_system() {
    let dir = Dir::new();
    let mut db = Connection::open(&dir.0).expect("open on disk");
    let listed = rows(
        &mut db,
        "SELECT disk_name, root_path, free_gb, capacity_gb, available_gb, \
         min_free_gb, disk_type, object_store_kind, metadata_store_kind, encrypts_data, \
         read_only, write_once, uses_network, has_failed, cache_directory FROM system.storage_targets",
    );
    assert_eq!(listed.len(), 1);
    let cells: Vec<&str> = listed[0].split('|').collect();
    assert_eq!(cells.len(), 15);
    assert_eq!(cells[0], "default");
    assert_eq!(cells[1], path_text(&dir.0));
    let free = cells[2].parse::<f64>().expect("free space");
    let total = cells[3].parse::<f64>().expect("total space");
    assert!(total > 0.0 && free <= total);
    assert_eq!(cells[4].parse::<f64>().expect("unreserved space"), free);
    assert_eq!(
        &cells[5..],
        ["0", "Local", "None", "None", "0", "0", "0", "0", "0", ""]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT disk_name FROM system.storage_targets WHERE disk_name = 'default'"
        ),
        ["default"]
    );
    assert!(
        rows(
            &mut db,
            "SELECT disk_name FROM system.storage_targets WHERE disk_name = 'missing'"
        )
        .is_empty()
    );
    let definition = rows(&mut db, "SHOW CREATE TABLE system.storage_targets");
    assert_eq!(definition.len(), 1);
    assert!(definition[0].contains("ENGINE = SystemDisks"));
}

#[test]
fn paths_name_the_directories_on_disk() {
    let dir = Dir::new();
    let mut db = Connection::open(&dir.0).expect("open directory");
    run(
        &mut db,
        &[
            "CREATE DATABASE aux",
            "CREATE TABLE aux.t(k Int64) ENGINE = ColumnStore ORDER BY k",
            "INSERT INTO aux.t VALUES (1)",
            "CREATE TEMPORARY TABLE tt(k Int64)",
        ],
    );
    let uuid = rows(
        &mut db,
        "SELECT to_string(uuid) FROM system.table_catalog WHERE database_name = 'aux' AND object_name = 't'",
    )
    .remove(0);
    let id = coordinator_types::parse_uuid(&uuid).expect("valid UUID");
    let rel_data = coordinator_types::table_data_path(id);
    let data = dir.0.join(&rel_data);
    assert!(dir.0.join(coordinator_files::PRIMARY_DB_FILE).is_file());
    {
        use coordinator_files::{DatabaseDir, FileStore};
        let store = DatabaseDir::open(&dir.0).unwrap();
        assert!(store.is_dir(&rel_data).unwrap());
        assert!(store.exists("metadata/aux.sql").unwrap());
        assert!(store.exists("metadata/aux/t.sql").unwrap());
    }
    assert_eq!(
        rows(
            &mut db,
            "SELECT data_directories FROM system.table_catalog WHERE database_name = 'aux' AND object_name = 't'"
        ),
        [format!("['{}']", path_text(&data))]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT part_directory FROM system.data_parts WHERE database_name = 'aux' AND table_name = 't' AND is_active"
        ),
        [path_text(&data.join("all_1_1_0"))]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT data_directories FROM system.table_catalog WHERE is_session_scoped"
        ),
        ["[]"]
    );
}

/**
 * Each block starts with the previous and current table names. Its rows pin the
 * previous name, current name, SQL type and optional alias expression in schema order.
 */
#[test]
fn system_catalog_matches_its_sql_contract() {
    let mut db = Connection::open_in_memory().expect("open");
    run(
        &mut db,
        &[
            "CREATE TABLE example (k UInt64) ENGINE = ColumnStore ORDER BY k",
            "INSERT INTO example VALUES (1)",
        ],
    );
    for schema in include_str!("golden/system_catalog.schema")
        .trim_end()
        .split("\n\n")
    {
        let mut lines = schema.lines();
        let (previous, table) = lines.next().unwrap().split_once('\t').unwrap();
        if previous != table {
            let sql = format!("SELECT * FROM system.{previous}");
            assert_eq!(
                db.query(&sql).expect_err(&sql).error_code(),
                ErrorCode::UnknownTable
            );
        }
        let describe = db.query(&format!("DESCRIBE system.{table}")).unwrap();
        let columns: Vec<_> = lines.collect();
        assert_eq!(describe.rows.len(), columns.len(), "{table}");
        let mut visible = Vec::new();
        for (column, row) in columns.iter().zip(&describe.rows) {
            let mut fields = column.split('\t');
            let previous = fields.next().unwrap();
            let name = fields.next().unwrap();
            let ty = fields.next().unwrap();
            let alias = fields.next();
            assert_eq!(row[0], coordinator::Value::string(name), "{table}");
            assert_eq!(row[1], coordinator::Value::string(ty), "{table}.{name}");
            let kind = if alias.is_some() { "ALIAS" } else { "" };
            assert_eq!(row[2], coordinator::Value::string(kind), "{table}.{name}");
            assert_eq!(
                row[3],
                coordinator::Value::string(alias.unwrap_or("")),
                "{table}.{name}"
            );
            if let Some(expression) = alias {
                let sql = format!("SELECT `{name}`, {expression} FROM system.{table}");
                let result = db.query(&sql).expect(&sql);
                assert!(!result.rows.is_empty(), "{sql}");
                for row in result.rows {
                    assert_eq!(row[0], row[1], "{sql}");
                }
            } else {
                visible.push(name);
            }
            if previous != name {
                let sql = format!("SELECT `{previous}` FROM system.{table} LIMIT 0");
                assert_eq!(
                    db.query(&sql).expect_err(&sql).error_code(),
                    ErrorCode::UnknownColumn
                );
            }
        }
        let sql = format!("SELECT * FROM system.{table} LIMIT 0");
        assert_eq!(db.query(&sql).expect(&sql).columns, visible, "{table}");
        let sql = format!("DROP TABLE system.{table}");
        assert_eq!(
            db.execute(&sql).expect_err(&sql).error_code(),
            ErrorCode::ReadOnly
        );
    }
}

#[test]
fn builtin_system_tables_refuse_writes() {
    let mut db = Connection::open_in_memory().expect("open");
    for sql in [
        "INSERT INTO system.table_catalog(object_name) VALUES ('x')",
        "INSERT INTO system.storage_targets(disk_name) VALUES ('x')",
        "INSERT INTO system.errors(error_name) VALUES ('x')",
        "INSERT INTO system.backups(id) VALUES ('x')",
        "ALTER TABLE system.data_parts UPDATE row_count = 0 WHERE 1",
        "ALTER TABLE system.column_catalog DELETE WHERE 1",
        "ALTER TABLE system.database_catalog ADD COLUMN q UInt8",
        "OPTIMIZE TABLE system.data_parts",
        "DROP TABLE system.table_catalog",
    ] {
        let error = db.execute(sql).expect_err(sql);
        assert_eq!(error.error_code(), ErrorCode::ReadOnly, "{sql}: {error}");
    }
    run(
        &mut db,
        &[
            "SYSTEM STOP MERGES system.data_parts",
            "SYSTEM START MERGES system.data_parts",
            "CREATE TABLE IF NOT EXISTS system.data_parts(a Int64)",
            "CREATE VIEW IF NOT EXISTS system.table_catalog AS SELECT 1",
        ],
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT object_name FROM system.table_catalog WHERE database_name = 'system' ORDER BY object_name"
        ),
        [
            "async_inserts",
            "backups",
            "client_connections",
            "column_catalog",
            "data_formats",
            "data_parts",
            "database_catalog",
            "distributed_transactions",
            "errors",
            "grants",
            "materialized_view_refreshes",
            "metastore",
            "nodes",
            "placement_policies",
            "procedures",
            "quota_usage",
            "quotas",
            "replication_status",
            "role_grants",
            "roles",
            "row_policies",
            "running_queries",
            "sequences",
            "settings_profiles",
            "source_functions",
            "sql_functions",
            "storage_cache",
            "storage_connections",
            "storage_targets",
            "table_catalog",
            "table_changes",
            "transactions",
            "triggers",
            "users",
        ]
    );
}

#[test]
fn errors_report_failures_schema_and_optional_zero_rows() {
    let mut db = Connection::open_in_memory().expect("open");
    let before = rows(
        &mut db,
        "SELECT sum(occurrences) FROM system.errors WHERE error_name = 'UNKNOWN_TABLE' AND is_remote_error = 0",
    )[0]
    .parse::<u64>()
    .expect("counter");
    let error = db
        .query("SELECT * FROM system_errors_integration_missing")
        .expect_err("missing table");
    assert_eq!(error.error_code(), ErrorCode::UnknownTable);
    let recorded = rows(
        &mut db,
        "SELECT error_code, occurrences, to_unix_timestamp(last_seen_at), is_remote_error FROM system.errors \
         WHERE error_name = 'UNKNOWN_TABLE' AND is_remote_error = 0",
    );
    assert_eq!(recorded.len(), 1);
    let cells: Vec<&str> = recorded[0].split('|').collect();
    assert_eq!(cells[0], "1002");
    assert!(cells[1].parse::<u64>().unwrap() > before);
    assert!(cells[2].parse::<u64>().unwrap() > 0);
    assert_eq!(cells[3], "0");

    let zero_sql = "SELECT count() FROM system.errors WHERE error_name = 'SQL_ERROR'";
    assert_eq!(rows(&mut db, zero_sql), ["0"]);
    assert_eq!(
        rows(
            &mut db,
            "SELECT count(), countIf(is_remote_error) FROM system.errors \
             SETTINGS system_events_show_zero_values = 1",
        ),
        [format!(
            "{}|{}",
            ErrorCode::ALL.len() * 2,
            ErrorCode::ALL.len()
        )]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT count() FROM system.errors WHERE error_name = 'SQL_ERROR' \
             SETTINGS system_events_show_zero_values = 1",
        ),
        ["2"]
    );
    run(&mut db, &["SET system_events_show_zero_values = 1"]);
    assert_eq!(rows(&mut db, zero_sql), ["2"]);
    run(&mut db, &["SET system_events_show_zero_values = 0"]);
    assert_eq!(rows(&mut db, zero_sql), ["0"]);

    assert_eq!(
        rows(
            &mut db,
            "SELECT column_name, data_type FROM system.column_catalog WHERE database_name = 'system' \
             AND table_name = 'errors' ORDER BY ordinal",
        ),
        [
            "error_name|String",
            "error_code|Int32",
            "occurrences|UInt64",
            "last_seen_at|DateTime",
            "last_message|String",
            "last_message_template|String",
            "stack_addresses|Array(UInt64)",
            "is_remote_error|UInt8",
            "query_id|String",
            "stack_symbols|Array(LowCardinality(String))",
            "stack_locations|Array(LowCardinality(String))",
        ]
    );
    let definition = rows(&mut db, "SHOW CREATE TABLE system.errors");
    assert_eq!(definition.len(), 1);
    assert!(definition[0].contains("ENGINE = SystemErrors"));
}

#[test]
fn embedded_connections_are_empty() {
    let mut db = Connection::open_in_memory().expect("open");
    let result = db
        .query("SELECT * FROM system.client_connections")
        .expect("scan");
    assert_eq!(result.columns.len(), 14);
    assert!(result.rows.is_empty());
    assert_eq!(
        rows(
            &mut db,
            "SELECT column_name, data_type FROM system.column_catalog WHERE database_name = 'system' \
             AND table_name = 'client_connections' ORDER BY ordinal"
        ),
        [
            "connection_id|UUID",
            "connection_protocol|LowCardinality(String)",
            "peer_ip|IPv6",
            "peer_port|UInt16",
            "listen_port|UInt16",
            "user_name|String",
            "connection_state|LowCardinality(String)",
            "query_id|String",
            "client_application|String",
            "client_major_version|UInt64",
            "client_minor_version|UInt64",
            "client_patch_version|UInt64",
            "connected_at|DateTime",
            "last_query_at|Nullable(DateTime)",
        ]
    );
    let definition = rows(&mut db, "SHOW CREATE TABLE system.client_connections");
    assert_eq!(definition.len(), 1);
    assert!(definition[0].contains("ENGINE = SystemConnections"));
}

#[test]
fn embedded_async_inserts_have_expected_schema() {
    let mut db = Connection::open_in_memory().expect("open");
    let result = db
        .query("SELECT * FROM system.async_inserts")
        .expect("scan");
    assert_eq!(result.columns.len(), 15);
    assert!(result.rows.is_empty());
    assert_eq!(
        rows(
            &mut db,
            "SELECT column_name, data_type FROM system.column_catalog WHERE database_name = 'system' \
             AND table_name = 'async_inserts' ORDER BY ordinal"
        ),
        [
            "bucket_id|UInt64",
            "database|String",
            "table|String",
            "table_id|UUID",
            "metadata_revision|UInt64",
            "status|LowCardinality(String)",
            "entries|UInt64",
            "rows|UInt64",
            "bytes|UInt64",
            "first_update|DateTime64(3)",
            "last_update|DateTime64(3)",
            "flush_trigger|LowCardinality(String)",
            "flush_duration_ms|UInt64",
            "error_code|UInt16",
            "error_message|String",
        ]
    );
    let definition = rows(&mut db, "SHOW CREATE TABLE system.async_inserts");
    assert_eq!(definition.len(), 1);
    assert!(definition[0].contains("ENGINE = SystemAsyncInserts"));
}

#[test]
fn client_history_is_a_columnstore_log_table_with_ttl_and_flush() {
    let mut db = Connection::open_in_memory().expect("open");
    db.ensure_system_logs().expect("ensure system logs");

    let empty = db
        .query("SELECT * FROM system.client_history")
        .expect("scan");
    assert_eq!(empty.columns.len(), 5);
    assert!(empty.rows.is_empty());

    db.append_client_history("alice", &["SELECT 1", "SELECT 2,\n  3"], 1_700_000_000)
        .expect("append alice");
    db.append_client_history("bob", &["help exit"], 1_700_000_001)
        .expect("append bob");

    // Buffered rows are visible immediately to `SELECT ... FROM system.client_history`
    // and can also be flushed explicitly with `SYSTEM FLUSH LOGS`.
    assert_eq!(
        rows(
            &mut db,
            "SELECT entry_id, user_name, database_name, command FROM system.client_history \
             WHERE user_name = 'alice' ORDER BY entry_id"
        ),
        [
            "1|alice|default|SELECT 1",
            r"2|alice|default|SELECT 2,\n  3"
        ]
    );
    db.execute("SYSTEM FLUSH LOGS system.client_history")
        .expect("flush client_history");
    db.execute("SYSTEM FLUSH LOGS").expect("flush all logs");

    assert_eq!(
        rows(
            &mut db,
            "SELECT column_name, data_type FROM system.column_catalog WHERE database_name = 'system' \
             AND table_name = 'client_history' ORDER BY ordinal"
        ),
        [
            "entry_id|UInt64",
            "user_name|String",
            "database_name|String",
            "recorded_at|DateTime",
            "command|String",
        ]
    );
    let definition = rows(&mut db, "SHOW CREATE TABLE system.client_history");
    assert_eq!(definition.len(), 1);
    assert!(
        definition[0].contains("ENGINE = ColumnStore"),
        "{definition:?}"
    );
    assert!(
        definition[0].contains("ORDER BY (user_name, entry_id)"),
        "{definition:?}"
    );
    assert!(
        definition[0].contains("TTL recorded_at + to_interval_day(180) DELETE"),
        "{definition:?}"
    );

    // Because `system.client_history` is a real ColumnStore table, standard maintenance works.
    db.execute("ALTER TABLE system.client_history MODIFY TTL recorded_at + INTERVAL 7 DAY DELETE")
        .expect("modify ttl");
    assert!(
        rows(&mut db, "SHOW CREATE TABLE system.client_history")[0]
            .contains("TTL recorded_at + to_interval_day(7) DELETE")
    );
    db.execute("TRUNCATE TABLE system.client_history")
        .expect("truncate client_history");
    assert_eq!(
        rows(&mut db, "SELECT count() FROM system.client_history"),
        ["0"]
    );
}

#[test]
fn embedded_disks_are_empty() {
    let mut db = Connection::open_in_memory().expect("open");
    let result = db
        .query("SELECT * FROM system.storage_targets")
        .expect("scan");
    assert_eq!(result.columns.len(), 15);
    assert!(result.rows.is_empty());
}

#[test]
fn processes_show_the_running_embedded_statement_and_its_settings() {
    let mut db = Connection::open_in_memory().expect("open");
    db.execute("SET max_workers = 4").expect("set");
    let sql = "SELECT query_id, query_text, statement_kind, database_name, client_interface, \
               is_root_query, is_internal_query, `setting_names`, `setting_values`, \
               query_fingerprint, thread_ids, peak_thread_count \
               FROM system.running_queries";
    let result = db.query(sql).expect("processes");
    let row = result
        .rows
        .iter()
        .find(|row| row[1] == coordinator::Value::string(sql))
        .expect("the statement sees itself");
    assert!(!row[0].as_bytes().unwrap().is_empty());
    assert_eq!(row[2], coordinator::Value::string("Select"));
    assert_eq!(row[3], coordinator::Value::string("default"));
    assert_eq!(row[4], coordinator::Value::Int64(6));
    assert_eq!(row[5], coordinator::Value::UInt64(1));
    assert_eq!(row[6], coordinator::Value::UInt64(0));
    assert_eq!(
        row[7],
        coordinator::Value::Array(Box::new([coordinator::Value::string("max_workers")]))
    );
    assert_eq!(
        row[8],
        coordinator::Value::Array(Box::new([coordinator::Value::string("4")]))
    );
    assert_ne!(row[9], coordinator::Value::UInt64(0));
    assert!(!matches!(&row[10], coordinator::Value::Array(ids) if ids.is_empty()));
    assert!(matches!(row[11], coordinator::Value::UInt64(n) if n >= 1));

    let finished = rows(
        &mut db,
        "SELECT count() FROM system.running_queries WHERE query_text = 'SET max_workers = 4'",
    );
    assert_eq!(finished, ["0"]);
}

#[test]
fn processes_report_live_select_progress() {
    let query = "SELECT sum(number) FROM numbers(1000000)";
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        let mut db = Connection::open_in_memory().expect("worker open");
        started_tx.send(()).unwrap();
        db.query(query).expect("long select")
    });
    started_rx.recv().unwrap();
    let mut observer = Connection::open_in_memory().expect("observer open");
    let observe_sql = "SELECT rows_read, bytes_read, memory_bytes, peak_memory_bytes, \
                       thread_ids, peak_thread_count FROM system.running_queries \
                       WHERE query_text = 'SELECT sum(number) FROM numbers(1000000)'";
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let result = observer.query(observe_sql).expect("observe select");
        if let Some(row) = result.rows.first()
            && matches!(row[0], coordinator::Value::UInt64(rows) if rows > 0)
        {
            assert!(matches!(row[1], coordinator::Value::UInt64(bytes) if bytes > 0));
            assert!(matches!(row[2], coordinator::Value::Int64(bytes) if bytes >= 0));
            assert!(matches!(row[3], coordinator::Value::Int64(bytes) if bytes >= 0));
            assert!(!matches!(&row[4], coordinator::Value::Array(ids) if ids.is_empty()));
            assert!(matches!(row[5], coordinator::Value::UInt64(n) if n >= 1));
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no live SELECT progress"
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    worker.join().unwrap();
    assert!(observer.query(observe_sql).unwrap().rows.is_empty());
}

#[test]
fn processes_hold_streaming_insert_progress_until_finish() {
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (finish_tx, finish_rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        let mut db = Connection::open_in_memory().expect("worker open");
        db.execute("CREATE TABLE t(x Int64) ENGINE = MemoryStore")
            .expect("create");
        db.query_batch_with_settings("INSERT INTO t VALUES (1), (2), (3)", &[], false)
            .expect("batch");
        started_tx.send(()).unwrap();
        finish_rx.recv().unwrap();
        db.finish_batch().expect("finish");
    });
    started_rx.recv().unwrap();
    let mut observer = Connection::open_in_memory().expect("observer open");
    let observe_sql = "SELECT rows_written, bytes_written, statement_kind, response_sent \
                       FROM system.running_queries WHERE query_text = 'INSERT INTO t VALUES'";
    let result = observer.query(observe_sql).expect("observe insert");
    let row = result.rows.first().expect("streaming INSERT is active");
    assert_eq!(row[0], coordinator::Value::UInt64(3));
    assert!(matches!(row[1], coordinator::Value::UInt64(bytes) if bytes > 0));
    assert_eq!(row[2], coordinator::Value::string("Insert"));
    assert_eq!(row[3], coordinator::Value::UInt64(0));
    finish_tx.send(()).unwrap();
    worker.join().unwrap();
    assert!(observer.query(observe_sql).unwrap().rows.is_empty());
}

#[test]
fn processes_cancel_running_queries_with_the_dedicated_error_code() {
    let query = "SELECT sum(number) FROM numbers(100000000)";
    let worker = std::thread::spawn(move || {
        let mut db = Connection::open_in_memory().expect("worker open");
        db.query(query)
    });
    let mut observer = Connection::open_in_memory().expect("observer open");
    let observe_sql = "SELECT query_id FROM system.running_queries \
                       WHERE query_text = 'SELECT sum(number) FROM numbers(100000000)'";
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let id = loop {
        let result = observer.query(observe_sql).expect("observe cancellation");
        if let Some(row) = result.rows.first() {
            let id = std::str::from_utf8(row[0].as_bytes().unwrap()).unwrap();
            break coordinator::QueryId::from_bits(coordinator_types::parse_uuid(id).unwrap());
        }
        assert!(std::time::Instant::now() < deadline, "query did not start");
        std::thread::sleep(std::time::Duration::from_millis(5));
    };
    assert!(observer.cancel_query(id));
    let error = worker.join().unwrap().expect_err("cancelled query");
    assert_eq!(error.error_code(), ErrorCode::QueryWasCancelled);
    assert_eq!(error.message(), "Query was cancelled");
    assert!(observer.query(observe_sql).unwrap().rows.is_empty());
}

#[test]
fn process_settings_include_explicit_default_values() {
    let mut db = Connection::open_in_memory().expect("open");
    let sql = "SELECT `setting_names`, `setting_values`, query_text FROM system.running_queries";
    for request in [false, true] {
        if request {
            db = Connection::open_in_memory().expect("open request session");
        } else {
            db.execute("SET max_workers = 0").expect("set");
        }
        let result = if request {
            db.query_with_settings(
                sql,
                &[coordinator::parse_query_setting("max_workers", "0").unwrap()],
            )
        } else {
            db.query(sql)
        }
        .expect("processes");
        let row = result
            .rows
            .iter()
            .find(|row| row[2] == coordinator::Value::string(sql))
            .expect("self row");
        assert_eq!(
            row[0],
            coordinator::Value::Array(Box::new([coordinator::Value::string("max_workers")]))
        );
        assert_eq!(
            row[1],
            coordinator::Value::Array(Box::new([coordinator::Value::string("0")]))
        );
    }
}

#[test]
fn processes_count_total_rows_once_when_parallel_scan_falls_back() {
    let query =
        "SELECT sum(x) FROM t SETTINGS max_workers = 4, merge_min_rows_per_task = 1000000000";
    let mut worker = Connection::open_in_memory().expect("worker open");
    worker
        .execute("CREATE TABLE t(x UInt64) ENGINE = MemoryStore")
        .expect("create");
    worker
        .execute("INSERT INTO t SELECT number FROM numbers(10000)")
        .expect("insert");
    // Keep the completed query registered until its response is sent. A fast
    // aggregate can otherwise disappear before the observer's first snapshot.
    worker.begin_query(
        coordinator::QueryId::random(),
        coordinator::ClientInfo::default(),
        coordinator::QueryCancellation::default(),
    );
    let selected = worker.query(query).expect("select");
    assert_eq!(selected.rows, [[coordinator::Value::UInt64(49_995_000)]]);
    let mut observer = Connection::open_in_memory().expect("observer open");
    let observe_sql = "SELECT estimated_rows_to_read, rows_read FROM system.running_queries \
                       WHERE query_text = 'SELECT sum(x) FROM t SETTINGS max_workers = 4, merge_min_rows_per_task = 1000000000'";
    let result = observer.query(observe_sql).expect("observe total rows");
    let row = result
        .rows
        .first()
        .expect("query response is still pending");
    assert_eq!(row[0], coordinator::Value::UInt64(10000));
    assert_eq!(row[1], coordinator::Value::UInt64(10000));
    worker.finish_query();
    assert!(observer.query(observe_sql).unwrap().rows.is_empty());
}

#[test]
fn processes_have_expected_public_and_described_schema() {
    let mut db = Connection::open_in_memory().expect("open");
    let result = db
        .query("SELECT * FROM system.running_queries")
        .expect("select");
    assert_eq!(result.columns.len(), 44);
    let described = db
        .query("DESCRIBE system.running_queries")
        .expect("describe");
    assert_eq!(described.rows.len(), 48);
    let aliases: Vec<_> = described
        .rows
        .iter()
        .filter(|row| row[2] == coordinator::Value::string("ALIAS"))
        .map(|row| (row[0].clone(), row[3].clone()))
        .collect();
    assert_eq!(aliases.len(), 4);
    assert!(aliases.iter().any(|(name, expression)| {
        *name == coordinator::Value::string("counter_names")
            && *expression == coordinator::Value::string("map_keys(profile_counters)")
    }));
    assert!(aliases.iter().any(|(name, expression)| {
        *name == coordinator::Value::string("setting_values")
            && *expression == coordinator::Value::string("map_values(query_settings)")
    }));
}
