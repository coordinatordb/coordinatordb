/*!
 * A part written and read back over `MemFiles`: granules in any order, blocks cut inside
 * granules, the primary index, the file lengths, and damage to each kind of file.
 */

use coordinator_catalog::{SortingKey, TableDef};
use coordinator_columns::ColumnBuffer;
use coordinator_files::{FileStore, MemFiles};
use coordinator_sql::{Statement, parse};
use coordinator_types::{DataType, ErrorCode, Value};

use super::reader::PartReader;
use super::writer::{PartWriter, WrittenPart};
use super::{META_FILE, PRIMARY_FILE, PartName, marks_file, stream_file};
use crate::cache::PartSource;
use crate::key::Key;
use crate::settings::Settings;

/** `t(a Int64, s String, n Nullable(String), v AS (a + 1), lc LowCardinality(String))` sorted by `(a, s)`, primary key `a`. */
fn table() -> TableDef {
    let sql = "CREATE TABLE t(a Int64, s String, n Nullable(String), v Int64 ALIAS (a + 1), lc LowCardinality(String))";
    let Statement::CreateTable(stmt) = &parse(sql).unwrap().statements[0] else {
        unreachable!()
    };
    let mut def = coordinator_catalog::table_def_from_ast(stmt, None).unwrap();
    def.storage.table_id = 7;
    def.storage.sorting_key = Some(SortingKey {
        columns: vec![0, 1],
        primary_len: 1,
    });
    def
}

/** Settings that put several granules in a block and cut blocks inside granules. */
fn settings() -> Settings {
    Settings {
        index_step: 3,
        min_compression_block_size: 20,
        max_compression_block_size: 50,
        ..Settings::default()
    }
}

/** The stored row `i`: the columns a, s, n, lc. */
fn row(i: i64) -> [Value; 4] {
    [
        Value::Int64(i / 2),
        Value::string(format!("s{i:03}")),
        if i % 3 == 0 {
            Value::Null
        } else {
            Value::string("x".repeat(i as usize % 7))
        },
        Value::string(["red", "green", "blue"][i as usize % 3]),
    ]
}

/** Buffers of the stored columns a, s, n, lc of `table`. */
fn buffers(table: &TableDef) -> Vec<ColumnBuffer> {
    [0, 1, 2, 4]
        .iter()
        .map(|&c| ColumnBuffer::new(&table.columns[c].data_type))
        .collect()
}

/** Write `rows` rows (already in key order) as the part `7/p`. */
fn write(files: &MemFiles, rows: i64) -> WrittenPart {
    write_to(
        files,
        "store/000/00000000-0000-0000-0000-000000000007/p",
        rows,
    )
}

/** Write `rows` rows (already in key order) as a part in the directory `dir`. */
fn write_to(files: &MemFiles, dir: &str, rows: i64) -> WrittenPart {
    let table = table();
    let key = Key::of(&table).unwrap();
    let mut writer = PartWriter::create(files, dir, &table, &key, &settings(), "default").unwrap();
    let mut columns = buffers(&table);
    for i in 0..rows {
        for (column, value) in columns.iter_mut().zip(row(i)) {
            column.push(value).unwrap();
        }
    }
    let order: Vec<u32> = (0..rows as u32).collect();
    for granule in order.chunks(3) {
        writer.write_granule(&columns, granule).unwrap();
    }
    writer.finish().unwrap().part
}

#[test]
fn granules_read_back_in_any_order() {
    let files = MemFiles::new();
    let part = write(&files, 3000);
    assert_eq!((part.rows, part.marks), (3000, 1000));
    assert_eq!(
        (part.min_key.clone(), part.max_key.clone()),
        (vec![Value::Int64(0)], vec![Value::Int64(1499)])
    );
    let table = table();
    let key = Key::of(&table).unwrap();
    let reader = PartReader::open(
        &files,
        "store/000/00000000-0000-0000-0000-000000000007/p",
        &table,
        &key,
    )
    .unwrap();
    let mut columns: Vec<_> = (0..4).map(|c| reader.column(c).unwrap()).collect();
    // Forward, backward, and jumping across blocks of marks (1024 granules a block).
    let order: Vec<u64> = (0..1000)
        .chain((0..1000).rev())
        .chain([999, 0, 512, 3, 998])
        .collect();
    let mut held = buffers(&table);
    for granule in order {
        for (c, (column, buffer)) in columns.iter_mut().zip(&mut held).enumerate() {
            let mut values = Vec::new();
            column.read_granule(granule, &mut values).unwrap();
            let expected: Vec<Value> = (granule as i64 * 3..granule as i64 * 3 + 3)
                .map(|i| row(i)[c].clone())
                .collect();
            assert_eq!(values, expected, "column {c}, granule {granule}");
            // A merge reads the same rows into a buffer.
            buffer.clear();
            column.read_granule_into(granule, buffer).unwrap();
            let rows: Vec<Value> = (0..buffer.len())
                .map(|r| buffer.value(r).unwrap())
                .collect();
            assert_eq!(
                rows, expected,
                "column {c}, granule {granule}, into a buffer"
            );
        }
    }
    let index = reader.primary_index(key.primary_types()).unwrap();
    let expected: Vec<Value> = (0..1000).map(|g| Value::Int64(g * 3 / 2)).collect();
    assert_eq!(*index, expected[..]);
}

#[test]
fn a_short_last_granule_and_file_lengths_as_recorded() {
    let files = MemFiles::new();
    let part = write(&files, 7);
    let table = table();
    let key = Key::of(&table).unwrap();
    let reader = PartReader::open(
        &files,
        "store/000/00000000-0000-0000-0000-000000000007/p",
        &table,
        &key,
    )
    .unwrap();
    assert_eq!((reader.meta().granules, reader.granule_rows(2)), (3, 1));
    let mut values = Vec::new();
    reader
        .column(1)
        .unwrap()
        .read_granule(2, &mut values)
        .unwrap();
    assert_eq!(values, [Value::string("s006")]);
    // Every file is exactly as long as the meta record says, and the part's bytes are
    // their sum; nothing else is in the directory.
    let len = |name: &str| {
        files
            .open(&format!(
                "store/000/00000000-0000-0000-0000-000000000007/p/{name}"
            ))
            .unwrap()
            .len()
            .unwrap()
    };
    let meta = reader.meta();
    let mut total = len(META_FILE) + len(PRIMARY_FILE);
    assert_eq!(len(PRIMARY_FILE), meta.primary_bytes);
    let mut names = vec![META_FILE.to_string(), PRIMARY_FILE.to_string()];
    for column in &meta.columns {
        assert_eq!(len(&marks_file(&column.name)), column.marks_bytes);
        total += column.marks_bytes;
        names.push(marks_file(&column.name));
        for stream in &column.streams {
            assert_eq!(len(&stream_file(&column.name, &stream.path)), stream.bytes);
            total += stream.bytes;
            names.push(stream_file(&column.name, &stream.path));
            if stream.dict_bytes > 0 {
                let dfile = super::dict_file(&column.name, &stream.path);
                assert_eq!(len(&dfile), stream.dict_bytes);
                total += stream.dict_bytes;
                names.push(dfile);
            }
        }
    }
    assert_eq!(total, part.bytes);
    names.sort();
    assert_eq!(
        files
            .list("store/000/00000000-0000-0000-0000-000000000007/p")
            .unwrap(),
        names
    );
    assert!(
        !names.iter().any(|n| n.starts_with("v.")),
        "the VIRTUAL column has no file"
    );
}

#[test]
fn reading_the_first_index_page_skips_a_damaged_last_page() {
    let files = MemFiles::new();
    let dir = "store/000/00000000-0000-0000-0000-000000000007/p";
    write_to(&files, dir, 3075);
    for name in [PRIMARY_FILE.to_owned(), marks_file("a")] {
        let file = files.open(&format!("{dir}/{name}")).unwrap();
        let at = file.len().unwrap() - 1;
        let mut byte = [0];
        file.read_exact_at(&mut byte, at).unwrap();
        file.write_all_at(&[byte[0] ^ 0x10], at).unwrap();
    }
    let table = table();
    let key = Key::of(&table).unwrap();
    let reader = PartReader::open(&files, dir, &table, &key).unwrap();
    assert_eq!(
        reader.primary_page(0, key.primary_types()).unwrap()[0],
        Value::Int64(0)
    );
    let last_page = reader.meta().primary_pages.len() - 1;
    assert_eq!(
        reader
            .primary_page(last_page, key.primary_types())
            .unwrap_err()
            .error_code(),
        ErrorCode::ChecksumDoesntMatch
    );
    let mut column = reader.column(0).unwrap();
    let mut values = Vec::new();
    column.read_granule(0, &mut values).unwrap();
    assert_eq!(values, [Value::Int64(0), Value::Int64(0), Value::Int64(1)]);
    assert_eq!(
        column
            .read_granule(1024, &mut values)
            .unwrap_err()
            .error_code(),
        ErrorCode::ChecksumDoesntMatch
    );
}

#[test]
fn damage_to_any_file_is_caught_by_its_checksum() {
    let table = table();
    let key = Key::of(&table).unwrap();
    for (name, column) in [
        (META_FILE.to_string(), None),
        (PRIMARY_FILE.to_string(), None),
        (marks_file("a"), Some(0)),
        (stream_file("s", ""), Some(1)),
        (stream_file("n", "null"), Some(2)),
        (stream_file("lc", ""), Some(3)),
    ] {
        let files = MemFiles::new();
        write(&files, 30);
        let file = files
            .open(&format!(
                "store/000/00000000-0000-0000-0000-000000000007/p/{name}"
            ))
            .unwrap();
        let mut byte = [0];
        let at = file.len().unwrap() - 1;
        file.read_exact_at(&mut byte, at).unwrap();
        file.write_all_at(&[byte[0] ^ 0x10], at).unwrap();
        let err = (|| -> coordinator_types::Result<()> {
            let reader = PartReader::open(
                &files,
                "store/000/00000000-0000-0000-0000-000000000007/p",
                &table,
                &key,
            )?;
            match column {
                None => reader.primary_index(key.primary_types()).map(|_| ()),
                Some(c) => {
                    let mut column = reader.column(c)?;
                    let mut values = Vec::new();
                    for granule in 0..10 {
                        column.read_granule(granule, &mut values)?;
                    }
                    Ok(())
                }
            }
        })()
        .unwrap_err();
        assert_eq!(
            err.error_code(),
            ErrorCode::ChecksumDoesntMatch,
            "{name}: {}",
            err.message()
        );
        assert!(err.message().contains(&name), "{name}: {}", err.message());
    }
}

#[test]
fn a_part_that_does_not_fit_the_table_is_a_format_error() {
    let files = MemFiles::new();
    write(&files, 5);
    let mut other = table();
    other.columns[1].data_type = DataType::from_name("FixedString(4)").unwrap();
    let key = Key::of(&other).unwrap();
    let err = PartReader::open(
        &files,
        "store/000/00000000-0000-0000-0000-000000000007/p",
        &other,
        &key,
    )
    .err()
    .unwrap();
    assert_eq!(err.error_code(), ErrorCode::FormatError);
    let mut resorted = table();
    resorted.storage.sorting_key = Some(SortingKey {
        columns: vec![1],
        primary_len: 1,
    });
    let key = Key::of(&resorted).unwrap();
    let err = PartReader::open(
        &files,
        "store/000/00000000-0000-0000-0000-000000000007/p",
        &resorted,
        &key,
    )
    .err()
    .unwrap();
    assert_eq!(err.error_code(), ErrorCode::FormatError);
}

#[test]
fn a_committed_part_reads_its_records_once_and_a_part_of_the_open_transaction_every_time() {
    let files = MemFiles::new();
    let name = PartName::new_block(1);
    write_to(
        &files,
        "store/000/00000000-0000-0000-0000-000000000007/all_1_1_0",
        30,
    );
    let table = table();
    let key = Key::of(&table).unwrap();
    let read = |source: &PartSource<'_>| -> coordinator_types::Result<(u64, Vec<Value>)> {
        let reader = source.open(name, &table, &key)?;
        Ok((
            reader.meta().rows,
            reader.primary_index(key.primary_types())?.to_vec(),
        ))
    };
    let committed = PartSource::new(&files, 7);
    let first = read(&committed).unwrap();
    assert_eq!(first.0, 30);
    // The records are held: the part reads without its `meta` and `primary.idx` files,
    // through any clone of the database's store.
    files
        .remove_file(&format!(
            "store/000/00000000-0000-0000-0000-000000000007/all_1_1_0/{META_FILE}"
        ))
        .unwrap();
    files
        .remove_file(&format!(
            "store/000/00000000-0000-0000-0000-000000000007/all_1_1_0/{PRIMARY_FILE}"
        ))
        .unwrap();
    let clone = files.clone();
    assert_eq!(read(&PartSource::new(&clone, 7)).unwrap(), first);
    // Another database, or another table of this one, holds nothing of it.
    assert!(read(&PartSource::new(&MemFiles::new(), 7)).is_err());
    assert!(PartSource::new(&files, 8).open(name, &table, &key).is_err());
}

fn projection_fixture(files: &MemFiles, clustered: bool) -> TableDef {
    use coordinator_catalog::{ProjectionAggregate, ProjectionAggregateKind, ProjectionDef};

    let mut def = table();
    def.storage.sorting_key.as_mut().unwrap().columns = vec![0];
    def.storage.projections = Some(std::sync::Arc::new(vec![
        ProjectionDef {
            id: 1,
            name: "by_label".into(),
            keys: vec![1],
            aggregates: Vec::new(),
        },
        ProjectionDef {
            id: 2,
            name: "counts".into(),
            keys: vec![0],
            aggregates: vec![
                ProjectionAggregate {
                    kind: ProjectionAggregateKind::Count,
                    column: Some(2),
                    result_type: DataType::UInt64,
                },
                ProjectionAggregate {
                    kind: ProjectionAggregateKind::Sum,
                    column: Some(0),
                    result_type: DataType::Int64,
                },
            ],
        },
    ]));
    let settings = Settings {
        index_step: 1024,
        ..Settings::default()
    };
    let mut writer = PartWriter::create(
        files,
        "p",
        &def,
        &Key::of(&def).unwrap(),
        &settings,
        "default",
    )
    .unwrap();
    let mut columns = buffers(&def);
    let mut random = 123456789u64;
    for i in 0..8192 {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        let mut values = row(i);
        values[0] = Value::Int64(i / 512);
        let key = match i % 19 {
            0 => "0".into(),
            1 => "z".into(),
            _ => format!("m{random:016x}"),
        };
        values[1] = Value::string(if clustered {
            format!("{:03}/{key}", i / 1024)
        } else {
            key
        });
        for (column, value) in columns.iter_mut().zip(values) {
            column.push(value).unwrap();
        }
    }
    for granule in (0..8192).collect::<Vec<u32>>().chunks(1024) {
        writer.write_granule(&columns, granule).unwrap();
    }
    writer.finish().unwrap();
    def
}

#[test]
fn ordered_projection_keeps_the_first_physical_ties_in_both_directions() {
    let files = MemFiles::new();
    let def = projection_fixture(&files, false);
    let reader = PartReader::open(&files, "p", &def, &Key::of(&def).unwrap()).unwrap();
    for (descending, expected) in [(false, [0, 19, 38]), (true, [1, 20, 39])] {
        let (id, rows) =
            super::projection::ranked_addresses(&reader, &def, &[1], descending, 0..8, 3).unwrap();
        assert_eq!(id, 1);
        assert_eq!(rows.iter().collect::<Vec<_>>(), expected);
    }
}

#[test]
fn damaged_aggregate_page_falls_back_only_for_its_granule() {
    let files = MemFiles::new();
    let def = projection_fixture(&files, false);
    let reader = PartReader::open(&files, "p", &def, &Key::of(&def).unwrap()).unwrap();
    let (data, _) = super::skipping::file_names(2);
    let file = files.open(&format!("p/{data}")).unwrap();
    let end = file.len().unwrap() - 1;
    let mut byte = [0];
    file.read_exact_at(&mut byte, end).unwrap();
    file.write_all_at(&[byte[0] ^ 1], end).unwrap();
    let mut pages =
        super::projection::groups(&reader, &def, &[2], &[0, 2], reader.meta().granules).unwrap();
    for g in 0..7 {
        let (granule, batch) = pages.next_groups().unwrap();
        assert_eq!(granule, g);
        let (id, rows) = batch.unwrap();
        assert_eq!(id, 2);
        assert_eq!(rows.len(), 2);
        for (offset, values) in rows.into_iter().enumerate() {
            let key = (2 * g + offset as u64) as i64;
            let count = (key * 512..(key + 1) * 512).filter(|v| v % 3 != 0).count() as u64;
            assert_eq!(
                values,
                [
                    Value::Int64(key),
                    Value::UInt64(count),
                    Value::Int64(512 * key)
                ]
            );
        }
    }
    assert_eq!(pages.next_groups(), Some((7, None)));
    assert_eq!(pages.next_groups(), None);
}

#[test]
fn address_projection_requires_local_key_ranges() {
    use coordinator_storage::{KeyPrefix, KeyRange, ProjectionRange};

    for clustered in [false, true] {
        let files = MemFiles::new();
        let def = projection_fixture(&files, clustered);
        let reader = PartReader::open(&files, "p", &def, &Key::of(&def).unwrap()).unwrap();
        let values = [Value::string(if clustered { "000/0" } else { "0" })];
        let bound = Some(KeyPrefix {
            values: &values,
            inclusive: true,
        });
        let request = ProjectionRange {
            id: 1,
            ranges: vec![KeyRange {
                low: bound,
                high: bound,
            }],
        };
        let chosen = super::projection::addresses(
            &reader,
            &def,
            &[1],
            &[request],
            std::slice::from_ref(&(0..8)),
        );
        if clustered {
            let (id, rows) = chosen.unwrap();
            assert_eq!(id, 1);
            assert_eq!(
                rows.iter().collect::<Vec<_>>(),
                (0..1024).step_by(19).collect::<Vec<_>>()
            );
        } else {
            assert!(chosen.is_none());
        }
    }
}

#[test]
fn leading_nan_in_first_granule_clears_part_float_bounds() {
    let sql = "CREATE TABLE f(k UInt64, x Float64)";
    let Statement::CreateTable(stmt) = &parse(sql).unwrap().statements[0] else {
        unreachable!()
    };
    let mut def = coordinator_catalog::table_def_from_ast(stmt, None).unwrap();
    def.storage.table_id = 9;
    def.storage.sorting_key = Some(SortingKey {
        columns: vec![0],
        primary_len: 1,
    });
    let key = Key::of(&def).unwrap();
    let files = MemFiles::new();
    let dir = "store/000/00000000-0000-0000-0000-000000000009/p";
    let mut writer = PartWriter::create(
        &files,
        dir,
        &def,
        &key,
        &Settings {
            index_step: 2,
            ..Settings::default()
        },
        "default",
    )
    .unwrap();

    // Granule 0 starts with NaN followed by 5.0; granule 1 has finite [10.0, 20.0].
    let mut g0 = vec![
        ColumnBuffer::new(&DataType::UInt64),
        ColumnBuffer::new(&DataType::Float64),
    ];
    for (k, x) in [(0u64, f64::NAN), (1, 5.0)] {
        g0[0].push(Value::UInt64(k)).unwrap();
        g0[1].push(Value::Float64(x)).unwrap();
    }
    writer.write_granule(&g0, &[0, 1]).unwrap();

    let mut g1 = vec![
        ColumnBuffer::new(&DataType::UInt64),
        ColumnBuffer::new(&DataType::Float64),
    ];
    for (k, x) in [(2u64, 10.0), (3, 20.0)] {
        g1[0].push(Value::UInt64(k)).unwrap();
        g1[1].push(Value::Float64(x)).unwrap();
    }
    writer.write_granule(&g1, &[0, 1]).unwrap();
    writer.finish().unwrap();

    let reader = PartReader::open(&files, dir, &def, &key).unwrap();
    assert!(
        reader.meta().columns[1].bounds.is_none(),
        "part with NaN at row 0 must not persist finite bounds from later granules"
    );
    assert!(reader.meta().columns[1].bound_rows.is_none());
}
