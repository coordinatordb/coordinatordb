/*! Every local input format's parsing and INSERT throughput, with peak heap measurements. */

use coordinator::Connection;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

const RUNS: usize = 3;

struct CountingAlloc;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

// SAFETY: Every allocation call is delegated unchanged to `System`; atomic counters only track sizes.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: Caller upholds `GlobalAlloc::alloc`'s layout preconditions for `System`.
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            let live = LIVE.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
            PEAK.fetch_max(live, Ordering::Relaxed);
        }
        pointer
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        // SAFETY: Caller upholds `GlobalAlloc::dealloc`'s pointer/layout preconditions for `System`.
        unsafe { System.dealloc(pointer, layout) };
    }
}

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

fn main() {
    let rows = std::env::var("COORDINATOR_INPUT_BENCH_ROWS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(100_000);
    let root = std::env::temp_dir().join(format!("coordinator-input-bench-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("user_files")).expect("create user_files");
    std::fs::create_dir_all(root.join("metadata")).expect("create metadata");
    let mut csv = String::with_capacity(rows * 32);
    for id in 0..rows {
        use std::fmt::Write as _;
        writeln!(csv, "{id},{}.25,value{id}", id % 1000).expect("write CSV row");
    }
    let csv: std::sync::Arc<[u8]> = csv.into_bytes().into();
    let compressed: std::sync::Arc<[u8]> = gzip(&csv).into();
    std::fs::write(root.join("user_files/input.csv"), &csv).expect("write CSV");
    std::fs::write(root.join("user_files/input.csv.gz"), &compressed).expect("write gzip");
    let (npy_c, npy_fortran) = npy_fixtures(rows);
    std::fs::write(root.join("user_files/input.npy"), &npy_c).expect("write C-order numpy");
    std::fs::write(root.join("user_files/fortran.npy"), &npy_fortran)
        .expect("write Fortran-order numpy");
    let protobuf = protobuf_fixture(rows);
    std::fs::write(root.join("user_files/input.protobuf"), &protobuf).expect("write Protobuf");
    std::fs::write(
        root.join("user_files/input.proto"),
        b"syntax = \"proto3\"; message Event { int64 id = 1; double score = 2; string s = 3; }\n",
    )
    .expect("write Protobuf schema");
    let (arrow_stream, arrow_file, parquet) = arrow_fixtures(rows);
    std::fs::write(root.join("user_files/input.arrowstream"), &arrow_stream)
        .expect("write arrow_stream");
    std::fs::write(root.join("user_files/input.arrow"), &arrow_file).expect("write Arrow file");
    std::fs::write(root.join("user_files/input.parquet"), &parquet).expect("write Parquet");
    write_sequential_fixtures(&root, rows);
    drop(npy_c);
    drop(npy_fortran);
    drop(protobuf);
    drop(arrow_stream);
    drop(arrow_file);
    drop(parquet);

    let mut db = Connection::open(&root).expect("open benchmark database");
    println!(
        "formatted input: {rows} rows, median of {RUNS}; peak heap includes live fixture/catalog allocations"
    );
    println!("{:<28}{:>16}{:>20}", "workload", "rows/s", "peak heap KiB");
    for (name, file, body, path) in [
        (
            "csv",
            "input.csv",
            std::sync::Arc::clone(&csv),
            "/input.csv",
        ),
        (
            "csv_gzip",
            "input.csv.gz",
            std::sync::Arc::clone(&compressed),
            "/input.csv.gz",
        ),
    ] {
        measure(
            &mut db,
            &format!("parse_{name}"),
            &format!(
                "SELECT sum(id), sum(score), sum(length(s)) FROM file('{file}', 'csv', 'id Int64, score Float64, s String')"
            ),
            rows,
            None,
        );
        measure_url(
            &mut db,
            &format!("parse_http_{name}"),
            path,
            body.clone(),
            rows,
            None,
        );
        for (engine, suffix) in [("MemoryStore", "mem"), ("ColumnStore", "mc")] {
            measure(
                &mut db,
                &format!("insert_{name}_{suffix}"),
                &format!(
                    "INSERT INTO dst SELECT * FROM file('{file}', 'csv', 'id Int64, score Float64, s String')"
                ),
                rows,
                Some(engine),
            );
            measure_url(
                &mut db,
                &format!("insert_http_{name}_{suffix}"),
                path,
                body.clone(),
                rows,
                Some(engine),
            );
        }
    }
    for (name, file, format) in [
        ("sql_values", "input.values", "sql_values"),
        ("csv_with_header", "names.csv", "csv_with_column_names"),
        (
            "csv_with_types",
            "names_and_types.csv",
            "csv_with_column_names_and_types",
        ),
        ("json_lines", "input.json", "json_lines"),
        ("binary_rows", "input.rowbinary", "binary_rows"),
        (
            "binary_rows_with_header",
            "names.rowbinary",
            "binary_rows_with_column_names",
        ),
        (
            "binary_rows_with_types",
            "names_and_types.rowbinary",
            "binary_rows_with_column_names_and_types",
        ),
        ("tsv", "input.tsv", "tsv"),
        ("tsv_with_header", "names.tsv", "tsv_with_column_names"),
        (
            "tsv_with_types",
            "names_and_types.tsv",
            "tsv_with_column_names_and_types",
        ),
        ("message_pack", "input.msgpack", "message_pack"),
        ("regexp", "input.regexp", "regexp"),
        ("binary_blocks", "input.native", "binary_column_blocks"),
    ] {
        if format == "regexp" {
            db.execute("SET regexp_pattern = 'id: (.*), score: (.*), s: (.*)'")
                .expect("configure Regexp benchmark");
        }
        measure(
            &mut db,
            &format!("parse_{name}"),
            &format!(
                "SELECT sum(id), sum(score), sum(length(s)) FROM file('{file}', '{format}', 'id Int64, score Float64, s String')"
            ),
            rows,
            None,
        );
        for (engine, suffix) in [("MemoryStore", "mem"), ("ColumnStore", "mc")] {
            measure(
                &mut db,
                &format!("insert_{name}_{suffix}"),
                &format!(
                    "INSERT INTO dst SELECT * FROM file('{file}', '{format}', 'id Int64, score Float64, s String')"
                ),
                rows,
                Some(engine),
            );
        }
    }
    db.execute("SET regexp_pattern = ''")
        .expect("reset Regexp benchmark");
    for (name, file) in [("npy_c", "input.npy"), ("npy_fortran", "fortran.npy")] {
        measure_with_schema(
            &mut db,
            &format!("parse_{name}"),
            &format!("SELECT count(), sum(length(array)) FROM file('{file}', 'numpy')"),
            rows,
            None,
            "array Array(Int64)",
        );
        for (engine, suffix) in [("MemoryStore", "mem"), ("ColumnStore", "mc")] {
            measure_with_schema(
                &mut db,
                &format!("insert_{name}_{suffix}"),
                &format!("INSERT INTO dst SELECT * FROM file('{file}', 'numpy')"),
                rows,
                Some(engine),
                "array Array(Int64)",
            );
        }
    }
    for (name, file, format) in [
        ("arrow_stream", "input.arrowstream", "arrow_stream"),
        ("arrow_file", "input.arrow", "arrow_file"),
        ("parquet", "input.parquet", "parquet"),
    ] {
        measure(
            &mut db,
            &format!("parse_{name}"),
            &format!(
                "SELECT sum(id), sum(score), sum(length(s)) FROM file('{file}', '{format}', 'id Int64, score Float64, s String')"
            ),
            rows,
            None,
        );
        measure(
            &mut db,
            &format!("parse_{name}_projected"),
            &format!(
                "SELECT sum(id) FROM file('{file}', '{format}', 'id Int64, score Float64, s String')"
            ),
            rows,
            None,
        );
        for (engine, suffix) in [("MemoryStore", "mem"), ("ColumnStore", "mc")] {
            measure(
                &mut db,
                &format!("insert_{name}_{suffix}"),
                &format!("INSERT INTO dst SELECT * FROM file('{file}', '{format}')"),
                rows,
                Some(engine),
            );
        }
    }
    let external = format!(
        "protobuf_schema = 'input.proto:Event', protobuf_schema_directory = '{}'",
        root.join("user_files").display()
    );
    for (name, external_schema) in [("protobuf_auto", false), ("protobuf_external", true)] {
        db.execute("SET protobuf_schema = ''")
            .expect("select autogenerated schema");
        if external_schema {
            db.execute(&format!("SET {external}"))
                .expect("select external schema");
        }
        measure_with_schema(
            &mut db,
            &format!("parse_{name}"),
            "SELECT sum(id), sum(score), sum(length(s)) FROM file('input.protobuf', 'protobuf', 'id Int64, score Float64, s String')",
            rows,
            None,
            "id Int64, score Float64, s String",
        );
        for (engine, suffix) in [("MemoryStore", "mem"), ("ColumnStore", "mc")] {
            measure_with_schema(
                &mut db,
                &format!("insert_{name}_{suffix}"),
                "INSERT INTO dst SELECT * FROM file('input.protobuf', 'protobuf', 'id Int64, score Float64, s String')",
                rows,
                Some(engine),
                "id Int64, score Float64, s String",
            );
        }
    }
    drop(db);
    let _ = std::fs::remove_dir_all(&root);
}

fn measure(db: &mut Connection, name: &str, sql: &str, rows: usize, insert_engine: Option<&str>) {
    measure_with_schema(
        db,
        name,
        sql,
        rows,
        insert_engine,
        "id Int64, score Float64, s String",
    );
}

fn measure_with_schema(
    db: &mut Connection,
    name: &str,
    sql: &str,
    rows: usize,
    insert_engine: Option<&str>,
    schema: &str,
) {
    let mut rates = Vec::with_capacity(RUNS);
    let mut peak = 0;
    for _ in 0..RUNS {
        if let Some(engine) = insert_engine {
            db.execute(&format!("CREATE TABLE dst({schema}) ENGINE = {engine}"))
                .expect("create destination");
        }
        PEAK.store(LIVE.load(Ordering::Relaxed), Ordering::Relaxed);
        let started = Instant::now();
        if insert_engine.is_some() {
            db.execute(sql).expect("insert formatted input");
        } else {
            std::hint::black_box(db.query(sql).expect("parse formatted input").rows);
        }
        rates.push(rows as f64 / started.elapsed().as_secs_f64());
        peak = peak.max(PEAK.load(Ordering::Relaxed));
        if insert_engine.is_some() {
            db.execute("DROP TABLE dst SYNC").expect("drop destination");
        }
    }
    rates.sort_by(f64::total_cmp);
    println!("{name:<28}{:>16.0}{:>20}", rates[RUNS / 2], peak / 1024);
}

fn measure_url(
    db: &mut Connection,
    name: &str,
    path: &str,
    body: std::sync::Arc<[u8]>,
    rows: usize,
    insert_engine: Option<&str>,
) {
    let (url, server) = serve(body, RUNS);
    let source = format!("url('{url}{path}', 'csv', 'id Int64, score Float64, s String')");
    let sql = if insert_engine.is_some() {
        format!("INSERT INTO dst SELECT * FROM {source}")
    } else {
        format!("SELECT sum(id), sum(score), sum(length(s)) FROM {source}")
    };
    measure(db, name, &sql, rows, insert_engine);
    server.join().expect("join HTTP benchmark server");
}

fn serve(body: std::sync::Arc<[u8]>, requests: usize) -> (String, std::thread::JoinHandle<()>) {
    use std::io::{Read, Write};

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind HTTP benchmark");
    let url = format!("http://{}", listener.local_addr().unwrap());
    let handle = std::thread::spawn(move || {
        for _ in 0..requests {
            let (mut stream, _) = listener.accept().expect("accept HTTP benchmark");
            let mut request = Vec::new();
            let mut buffer = [0; 1024];
            while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                let read = stream
                    .read(&mut buffer)
                    .expect("read HTTP benchmark request");
                if read == 0 {
                    break;
                }
                request.extend_from_slice(&buffer[..read]);
            }
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                )
                .expect("write HTTP benchmark headers");
            stream.write_all(&body).expect("write HTTP benchmark body");
        }
    });
    (url, handle)
}

fn gzip(data: &[u8]) -> Vec<u8> {
    use std::io::Write as _;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(data).expect("compress fixture");
    encoder.finish().expect("finish fixture")
}

fn benchmark_row(id: usize) -> coordinator_types::Row {
    vec![
        coordinator_types::Value::Int64(id as i64),
        coordinator_types::Value::Float64((id % 1000) as f64 + 0.25),
        coordinator_types::Value::string(format!("value{id}")),
    ]
}

fn protobuf_fixture(rows: usize) -> Vec<u8> {
    use coordinator_fileformat::input::{InputColumn, InputConfig};
    use coordinator_fileformat::options::FormatOptions;
    use coordinator_fileformat::output::{OutputBatch, OutputWriter};
    use coordinator_fileformat::protobuf::Writer;
    use coordinator_types::{DataType, Row};

    let columns = vec![
        InputColumn::new("id", DataType::Int64),
        InputColumn::new("score", DataType::Float64),
        InputColumn::new("s", DataType::String),
    ];
    let mut bytes = Vec::new();
    let mut writer = Writer::new(
        &columns,
        InputConfig::default(),
        &FormatOptions::default(),
        &mut bytes,
    )
    .expect("create Protobuf writer");
    for first in (0..rows).step_by(1024) {
        let rows: Vec<Row> = (first..rows.min(first + 1024)).map(benchmark_row).collect();
        writer
            .write_batch(OutputBatch::new(&columns, &rows).expect("Protobuf benchmark batch"))
            .expect("write Protobuf benchmark batch");
    }
    writer.finish().expect("finish Protobuf benchmark");
    bytes
}

fn write_sequential_fixtures(root: &std::path::Path, rows: usize) {
    use coordinator_columns::binary_blocks::BinaryBlockWriter;
    use coordinator_fileformat::input::InputColumn;
    use coordinator_fileformat::options::FormatOptions;
    use coordinator_fileformat::output::{OutputBatch, OutputWriter};
    use coordinator_fileformat::{binary_rows, messagepack, value_codec};
    use coordinator_types::{DataType, Row};
    use std::fmt::Write as _;

    let mut values = String::with_capacity(rows * 32);
    let mut csv_names = String::from("id,score,s\n");
    let mut csv_names_and_types = String::from("id,score,s\nInt64,Float64,String\n");
    let mut json = String::with_capacity(rows * 48);
    let mut tsv = String::with_capacity(rows * 32);
    let mut tsv_names = String::from("id\tscore\ts\n");
    let mut tsv_names_and_types = String::from("id\tscore\ts\nInt64\tFloat64\tString\n");
    let mut regexp = String::with_capacity(rows * 48);
    for id in 0..rows {
        let score = (id % 1000) as f64 + 0.25;
        writeln!(values, "({id},{score},'value{id}')").expect("write Values row");
        writeln!(csv_names, "{id},{score},value{id}").expect("write CSV names row");
        writeln!(csv_names_and_types, "{id},{score},value{id}").expect("write CSV names/types row");
        writeln!(
            json,
            "{{\"id\":{id},\"score\":{score},\"s\":\"value{id}\"}}"
        )
        .expect("write json_lines row");
        writeln!(tsv, "{id}\t{score}\tvalue{id}").expect("write TSV row");
        writeln!(tsv_names, "{id}\t{score}\tvalue{id}").expect("write TSV names row");
        writeln!(tsv_names_and_types, "{id}\t{score}\tvalue{id}")
            .expect("write TSV names/types row");
        writeln!(regexp, "id: {id}, score: {score}, s: value{id}").expect("write Regexp row");
    }

    let columns = [
        InputColumn::new("id", DataType::Int64),
        InputColumn::new("score", DataType::Float64),
        InputColumn::new("s", DataType::String),
    ];
    let options = FormatOptions::default();
    let mut binary = Vec::new();
    let mut binary_names = Vec::new();
    let mut binary_names_and_types = Vec::new();
    let mut message_pack = Vec::new();
    let mut native = Vec::new();
    let mut native_writer = BinaryBlockWriter::new(&mut native);
    for first in (0..rows).step_by(1024) {
        let batch_rows: Vec<Row> = (first..rows.min(first + 1024)).map(benchmark_row).collect();
        let batch = OutputBatch::new(&columns, &batch_rows)
            .expect("sequential benchmark batch")
            .at(first);
        binary_rows::write(batch, false, &mut binary_names).expect("write binary_rows names");
        binary_rows::write(batch, true, &mut binary_names_and_types)
            .expect("write binary_rows names/types");
        messagepack::write(batch, &options, &mut message_pack).expect("write MessagePack");
        native_writer
            .write_batch(batch)
            .expect("write binary_column_blocks benchmark batch");
        for row in &batch_rows {
            for (column, value) in columns.iter().zip(row) {
                value_codec::write_value(&column.data_type, value, &mut binary)
                    .expect("write binary_rows value");
            }
        }
    }
    native_writer
        .finish()
        .expect("finish binary_column_blocks benchmark");
    drop(native_writer);

    for (name, bytes) in [
        ("input.values", values.as_bytes()),
        ("names.csv", csv_names.as_bytes()),
        ("names_and_types.csv", csv_names_and_types.as_bytes()),
        ("input.json", json.as_bytes()),
        ("input.tsv", tsv.as_bytes()),
        ("names.tsv", tsv_names.as_bytes()),
        ("names_and_types.tsv", tsv_names_and_types.as_bytes()),
        ("input.regexp", regexp.as_bytes()),
        ("input.rowbinary", binary.as_slice()),
        ("names.rowbinary", binary_names.as_slice()),
        (
            "names_and_types.rowbinary",
            binary_names_and_types.as_slice(),
        ),
        ("input.msgpack", message_pack.as_slice()),
        ("input.native", native.as_slice()),
    ] {
        std::fs::write(root.join("user_files").join(name), bytes)
            .expect("write sequential fixture");
    }
}

fn arrow_fixtures(rows: usize) -> (Vec<u8>, Vec<u8>, Vec<u8>) {
    use coordinator_arrow::{FileWriter, ParquetWriter, StreamWriter};
    use coordinator_fileformat::input::InputColumn;
    use coordinator_fileformat::options::{ArrowCompression, FormatOptions, ParquetCompression};
    use coordinator_fileformat::output::{OutputBatch, OutputWriter};
    use coordinator_types::{DataType, Row};

    let columns = vec![
        InputColumn::new("id", DataType::Int64),
        InputColumn::new("score", DataType::Float64),
        InputColumn::new("s", DataType::String),
    ];
    let options = FormatOptions {
        arrow_compression: ArrowCompression::None,
        parquet_compression: ParquetCompression::None,
        parquet_rows_per_group: 1024,
        ..Default::default()
    };
    let batches = (0..rows)
        .step_by(1024)
        .map(|first| {
            (first..rows.min(first + 1024))
                .map(benchmark_row)
                .collect::<Vec<Row>>()
        })
        .collect::<Vec<_>>();
    let mut stream = Vec::new();
    let mut writer =
        StreamWriter::new(&mut stream, &columns, &options).expect("create arrow_stream writer");
    for rows in &batches {
        writer
            .write_batch(OutputBatch::new(&columns, rows).expect("arrow_stream benchmark batch"))
            .expect("write arrow_stream benchmark batch");
    }
    writer.finish().expect("finish arrow_stream benchmark");

    let mut file = std::io::Cursor::new(Vec::new());
    let mut writer =
        FileWriter::new(&mut file, &columns, &options).expect("create Arrow file writer");
    for rows in &batches {
        writer
            .write_batch(OutputBatch::new(&columns, rows).expect("Arrow benchmark batch"))
            .expect("write Arrow benchmark batch");
    }
    writer.finish().expect("finish Arrow benchmark");

    let mut parquet = Vec::new();
    let mut writer =
        ParquetWriter::new(&mut parquet, &columns, &options).expect("create Parquet writer");
    for rows in &batches {
        writer
            .write_batch(OutputBatch::new(&columns, rows).expect("Parquet benchmark batch"))
            .expect("write Parquet benchmark batch");
    }
    writer.finish().expect("finish Parquet benchmark");
    drop(writer);
    (stream, file.into_inner(), parquet)
}

/** Build equivalent two-element-row C and Fortran NPY fixtures without a Python dependency. */
fn npy_fixtures(rows: usize) -> (Vec<u8>, Vec<u8>) {
    use coordinator_fileformat::input::InputColumn;
    use coordinator_fileformat::npy::NpyWriter;
    use coordinator_fileformat::output::{OutputBatch, OutputWriter};
    use coordinator_types::{DataType, Row, Value};

    let columns = vec![InputColumn::new("array", DataType::array(DataType::Int64))];
    let mut c_order = Vec::new();
    let mut writer = NpyWriter::new(&mut c_order).expect("create numpy writer");
    for first in (0..rows).step_by(1024) {
        let rows: Vec<Row> = (first..rows.min(first + 1024))
            .map(|id| {
                vec![Value::Array(
                    vec![Value::Int64(id as i64), Value::Int64((id % 1000) as i64)].into(),
                )]
            })
            .collect();
        writer
            .write_batch(OutputBatch::new(&columns, &rows).expect("numpy benchmark batch"))
            .expect("write numpy benchmark batch");
    }
    writer.finish().expect("finish numpy benchmark fixture");
    drop(writer);

    let mut fortran = c_order.clone();
    let false_order = fortran
        .windows(5)
        .position(|window| window == b"False")
        .expect("numpy C-order header");
    fortran[false_order..false_order + 5].copy_from_slice(b"True ");
    let row_bytes = 2 * size_of::<i64>();
    let payload = fortran.len() - rows * row_bytes;
    for row in 0..rows {
        let source = payload + row * row_bytes;
        let (identifier, score) = c_order[source..source + row_bytes].split_at(size_of::<i64>());
        let first = payload + row * size_of::<i64>();
        let second = payload + (rows + row) * size_of::<i64>();
        fortran[first..first + size_of::<i64>()].copy_from_slice(identifier);
        fortran[second..second + size_of::<i64>()].copy_from_slice(score);
    }
    (c_order, fortran)
}
