use coordinator::{Connection, ErrorCode, Row, Value};
use coordinator_fileformat::output::CountingSink;
use coordinator_output::{FnBatchSource, Format, OwnedBatch, Style, schema};

fn drain(
    db: &mut Connection,
    sql: &str,
) -> coordinator::Result<(Vec<String>, Vec<coordinator::DataType>, Vec<Row>)> {
    let mut stream = db.query_stream(sql)?;
    let metadata = stream.metadata().clone();
    let mut rows = Vec::new();
    while let Some(batch) = stream.next_batch()? {
        rows.extend(batch.rows);
    }
    Ok((metadata.columns, metadata.types, rows))
}

fn render(db: &mut Connection, sql: &str, format: Format) -> coordinator::Result<usize> {
    let mut stream = db.query_stream(sql)?;
    let metadata = stream.metadata().clone();
    let schema = schema(&metadata.columns, &metadata.types);
    let mut source = FnBatchSource::new(schema, || {
        stream.next_batch().map(|batch| {
            batch.map(|batch| OwnedBatch {
                first_row: batch.first_row,
                rows: batch.rows,
            })
        })
    });
    let mut discard = std::io::sink();
    let mut sink = CountingSink::new(&mut discard);
    let summary = coordinator_output::render(
        &mut source,
        format,
        Style::Plain,
        &metadata.format_options,
        &mut sink,
    )?;
    assert_eq!(summary.rows, 3_000_000);
    Ok(sink.written())
}

#[test]
fn streamed_rows_match_collected_rows_across_batches_and_types() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE items(id UInt64, name Nullable(String), tags Array(UInt8));\
         INSERT INTO items SELECT number, if(number % 3 = 0, NULL, to_string(number)), [to_uint8(number % 251)] FROM numbers(2050)",
    )
    .unwrap();
    let sql = "SELECT id, name, tags FROM items ORDER BY id";
    let collected = db.query(sql).unwrap();
    let (columns, types, rows) = drain(&mut db, sql).unwrap();
    assert_eq!(columns, collected.columns);
    assert_eq!(types, collected.types);
    assert_eq!(rows, collected.rows);

    let mut stream = db.query_stream("SELECT number FROM numbers(2050)").unwrap();
    let mut positions = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        assert!(batch.rows.len() <= 1024);
        positions.push((batch.first_row, batch.rows.len()));
    }
    assert_eq!(positions, [(0, 1024), (1024, 1024), (2048, 2)]);
    assert!(stream.next_batch().unwrap().is_none());
}

#[test]
fn stream_reports_format_and_supports_empty_and_non_select_statements() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(x UInt64)").unwrap();
    {
        let mut stream = db
            .query_stream("SELECT x FROM t FORMAT json_lines")
            .unwrap();
        assert_eq!(
            stream.metadata().output_format.as_deref(),
            Some("json_lines")
        );
        assert!(stream.next_batch().unwrap().is_none());
    }
    let mut insert = db
        .query_stream("INSERT INTO t SELECT number FROM numbers(3)")
        .unwrap();
    while let Some(batch) = insert.next_batch().unwrap() {
        assert!(batch.rows.is_empty());
    }
    drop(insert);
    assert_eq!(
        db.query("SELECT x FROM t ORDER BY x").unwrap().rows.len(),
        3
    );
    let error = db.query_stream("SELECT 1; SELECT 2").err().unwrap();
    assert_eq!(error.error_code(), ErrorCode::SyntaxError);
}

#[test]
fn late_errors_keep_their_code_and_leave_the_connection_reusable() {
    let mut db = Connection::open_in_memory().unwrap();
    let mut stream = db
        .query_stream("SELECT 1 % (number - 70000) FROM numbers(80000)")
        .unwrap();
    let first = stream.next_batch().unwrap().unwrap();
    assert_eq!(first.rows.len(), 1024);
    let error = loop {
        match stream.next_batch() {
            Ok(Some(_)) => {}
            Ok(None) => panic!("expected division by zero"),
            Err(error) => break error,
        }
    };
    assert_eq!(error.error_code(), ErrorCode::IllegalDivision);
    drop(stream);
    assert_eq!(db.query("SELECT 42").unwrap().rows, [[Value::UInt64(42)]]);

    let error = db.query_stream("SELECT * FROM missing").err().unwrap();
    assert_eq!(error.error_code(), ErrorCode::UnknownTable);
}

#[test]
fn dropping_a_stream_removes_its_automatic_process_registration() {
    let mut db = Connection::open_in_memory().unwrap();
    let sql = "SELECT number FROM numbers(100000000)";
    let mut stream = db.query_stream(sql).unwrap();
    let _batch = stream.next_batch().unwrap();
    let mut observer = Connection::open_in_memory().unwrap();
    let process_sql =
        format!("SELECT count() FROM system.running_queries WHERE query_text = '{sql}'");
    assert_eq!(
        observer.query(&process_sql).unwrap().rows[0][0],
        Value::UInt64(1)
    );
    drop(stream);
    assert_eq!(
        observer.query(&process_sql).unwrap().rows[0][0],
        Value::UInt64(0)
    );
}

#[test]
fn cancellation_stops_a_stream_between_pulls() {
    let sql = "SELECT sum(number) FROM numbers(100000000)";
    let worker = std::thread::spawn(move || {
        let mut db = Connection::open_in_memory().unwrap();
        let mut stream = db.query_stream(sql).unwrap();
        while let Some(_batch) = stream.next_batch()? {}
        coordinator::Result::Ok(())
    });
    let mut observer = Connection::open_in_memory().unwrap();
    let process_sql =
        format!("SELECT query_id FROM system.running_queries WHERE query_text = '{sql}'");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let id = loop {
        let result = observer.query(&process_sql).unwrap();
        if let Some(row) = result.rows.first() {
            let id = std::str::from_utf8(row[0].as_bytes().unwrap()).unwrap();
            break coordinator::QueryId::from_bits(coordinator_types::parse_uuid(id).unwrap());
        }
        assert!(std::time::Instant::now() < deadline, "query did not start");
        std::thread::sleep(std::time::Duration::from_millis(5));
    };
    assert!(observer.cancel_query(id));
    let error = worker.join().unwrap().unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::QueryWasCancelled);
}

#[test]
fn read_only_streams_reject_writes_by_parsed_statement() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(x UInt64)").unwrap();
    let mut stream = db.query_stream_readonly("SHOW TABLES").unwrap();
    assert!(stream.next_batch().unwrap().is_some());
    while stream.next_batch().unwrap().is_some() {}
    drop(stream);
    for sql in [
        "INSERT INTO t VALUES (1)",
        "INSERT INTO t FORMAT csv 1\n",
        "CREATE TABLE other(x UInt64)",
        "SET max_query_time = 1",
    ] {
        let error = db.query_stream_readonly(sql).err().unwrap();
        assert_eq!(error.error_code(), ErrorCode::ReadOnly, "{sql}");
    }
    assert_eq!(
        db.query("SELECT count() FROM t").unwrap().rows,
        [[Value::UInt64(0)]]
    );
}

#[test]
fn transport_cancellation_before_registration_is_not_lost() {
    let mut db = Connection::open_in_memory().unwrap();
    let cancellation = coordinator::QueryCancellation::default();
    cancellation.cancel();
    db.begin_query(
        coordinator::QueryId::random(),
        coordinator::ClientInfo::default(),
        cancellation,
    );
    let mut stream = db
        .query_stream("SELECT sum(number) FROM numbers(1000000)")
        .unwrap();
    let error = stream.next_batch().unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::QueryWasCancelled);
    drop(stream);
    db.finish_query();
}

#[test]
fn large_output_streams_beyond_the_native_frame_limit_with_less_query_memory() {
    let mut db = Connection::open_in_memory().unwrap();
    let bytes = render(
        &mut db,
        "SELECT number FROM numbers(3000000) SETTINGS max_workers = 1, max_query_memory = 8388608",
        Format::TSV,
    )
    .unwrap();
    assert!(bytes > 16 * 1024 * 1024, "{bytes}");
}

#[test]
fn parsed_streams_match_string_streams_for_select_ddl_dml_and_errors() {
    let mut db = Connection::open_in_memory().unwrap();
    for sql in [
        "CREATE TABLE parsed(id UInt64)",
        "INSERT INTO parsed SELECT number FROM numbers(3)",
    ] {
        let prefix = coordinator_sql::parse_statement_prefix(sql).unwrap();
        let mut stream = db.query_stream_parsed(prefix, sql, false).unwrap();
        while let Some(batch) = stream.next_batch().unwrap() {
            assert!(batch.rows.is_empty());
        }
    }

    let sql = "SELECT id FROM parsed ORDER BY id FORMAT json_lines";
    let expected = drain(&mut db, "SELECT id FROM parsed ORDER BY id").unwrap();
    let prefix = coordinator_sql::parse_statement_prefix(sql).unwrap();
    let mut stream = db.query_stream_parsed(prefix, sql, false).unwrap();
    assert_eq!(
        stream.metadata().output_format.as_deref(),
        Some("json_lines")
    );
    let mut rows = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        rows.extend(batch.rows);
    }
    assert_eq!(rows, expected.2);
    drop(stream);

    let sql = "CREATE TABLE forbidden(id UInt64)";
    let prefix = coordinator_sql::parse_statement_prefix(sql).unwrap();
    let error = db.query_stream_parsed(prefix, sql, true).err().unwrap();
    assert_eq!(error.error_code(), ErrorCode::ReadOnly);

    let sql = "SELECT 1; SELECT 2";
    let prefix = coordinator_sql::parse_statement_prefix(sql).unwrap();
    let error = db.query_stream_parsed(prefix, sql, false).err().unwrap();
    assert_eq!(error.error_code(), ErrorCode::SyntaxError);
}
