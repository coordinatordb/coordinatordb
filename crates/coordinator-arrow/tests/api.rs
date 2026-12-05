/*! arrow-rs 60.1 streaming and seekable-file API spike with independent fixtures. */

use std::io::{Seek, SeekFrom};
use std::sync::Arc;

use arrow::array::{Array, Int32Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::ipc::reader::{FileReader, StreamReader};
use arrow::ipc::writer::{FileWriter, StreamWriter};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

fn fixture_batches() -> (Arc<Schema>, Vec<RecordBatch>) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("name", DataType::Utf8, true),
    ]));
    let batches = [(1, Some("one")), (2, None)]
        .into_iter()
        .map(|(id, name)| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(vec![id])),
                    Arc::new(StringArray::from(vec![name])),
                ],
            )
            .unwrap()
        })
        .collect();
    (schema, batches)
}

fn assert_batches(batches: &[RecordBatch]) {
    assert_eq!(batches.len(), 2);
    for (index, batch) in batches.iter().enumerate() {
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.num_columns(), 2);
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(ids.value(0), index as i32 + 1);
        if index == 0 {
            assert_eq!(names.value(0), "one");
        } else {
            assert!(names.is_null(0));
        }
    }
}

#[test]
fn arrow_ipc_stream_round_trip_is_incremental() {
    let (schema, batches) = fixture_batches();
    let mut file = tempfile::tempfile().unwrap();
    {
        let mut writer = StreamWriter::try_new(&mut file, &schema).unwrap();
        for batch in &batches {
            writer.write(batch).unwrap();
        }
        writer.finish().unwrap();
    }
    file.seek(SeekFrom::Start(0)).unwrap();
    let mut reader = StreamReader::try_new(&mut file, None).unwrap();
    let first = reader.next().unwrap().unwrap();
    assert_eq!(first.num_rows(), 1);
    let second = reader.next().unwrap().unwrap();
    assert!(reader.next().is_none());
    assert_batches(&[first, second]);
}

#[test]
fn arrow_ipc_file_round_trip_uses_a_seekable_file() {
    let (schema, batches) = fixture_batches();
    let mut file = tempfile::tempfile().unwrap();
    {
        let mut writer = FileWriter::try_new(&mut file, &schema).unwrap();
        for batch in &batches {
            writer.write(batch).unwrap();
        }
        writer.finish().unwrap();
    }
    file.seek(SeekFrom::Start(0)).unwrap();
    let reader = FileReader::try_new(&mut file, None).unwrap();
    let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
    assert_batches(&batches);
}

#[test]
fn parquet_round_trip_reads_bounded_record_batches() {
    let (schema, batches) = fixture_batches();
    let mut file = tempfile::NamedTempFile::new().unwrap();
    {
        let mut writer = ArrowWriter::try_new(file.as_file_mut(), schema, None).unwrap();
        for batch in &batches {
            writer.write(batch).unwrap();
        }
        writer.close().unwrap();
    }
    let builder = ParquetRecordBatchReaderBuilder::try_new(file.reopen().unwrap()).unwrap();
    assert_eq!(builder.metadata().num_row_groups(), 1);
    let reader = builder.with_batch_size(1).build().unwrap();
    let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
    assert_batches(&batches);
}

#[test]
fn pyarrow_ipc_and_parquet_fixtures_are_independently_readable() {
    let arrow = FileReader::try_new(
        std::io::Cursor::new(include_bytes!(
            "../../coordinator/tests/golden/formats/simple.arrow"
        )),
        None,
    )
    .unwrap();
    assert_batches(&arrow.collect::<Result<Vec<_>, _>>().unwrap());

    let stream = StreamReader::try_new(
        std::io::Cursor::new(include_bytes!(
            "../../coordinator/tests/golden/formats/simple.arrowstream"
        )),
        None,
    )
    .unwrap();
    assert_batches(&stream.collect::<Result<Vec<_>, _>>().unwrap());

    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(
        file.path(),
        include_bytes!("../../coordinator/tests/golden/formats/simple.parquet"),
    )
    .unwrap();
    let parquet = ParquetRecordBatchReaderBuilder::try_new(file.reopen().unwrap()).unwrap();
    let batches = parquet
        .with_batch_size(1)
        .build()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_batches(&batches);
}
