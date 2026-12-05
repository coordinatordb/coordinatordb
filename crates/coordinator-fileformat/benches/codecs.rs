/*! RowBinary encode/decode throughput over typed rows. */
use std::hint::black_box;
use std::time::Instant;

use coordinator_fileformat::value_codec::{read_value, write_value};
use coordinator_types::{DataType, Value};

/** Rows per pass. */
const ROWS: usize = 200_000;

/** Passes per measurement; the fastest counts. */
const PASSES: usize = 5;

/** The nanoseconds per row of the fastest of [`PASSES`] runs of `pass` over [`ROWS`] rows. */
fn per_row(mut pass: impl FnMut()) -> f64 {
    (0..PASSES)
        .map(|_| {
            let start = Instant::now();
            pass();
            start.elapsed().as_nanos() as f64 / ROWS as f64
        })
        .fold(f64::INFINITY, f64::min)
}

fn main() {
    let names = [
        "UInt64",
        "String",
        "Float64",
        "Nullable(Int64)",
        "String",
        "UInt8",
    ];
    let types: Vec<DataType> = names
        .iter()
        .map(|name| DataType::from_name(name).unwrap())
        .collect();
    let values: Vec<Vec<Value>> = (0..ROWS)
        .map(|i| {
            vec![
                Value::UInt64(i as u64),
                Value::string(format!("user {i}")),
                Value::Float64(i as f64),
                if i % 2 == 0 {
                    Value::Null
                } else {
                    Value::Int64(-(i as i64))
                },
                Value::string(format!("user.{i}@example.com")),
                Value::UInt64((i % 2) as u64),
            ]
        })
        .collect();
    let mut rows = Vec::with_capacity(ROWS);
    let encode = per_row(|| {
        rows.clear();
        for row in &values {
            let mut bytes = Vec::with_capacity(64);
            for (ty, value) in types.iter().zip(row) {
                write_value(ty, value, &mut bytes).unwrap();
            }
            rows.push(bytes);
        }
    });
    let decode = per_row(|| {
        for row in &rows {
            let mut bytes = row.as_slice();
            for ty in &types {
                black_box(read_value(ty, &mut bytes).unwrap());
            }
        }
    });
    println!("{ROWS} rows of ({})", names.join(", "));
    println!("encode, ns/row: {encode:.1}");
    println!("decode, ns/row: {decode:.1}");
    println!(
        "bytes/row: {:.1}",
        rows.iter().map(Vec::len).sum::<usize>() as f64 / ROWS as f64
    );
}
