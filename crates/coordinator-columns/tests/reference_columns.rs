/*!
 * Complete Native streams against the engine: every case of `golden/columns.cases` was run
 * by the reference engine (26.8) (`golden/gen.sh`), which wrote its column in the Native format
 * (`NAME.native`) and as text (`NAME.tsv`). The block decoder reads every stream one byte
 * at a time, and the block writer must reproduce the exact the engine bytes.
 */

use std::path::PathBuf;

use coordinator_columns::{BinaryBlockDecoder, BinaryBlockWriter};
use coordinator_fileformat::input::InputConfig;
use coordinator_fileformat::output::{OutputBatch, OutputWriter};
use coordinator_types::{TextStyle, write_text};

/** The names of the golden cases, in file order. */
fn cases() -> Vec<&'static str> {
    include_str!("golden/columns.cases")
        .lines()
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .map(|l| l.split('\t').next().expect("a case name"))
        .collect()
}

fn golden(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden")
        .join(name)
}

#[test]
fn complete_native_streams_match_reference() {
    let mut failures = Vec::new();
    for name in cases() {
        let native = std::fs::read(golden(&format!("{name}.native"))).unwrap();
        let tsv = std::fs::read(golden(&format!("{name}.tsv"))).unwrap();
        let mut decoder = BinaryBlockDecoder::infer(InputConfig::default());
        let result = (|| {
            let mut rows = Vec::new();
            for byte in &native {
                rows.extend(decoder.push(&[*byte])?);
            }
            rows.extend(decoder.finish()?);
            coordinator_types::Result::Ok(rows)
        })();
        let rows = match result {
            Ok(rows) => rows,
            Err(error) => {
                failures.push(format!("{name}: decode: {}", error.message()));
                continue;
            }
        };
        let Some(schema) = decoder.schema().cloned() else {
            failures.push(format!("{name}: no schema"));
            continue;
        };
        let mut encoded = Vec::new();
        let result = (|| {
            let mut writer = BinaryBlockWriter::new(&mut encoded);
            writer.write_batch(OutputBatch::new(&schema, &rows)?)?;
            writer.finish()
        })();
        if let Err(error) = result {
            failures.push(format!("{name}: encode: {}", error.message()));
        } else if encoded != native {
            failures.push(format!(
                "{name}: encoded {encoded:02x?}\n  the reference {native:02x?}"
            ));
        }
        let mut text = Vec::new();
        for row in &rows {
            write_text(&schema[0].data_type, &row[0], TextStyle::Escaped, &mut text);
            text.push(b'\n');
        }
        if text != tsv {
            failures.push(format!(
                "{name}: decoded\n{}\n  the reference\n{}",
                String::from_utf8_lossy(&text),
                String::from_utf8_lossy(&tsv)
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn multi_column_multi_block_stream_matches_reference() {
    let native = std::fs::read(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../coordinator/tests/golden/formats/multi.native"),
    )
    .unwrap();
    let mut decoder = BinaryBlockDecoder::infer(InputConfig::default());
    let mut rows = Vec::new();
    for byte in &native {
        rows.extend(decoder.push(&[*byte]).unwrap());
    }
    rows.extend(decoder.finish().unwrap());
    assert_eq!(rows.len(), 2);
    let schema = decoder.schema().unwrap().clone();

    let mut encoded = Vec::new();
    let mut writer = BinaryBlockWriter::new(&mut encoded);
    for row in &rows {
        writer
            .write_batch(OutputBatch::new(&schema, std::slice::from_ref(row)).unwrap())
            .unwrap();
    }
    writer.finish().unwrap();
    assert_eq!(encoded, native);
}
