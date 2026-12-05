/*! Committed binary fixtures and their producer metadata; no generator runs in Cargo. */

use sha2::{Digest, Sha256};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fixture {
    pub name: &'static str,
    pub producer: &'static str,
    pub format: &'static str,
    pub structure: &'static str,
    pub rows: u64,
    pub sha256: &'static str,
}

impl Fixture {
    pub fn bytes(self) -> &'static [u8] {
        match self.name {
            "empty.csvwithnamesandtypes" => include_bytes!("empty.csvwithnamesandtypes"),
            "empty.rowbinarywithnames" => include_bytes!("empty.rowbinarywithnames"),
            "empty.rowbinarywithnamesandtypes" => {
                include_bytes!("empty.rowbinarywithnamesandtypes")
            }
            "empty.tabseparatedwithnames" => include_bytes!("empty.tabseparatedwithnames"),
            "empty.tabseparatedwithnamesandtypes" => {
                include_bytes!("empty.tabseparatedwithnamesandtypes")
            }
            "nested.csvwithnamesandtypes" => include_bytes!("nested.csvwithnamesandtypes"),
            "nested.rowbinarywithnames" => include_bytes!("nested.rowbinarywithnames"),
            "nested.rowbinarywithnamesandtypes" => {
                include_bytes!("nested.rowbinarywithnamesandtypes")
            }
            "nested.tabseparatedwithnames" => include_bytes!("nested.tabseparatedwithnames"),
            "multi.native" => include_bytes!("multi.native"),
            "nested.tabseparatedwithnamesandtypes" => {
                include_bytes!("nested.tabseparatedwithnamesandtypes")
            }
            "reordered.csvwithnamesandtypes" => include_bytes!("reordered.csvwithnamesandtypes"),
            "reordered.rowbinarywithnames" => include_bytes!("reordered.rowbinarywithnames"),
            "reordered.rowbinarywithnamesandtypes" => {
                include_bytes!("reordered.rowbinarywithnamesandtypes")
            }
            "reordered.tabseparatedwithnames" => include_bytes!("reordered.tabseparatedwithnames"),
            "reordered.tabseparatedwithnamesandtypes" => {
                include_bytes!("reordered.tabseparatedwithnamesandtypes")
            }
            "simple.arrow" => include_bytes!("simple.arrow"),
            "simple.arrowstream" => include_bytes!("simple.arrowstream"),
            "empty.arrow" => include_bytes!("empty.arrow"),
            "empty.arrowstream" => include_bytes!("empty.arrowstream"),
            "reordered.arrow" => include_bytes!("reordered.arrow"),
            "reordered.arrowstream" => include_bytes!("reordered.arrowstream"),
            "missing.arrow" => include_bytes!("missing.arrow"),
            "missing.arrowstream" => include_bytes!("missing.arrowstream"),
            "dictionary.arrow" => include_bytes!("dictionary.arrow"),
            "dictionary.arrowstream" => include_bytes!("dictionary.arrowstream"),
            "nested.arrow" => include_bytes!("nested.arrow"),
            "nested.arrowstream" => include_bytes!("nested.arrowstream"),
            "types.arrow" => include_bytes!("types.arrow"),
            "types.arrowstream" => include_bytes!("types.arrowstream"),
            "reference_simple.arrow" => include_bytes!("reference_simple.arrow"),
            "reference_simple.arrowstream" => include_bytes!("reference_simple.arrowstream"),
            "reference_reordered.arrow" => include_bytes!("reference_reordered.arrow"),
            "reference_reordered.arrowstream" => {
                include_bytes!("reference_reordered.arrowstream")
            }
            "reference_empty.arrow" => include_bytes!("reference_empty.arrow"),
            "reference_empty.arrowstream" => include_bytes!("reference_empty.arrowstream"),
            "reference_nested.arrow" => include_bytes!("reference_nested.arrow"),
            "reference_nested.arrowstream" => include_bytes!("reference_nested.arrowstream"),
            "reference_types.arrow" => include_bytes!("reference_types.arrow"),
            "reference_types.arrowstream" => include_bytes!("reference_types.arrowstream"),
            "reference_scalars.arrow" => include_bytes!("reference_scalars.arrow"),
            "reference_scalars.arrowstream" => include_bytes!("reference_scalars.arrowstream"),
            "reference_multi.arrow" => include_bytes!("reference_multi.arrow"),
            "reference_multi.arrowstream" => include_bytes!("reference_multi.arrowstream"),
            "reference_dictionary.arrow" => include_bytes!("reference_dictionary.arrow"),
            "reference_dictionary.arrowstream" => {
                include_bytes!("reference_dictionary.arrowstream")
            }
            "simple.csvwithnamesandtypes" => include_bytes!("simple.csvwithnamesandtypes"),
            "simple.parquet" => include_bytes!("simple.parquet"),
            "simple_gzip.parquet" => include_bytes!("simple_gzip.parquet"),
            "simple_zstd.parquet" => include_bytes!("simple_zstd.parquet"),
            "simple_snappy.parquet" => include_bytes!("simple_snappy.parquet"),
            "mixed_snappy.parquet" => include_bytes!("mixed_snappy.parquet"),
            "empty.parquet" => include_bytes!("empty.parquet"),
            "reordered.parquet" => include_bytes!("reordered.parquet"),
            "missing.parquet" => include_bytes!("missing.parquet"),
            "nested.parquet" => include_bytes!("nested.parquet"),
            "types.parquet" => include_bytes!("types.parquet"),
            "scalars.parquet" => include_bytes!("scalars.parquet"),
            "reference_simple.parquet" => include_bytes!("reference_simple.parquet"),
            "reference_reordered.parquet" => include_bytes!("reference_reordered.parquet"),
            "reference_empty.parquet" => include_bytes!("reference_empty.parquet"),
            "reference_nested.parquet" => include_bytes!("reference_nested.parquet"),
            "reference_types.parquet" => include_bytes!("reference_types.parquet"),
            "reference_multi.parquet" => include_bytes!("reference_multi.parquet"),
            "simple.msgpack" => include_bytes!("simple.msgpack"),
            "python_widths.msgpack" => include_bytes!("python_widths.msgpack"),
            "python_nested.msgpack" => include_bytes!("python_nested.msgpack"),
            "python_uuid_ext.msgpack" => include_bytes!("python_uuid_ext.msgpack"),
            "python_uuid_string.msgpack" => include_bytes!("python_uuid_string.msgpack"),
            "reference_simple.msgpack" => include_bytes!("reference_simple.msgpack"),
            "reference_nested.msgpack" => include_bytes!("reference_nested.msgpack"),
            "reference_types.msgpack" => include_bytes!("reference_types.msgpack"),
            "reference_scalars.msgpack" => include_bytes!("reference_scalars.msgpack"),
            "reference_uuid_string.msgpack" => {
                include_bytes!("reference_uuid_string.msgpack")
            }
            "simple.npy" => include_bytes!("simple.npy"),
            "v2.npy" => include_bytes!("v2.npy"),
            "v3.npy" => include_bytes!("v3.npy"),
            "big_endian.npy" => include_bytes!("big_endian.npy"),
            "big_endian_float.npy" => include_bytes!("big_endian_float.npy"),
            "nested.npy" => include_bytes!("nested.npy"),
            "fortran.npy" => include_bytes!("fortran.npy"),
            "empty.npy" => include_bytes!("empty.npy"),
            "empty_inner.npy" => include_bytes!("empty_inner.npy"),
            "object.npy" => include_bytes!("object.npy"),
            "int8.npy" => include_bytes!("int8.npy"),
            "int16.npy" => include_bytes!("int16.npy"),
            "int64.npy" => include_bytes!("int64.npy"),
            "uint8.npy" => include_bytes!("uint8.npy"),
            "uint16.npy" => include_bytes!("uint16.npy"),
            "uint32.npy" => include_bytes!("uint32.npy"),
            "uint64.npy" => include_bytes!("uint64.npy"),
            "float32.npy" => include_bytes!("float32.npy"),
            "float64.npy" => include_bytes!("float64.npy"),
            "bool.npy" => include_bytes!("bool.npy"),
            "reference_auto.protobuf" => include_bytes!("reference_auto.protobuf"),
            "reference_simple.protobuf" => include_bytes!("reference_simple.protobuf"),
            "reference_auto_complex.protobuf" => {
                include_bytes!("reference_auto_complex.protobuf")
            }
            "reference_complex2.protobuf" => include_bytes!("reference_complex2.protobuf"),
            "reference_complex3.protobuf" => include_bytes!("reference_complex3.protobuf"),
            "complex2.protobuf" => include_bytes!("complex2.protobuf"),
            "complex3.protobuf" => include_bytes!("complex3.protobuf"),
            "unknown.protobuf" => include_bytes!("unknown.protobuf"),
            "simple.protobuf" => include_bytes!("simple.protobuf"),
            "simple.rowbinary" => include_bytes!("simple.rowbinary"),
            "simple.rowbinarywithnames" => include_bytes!("simple.rowbinarywithnames"),
            "simple.rowbinarywithnamesandtypes" => {
                include_bytes!("simple.rowbinarywithnamesandtypes")
            }
            "simple.native" => include_bytes!("simple.native"),
            "simple.tabseparatedwithnames" => include_bytes!("simple.tabseparatedwithnames"),
            "simple.tabseparatedwithnamesandtypes" => {
                include_bytes!("simple.tabseparatedwithnamesandtypes")
            }
            "scalars.csvwithnamesandtypes" => include_bytes!("scalars.csvwithnamesandtypes"),
            "scalars.rowbinarywithnames" => include_bytes!("scalars.rowbinarywithnames"),
            "scalars.rowbinarywithnamesandtypes" => {
                include_bytes!("scalars.rowbinarywithnamesandtypes")
            }
            "scalars.tabseparatedwithnames" => include_bytes!("scalars.tabseparatedwithnames"),
            "scalars.tabseparatedwithnamesandtypes" => {
                include_bytes!("scalars.tabseparatedwithnamesandtypes")
            }
            "types.csvwithnamesandtypes" => include_bytes!("types.csvwithnamesandtypes"),
            "types.rowbinarywithnames" => include_bytes!("types.rowbinarywithnames"),
            "types.rowbinarywithnamesandtypes" => {
                include_bytes!("types.rowbinarywithnamesandtypes")
            }
            "types.tabseparatedwithnames" => include_bytes!("types.tabseparatedwithnames"),
            "types.tabseparatedwithnamesandtypes" => {
                include_bytes!("types.tabseparatedwithnamesandtypes")
            }
            other => panic!("unknown binary fixture {other}"),
        }
    }
}

pub fn manifest() -> Vec<Fixture> {
    include_str!("manifest.tsv")
        .lines()
        .skip(1)
        .filter(|line| !line.is_empty())
        .map(|line| {
            let fields: Vec<_> = line.split('\t').collect();
            assert_eq!(fields.len(), 6, "malformed fixture manifest row: {line}");
            Fixture {
                name: fields[0],
                producer: fields[1],
                format: fields[2],
                structure: fields[3],
                rows: fields[4].parse().unwrap(),
                sha256: fields[5],
            }
        })
        .collect()
}

pub fn fixture(name: &str) -> Fixture {
    manifest()
        .into_iter()
        .find(|fixture| fixture.name == name)
        .unwrap_or_else(|| panic!("missing binary fixture {name}"))
}

#[test]
fn manifest_covers_every_committed_binary_with_its_provenance() {
    let fixtures = manifest();
    assert_eq!(fixtures.len(), 119);
    for fixture in fixtures {
        assert!(!fixture.producer.is_empty());
        assert!(!fixture.format.is_empty());
        assert!(!fixture.structure.is_empty());
        let expected_rows = if matches!(fixture.name, "empty.npy" | "object.npy") {
            0
        } else if fixture.name.ends_with(".npy") {
            2
        } else if fixture.name.starts_with("empty.") || fixture.name.starts_with("reference_empty.")
        {
            0
        } else if matches!(fixture.name, "dictionary.arrow" | "dictionary.arrowstream") {
            3
        } else if fixture.name.starts_with("reference_multi.")
            || fixture.name.starts_with("reference_dictionary.")
            || fixture.name.starts_with("reference_simple.")
            || fixture.name.starts_with("reference_reordered.")
        {
            2
        } else if fixture.name.starts_with("nested.")
            || fixture.name.starts_with("types.")
            || fixture.name.starts_with("scalars.")
            || fixture.name.starts_with("python_")
            || fixture.name == "unknown.protobuf"
            || (fixture.name.starts_with("reference_")
                && fixture.name != "reference_simple.msgpack"
                && !fixture.name.ends_with(".protobuf"))
        {
            1
        } else {
            2
        };
        assert_eq!(fixture.rows, expected_rows, "{}", fixture.name);
        assert_eq!(fixture.sha256.len(), 64);
        assert!(!fixture.bytes().is_empty(), "{}", fixture.name);
        assert_eq!(
            format!("{:x}", Sha256::digest(fixture.bytes())),
            fixture.sha256
        );
    }
    assert!(fixture("simple.rowbinary").producer.contains("26.8.34.13"));
    assert!(fixture("simple.arrow").producer.contains("pyarrow"));
    assert!(fixture("simple.npy").producer.contains("numpy"));
    assert!(fixture("simple.msgpack").producer.contains("msgpack"));
    assert!(fixture("simple.protobuf").producer.contains("protoc"));
    assert!(fixture("complex2.protobuf").producer.contains("protoc"));
    assert!(fixture("complex3.protobuf").producer.contains("protoc"));
    assert!(
        fixture("reference_simple.protobuf")
            .producer
            .contains("26.8.34.13")
    );
    assert!(
        fixture("reference_auto.protobuf")
            .producer
            .contains("26.8.34.13")
    );
}
