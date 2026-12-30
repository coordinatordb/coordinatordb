/*!
 * Storage-layer integration tests for dense column codecs (`StringPacked`, `Rle`,
 * `BitPacked`, `Alp`, `ZstdDict`), automatic packing, `PartMeta` v18, `PartCache`
 * dictionary caching, and reader fast paths (`from_string_dict`, selective decode,
 * RLE null-map bypass).
 */

use std::sync::Arc;

use coordinator_blocks::{BlockHeader, Method, rle_is_all_one, rle_is_all_zero};
use coordinator_catalog::{SortingKey, TableDef};
use coordinator_columns::{ColumnBuffer, ColumnView, RowSelection};
use coordinator_files::{FileStore, MemFiles};
use coordinator_memory::MemoryTracker;
use coordinator_sql::{CodecSpec, Literal, NumberLiteral, NumberValue, Statement, parse};
use coordinator_types::{DataType, ErrorCode, Value};

use crate::cache::PartCache;
use crate::codec::validate_and_resolve_column_codec;
use crate::key::Key;
use crate::part::meta::PartMeta;
use crate::part::reader::PartReader;
use crate::part::writer::PartWriter;
use crate::part::{PartName, dict_file, stream_file};
use crate::settings::Settings;

fn spec(name: &str) -> CodecSpec {
    CodecSpec {
        name: name.to_string(),
        args: Vec::new(),
    }
}

fn spec_i64(name: &str, v: i64) -> CodecSpec {
    CodecSpec {
        name: name.to_string(),
        args: vec![Literal::Number(NumberLiteral {
            text: v.to_string(),
            value: NumberValue::Int64(v),
        })],
    }
}

fn make_table(sql: &str) -> TableDef {
    let Statement::CreateTable(stmt) = &parse(sql).unwrap().statements[0] else {
        unreachable!()
    };
    let mut table = coordinator_catalog::table_def_from_ast(stmt, None).unwrap();
    table.storage.table_id = 42;
    table.storage.engine = crate::ENGINE_NAME.to_string();
    table.storage.sorting_key = Some(SortingKey {
        columns: vec![0],
        primary_len: 1,
    });
    table
}

fn first_block_method(files: &MemFiles, path: &str) -> Method {
    let file = files.open(path).unwrap();
    let len = file.len().unwrap() as usize;
    let mut raw = vec![0u8; len];
    file.read_exact_at(&mut raw, 0).unwrap();
    let header = BlockHeader::read(&raw).unwrap();
    Method::from_byte(header.method).unwrap()
}

#[test]
fn sql_codec_validation_accepts_valid_chains_and_rejects_invalid() {
    let valid_cases: &[(&str, DataType, Vec<CodecSpec>)] = &[
        ("plain_none_str", DataType::String, vec![spec("NONE")]),
        ("plain_lz4_str", DataType::String, vec![spec("LZ4")]),
        (
            "plain_zstd_str",
            DataType::String,
            vec![spec_i64("ZSTD", 3)],
        ),
        (
            "plain_zstd_dict_str",
            DataType::String,
            vec![spec_i64("ZSTD_DICT", 3)],
        ),
        ("standalone_fsst", DataType::String, vec![spec("FSST")]),
        ("standalone_dict", DataType::String, vec![spec("DICT")]),
        (
            "dict_fsst",
            DataType::String,
            vec![spec("DICT"), spec("FSST")],
        ),
        (
            "fsst_lz4",
            DataType::String,
            vec![spec("FSST"), spec("LZ4")],
        ),
        (
            "fsst_zstd",
            DataType::String,
            vec![spec("FSST"), spec_i64("ZSTD", 3)],
        ),
        (
            "dict_zstd_dict",
            DataType::String,
            vec![spec("DICT"), spec("ZSTD_DICT")],
        ),
        (
            "nullable_string_fsst",
            DataType::Nullable(Arc::new(DataType::String)),
            vec![spec("FSST"), spec("NONE")],
        ),
        (
            "array_string_dict",
            DataType::Array(Arc::new(DataType::String)),
            vec![spec("DICT")],
        ),
        ("standalone_rle", DataType::Int64, vec![spec("RLE")]),
        (
            "delta_rle_zstd",
            DataType::Int64,
            vec![spec("DELTA"), spec("RLE"), spec("ZSTD")],
        ),
        (
            "standalone_bitpack",
            DataType::UInt64,
            vec![spec("BITPACK")],
        ),
        (
            "delta_bitpack",
            DataType::DateTime64(3, None),
            vec![spec("DELTA"), spec("BITPACK")],
        ),
        (
            "delta_bitpack_lz4",
            DataType::Int32,
            vec![spec("DELTA"), spec("BITPACK"), spec("LZ4")],
        ),
        ("standalone_alp_f32", DataType::Float32, vec![spec("ALP")]),
        (
            "alp_f64_lz4",
            DataType::Float64,
            vec![spec("ALP"), spec("LZ4")],
        ),
        (
            "nullable_alp",
            DataType::Nullable(Arc::new(DataType::Float64)),
            vec![spec("ALP")],
        ),
        (
            "gorilla_zstd",
            DataType::Float64,
            vec![spec("GORILLA"), spec("ZSTD")],
        ),
        (
            "t64_zstd_dict",
            DataType::UInt64,
            vec![spec("T64"), spec("ZSTD_DICT")],
        ),
    ];
    for (label, ty, specs) in valid_cases {
        assert!(
            validate_and_resolve_column_codec(ty, specs).is_ok(),
            "expected valid codec for {label}"
        );
    }

    let invalid_cases: &[(&str, DataType, Vec<CodecSpec>, ErrorCode)] = &[
        (
            "empty",
            DataType::Int64,
            vec![],
            ErrorCode::InvalidDefinition,
        ),
        (
            "alp_on_int",
            DataType::Int64,
            vec![spec("ALP")],
            ErrorCode::InvalidDefinition,
        ),
        (
            "alp_on_string",
            DataType::String,
            vec![spec("ALP")],
            ErrorCode::InvalidDefinition,
        ),
        (
            "fsst_on_u64",
            DataType::UInt64,
            vec![spec("FSST")],
            ErrorCode::InvalidDefinition,
        ),
        (
            "dict_on_i64",
            DataType::Int64,
            vec![spec("DICT")],
            ErrorCode::InvalidDefinition,
        ),
        (
            "bitpack_on_f64",
            DataType::Float64,
            vec![spec("BITPACK")],
            ErrorCode::InvalidDefinition,
        ),
        (
            "bitpack_on_i128",
            DataType::Int128,
            vec![spec("BITPACK")],
            ErrorCode::InvalidDefinition,
        ),
        (
            "gorilla_on_i64",
            DataType::Int64,
            vec![spec("GORILLA"), spec("LZ4")],
            ErrorCode::InvalidDefinition,
        ),
        (
            "delta_alone",
            DataType::Int64,
            vec![spec("DELTA")],
            ErrorCode::InvalidDefinition,
        ),
        (
            "outer_before_end",
            DataType::String,
            vec![spec("LZ4"), spec("ZSTD")],
            ErrorCode::InvalidDefinition,
        ),
        (
            "outer_before_fsst",
            DataType::String,
            vec![spec("ZSTD"), spec("FSST")],
            ErrorCode::InvalidDefinition,
        ),
        (
            "zstd_dict_level_high",
            DataType::String,
            vec![spec_i64("ZSTD_DICT", 23)],
            ErrorCode::InvalidDefinition,
        ),
        (
            "zstd_dict_level_low",
            DataType::String,
            vec![spec_i64("ZSTD_DICT", -6)],
            ErrorCode::InvalidDefinition,
        ),
        (
            "fsst_with_arg",
            DataType::String,
            vec![spec_i64("FSST", 1)],
            ErrorCode::InvalidDefinition,
        ),
        (
            "unknown_codec",
            DataType::String,
            vec![spec("BOGUS")],
            ErrorCode::UnsupportedFeature,
        ),
    ];
    for (label, ty, specs, code) in invalid_cases {
        let err = validate_and_resolve_column_codec(ty, specs).unwrap_err();
        assert_eq!(
            err.error_code(),
            *code,
            "unexpected error code for {label}: {}",
            err.message()
        );
    }
}

#[test]
fn auto_packing_selects_dense_codecs_and_achieves_strong_ratios() {
    let files = MemFiles::new();
    let table = make_table(
        "CREATE TABLE codec_test(
            id UInt64,
            category String,
            url String,
            price Float64,
            f32_metric Float32,
            ts DateTime64(3),
            flag Bool,
            opt_val Nullable(Int64)
        )",
    );
    let key = Key::of(&table).unwrap();
    let settings = Settings {
        index_step: 1024,
        ..Settings::default()
    };
    let dir = "store/000/00000000-0000-0000-0000-00000000002a/all_1_1_0";
    let mut writer = PartWriter::create(&files, dir, &table, &key, &settings, "default").unwrap();

    let n = 4096usize;
    let categories = [
        "electronics",
        "books",
        "apparel",
        "home_garden",
        "sports",
        "toys",
        "automotive",
        "grocery",
    ];
    let mut cols: Vec<ColumnBuffer> = table
        .columns
        .iter()
        .map(|c| ColumnBuffer::new(&c.data_type))
        .collect();
    // Deterministic PRNG (xorshift64) so category is NOT periodic (avoids string_cycle).
    let mut rng = 0x9e37_79b9_7f4a_7c15u64;
    let mut next_u64 = || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };
    let mut expected_prices = Vec::with_capacity(n);
    for i in 0..n {
        cols[0].push(Value::UInt64(i as u64)).unwrap();
        let cat = categories[(next_u64() as usize) % categories.len()];
        cols[1].push(Value::string(cat)).unwrap();
        let url = format!(
            "https://api.example.com/v2/catalog/items/{}/details?region=us-east-1&fmt=json",
            100_000 + (next_u64() % 900_000)
        );
        cols[2].push(Value::string(&url)).unwrap();
        let price = match i {
            10 => f64::NAN,
            11 => -0.0f64,
            12 => f64::INFINITY,
            13 => f64::NEG_INFINITY,
            14 => f64::from_bits(1), // subnormal
            _ => ((i % 5000) as f64) * 0.25 + 1.99,
        };
        expected_prices.push(price.to_bits());
        cols[3].push(Value::Float64(price)).unwrap();
        let f32_val = if i == 5 {
            -0.0f32
        } else {
            ((next_u64() % 10_000) as f32) * 0.01
        };
        cols[4].push(Value::Float64(f64::from(f32_val))).unwrap();
        cols[5]
            .push(Value::Int64(
                1_700_000_000_000 + (i as i64) * 100 + (next_u64() % 7) as i64,
            ))
            .unwrap();
        cols[6].push(Value::UInt64(((i / 512) % 2) as u64)).unwrap();
        cols[7].push(Value::Int64((i as i64) * 3)).unwrap();
    }
    for g in 0..(n / 1024) {
        let rows: Vec<u32> = ((g * 1024) as u32..((g + 1) * 1024) as u32).collect();
        writer.write_granule(&cols, &rows).unwrap();
    }
    let _finished = writer.finish().unwrap();

    // Verify expected on-disk block methods.
    assert_eq!(
        first_block_method(&files, &format!("{dir}/{}", stream_file("id", ""))),
        Method::Packed,
        "sequential UInt64 primary key must keep progression Packed fast path"
    );
    assert_eq!(
        first_block_method(&files, &format!("{dir}/{}", stream_file("category", ""))),
        Method::StringPacked,
        "low-cardinality non-cyclic strings should auto-pack with StringPacked"
    );
    assert_eq!(
        first_block_method(&files, &format!("{dir}/{}", stream_file("url", ""))),
        Method::StringPacked,
        "URLs should auto-pack with StringPacked (FSST)"
    );
    assert_eq!(
        first_block_method(&files, &format!("{dir}/{}", stream_file("price", ""))),
        Method::Alp,
        "decimal-like prices with IEEE-754 edge cases should auto-pack with ALP"
    );
    assert_eq!(
        first_block_method(&files, &format!("{dir}/{}", stream_file("f32_metric", ""))),
        Method::Alp,
        "Float32 metrics should auto-pack with ALP"
    );
    assert_eq!(
        first_block_method(&files, &format!("{dir}/{}", stream_file("ts", ""))),
        Method::BitPacked,
        "jittered timestamps should auto-pack with FastLanes BitPacked"
    );
    assert_eq!(
        first_block_method(&files, &format!("{dir}/{}", stream_file("flag", ""))),
        Method::Rle,
        "long boolean runs should auto-pack with RLE"
    );
    let null_path = format!("{dir}/{}", stream_file("opt_val", "null"));
    assert_eq!(
        first_block_method(&files, &null_path),
        Method::Rle,
        "all-zero null map should collapse to constant RLE"
    );
    {
        let f = files.open(&null_path).unwrap();
        let mut raw = vec![0u8; f.len().unwrap() as usize];
        f.read_exact_at(&mut raw, 0).unwrap();
        let hdr = BlockHeader::read(&raw).unwrap();
        assert!(rle_is_all_zero(&raw, &hdr).unwrap());
        assert!(!rle_is_all_one(&raw, &hdr).unwrap());
        assert_eq!(raw.len(), 21, "all-zero null map must be 21 bytes on disk");
    }

    // Verify exact bit-for-bit roundtrip & reader fast paths.
    let reader = PartReader::open(&files, dir, &table, &key).unwrap();
    let meta = reader.meta();
    // URLs compressed via StringPacked must achieve >2x compression ratio.
    let url_meta = &meta.columns[2].streams[0];
    assert!(
        url_meta.bytes * 2 < url_meta.uncompressed_bytes,
        "URLs expected >2x ratio: {} -> {}",
        url_meta.uncompressed_bytes,
        url_meta.bytes
    );

    // Direct ColumnBuffer::from_string_dict on category column.
    let mut cat_reader = reader.column(1).unwrap();
    let mut cat_buf = ColumnBuffer::new(&DataType::String);
    cat_reader.read_granule_into(0, &mut cat_buf).unwrap();
    assert!(
        matches!(cat_buf.view().values, ColumnView::Dictionary { .. }),
        "StringPacked::Dict granule should decode directly into Dictionary ColumnBuffer"
    );
    for i in 0..1024 {
        assert_eq!(cat_buf.value(i).unwrap(), cols[1].value(i).unwrap());
    }
    // Appending a second granule into the same buffer must cleanly preserve all rows.
    cat_reader.read_granule_into(1, &mut cat_buf).unwrap();
    assert_eq!(cat_buf.len(), 2048);
    for i in 0..2048 {
        assert_eq!(cat_buf.value(i).unwrap(), cols[1].value(i).unwrap());
    }
    // `push` and `push_default` on a dict-backed plain String buffer must expand to plain
    // strings cleanly instead of inserting into an unpopulated DictionaryIndex.
    let mut dict_push_buf = ColumnBuffer::new(&DataType::String);
    cat_reader.read_granule_into(0, &mut dict_push_buf).unwrap();
    assert!(matches!(
        dict_push_buf.view().values,
        ColumnView::Dictionary { .. }
    ));
    dict_push_buf.push(Value::string("tail_row")).unwrap();
    dict_push_buf.push_default();
    assert_eq!(dict_push_buf.len(), 1026);
    for i in 0..1024 {
        assert_eq!(dict_push_buf.value(i).unwrap(), cols[1].value(i).unwrap());
    }
    assert_eq!(
        dict_push_buf.value(1024).unwrap(),
        Value::string("tail_row")
    );
    assert_eq!(dict_push_buf.value(1025).unwrap(), Value::string(""));

    // Selective sparse decode on FSST URLs across multi-granule block.
    let mut url_reader = reader.column(2).unwrap();
    let sel = RowSelection::indices(vec![0, 17, 511, 1023]);
    let mut sparse_urls = ColumnBuffer::new(&DataType::String);
    assert!(
        url_reader
            .try_read_sparse(2, &sel, &mut sparse_urls)
            .unwrap()
    );
    assert_eq!(sparse_urls.len(), 4);
    for (idx, &row) in [0usize, 17, 511, 1023].iter().enumerate() {
        assert_eq!(
            sparse_urls.value(idx).unwrap(),
            cols[2].value(2048 + row).unwrap()
        );
    }

    // Bit-exact Float64 roundtrip (including NaN, -0.0, +/-Inf, subnormal).
    let mut price_reader = reader.column(3).unwrap();
    let mut prices_out = Vec::new();
    for g in 0..4 {
        price_reader.read_granule(g, &mut prices_out).unwrap();
    }
    assert_eq!(prices_out.len(), n);
    for (i, val) in prices_out.iter().enumerate() {
        let Value::Float64(f) = *val else {
            panic!("expected Float64");
        };
        assert_eq!(f.to_bits(), expected_prices[i], "bit mismatch at row {i}");
    }

    // RLE constant null-map bypass via try_read_null_map.
    let mut opt_reader = reader.column(7).unwrap();
    let mut null_buf = ColumnBuffer::new(&DataType::Nullable(Arc::new(DataType::Int64)));
    assert!(opt_reader.try_read_null_map(0, &mut null_buf).unwrap());
    assert_eq!(null_buf.len(), 1024);
    assert!(null_buf.view().nulls.unwrap().iter().all(|&b| b == 0));
}

#[test]
fn zstd_dict_roundtrip_partcache_memory_accounting_and_damage_detection() {
    let files = MemFiles::new();
    let table = make_table(
        "CREATE TABLE codec_test(
            id UInt64,
            payload String CODEC(ZSTD_DICT(3)),
            opt_payload Nullable(String) CODEC(ZSTD_DICT)
        )",
    );
    let key = Key::of(&table).unwrap();
    let settings = Settings {
        index_step: 128,
        min_compression_block_size: 2 * 1024,
        max_compression_block_size: 4 * 1024,
        ..Settings::default()
    };
    let dir = "store/000/00000000-0000-0000-0000-00000000002a/all_1_1_0";
    let mut writer = PartWriter::create(&files, dir, &table, &key, &settings, "default").unwrap();

    // Write structured JSON payloads across many small blocks (~4 KiB each) where shared
    // schema keys & service names across blocks let ZSTD_DICT beat plain per-block ZSTD.
    let n = 4096usize;
    let mut cols: Vec<ColumnBuffer> = table
        .columns
        .iter()
        .map(|c| ColumnBuffer::new(&c.data_type))
        .collect();
    let services = [
        "payments-gateway-eu-west",
        "checkout-orchestrator-v3",
        "fraud-scoring-pipeline",
        "ledger-settlement-worker",
        "subscription-billing-core",
    ];
    let events = [
        "checkout.session.authorized",
        "invoice.payment_succeeded",
        "refund.dispute.escalated",
        "payout.bank_transfer.settled",
        "customer.subscription.renewed",
    ];
    let mut rng = 0x517c_c1b7_2722_0a95u64;
    let mut next_u64 = || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };
    for i in 0..n {
        cols[0].push(Value::UInt64(i as u64)).unwrap();
        let r = next_u64();
        let json = format!(
            "{{\"service\":\"{}\",\"env\":\"prod-eu-west-1\",\"event_type\":\"{}\",\"trace_id\":\"{:016x}\",\"merchant\":\"m_{:04}\",\"currency\":\"EUR\",\"latency_ms\":{}}}",
            services[(r as usize) % services.len()],
            events[((r >> 8) as usize) % events.len()],
            next_u64(),
            (r >> 16) % 997,
            (r >> 32) % 450
        );
        cols[1].push(Value::string(&json)).unwrap();
        if i % 11 == 0 {
            cols[2].push(Value::Null).unwrap();
        } else {
            cols[2].push(Value::string(&json)).unwrap();
        }
    }
    for g in 0..(n / 128) {
        let rows: Vec<u32> = ((g * 128) as u32..((g + 1) * 128) as u32).collect();
        writer.write_granule(&cols, &rows).unwrap();
    }
    let finished = writer.finish().unwrap();
    finished.sync().unwrap();

    let meta = PartMeta::read(&files, dir).unwrap();
    let payload_stream = &meta.columns[1].streams[0];
    assert!(
        payload_stream.dict_bytes > 0,
        "expected trained ZSTD dictionary for payload stream"
    );
    let dpath = format!("{dir}/{}", dict_file("payload", ""));
    assert!(files.exists(&dpath).unwrap());
    assert_eq!(
        files.open(&dpath).unwrap().len().unwrap(),
        payload_stream.dict_bytes
    );

    // Verify PartCache caches the ZSTD dictionary with MemoryTracker accounting and UncompressedCache compatibility.
    let tracker = MemoryTracker::new(64 << 20);
    let cache = Arc::new(PartCache::with_blocks(8 << 20, 4 << 20, tracker.clone()));
    let part_key = (
        table.storage.table_id,
        PartName::from_dir("all_1_1_0").unwrap(),
    );
    let reader = PartReader::from_checked(
        &files,
        Arc::from(dir),
        Arc::new(meta.clone()),
        Arc::clone(&cache),
        part_key,
    );
    let mut col_reader = reader.column(1).unwrap();
    let mut decoded = Vec::new();
    for g in 0..meta.granules {
        col_reader.read_granule(g, &mut decoded).unwrap();
    }
    assert_eq!(decoded.len(), n);
    for (i, val) in decoded.iter().enumerate().take(n) {
        assert_eq!(*val, cols[1].value(i).unwrap());
    }
    // Second pass hits UncompressedCache cleanly.
    let mut decoded_warm = Vec::new();
    for g in 0..meta.granules {
        col_reader.read_granule(g, &mut decoded_warm).unwrap();
    }
    assert_eq!(decoded_warm, decoded);

    // Nullable(String) with ZSTD_DICT also roundtrips NULLs and values identically.
    let mut opt_reader = reader.column(2).unwrap();
    let mut opt_out = Vec::new();
    for g in 0..meta.granules {
        opt_reader.read_granule(g, &mut opt_out).unwrap();
    }
    for (i, val) in opt_out.iter().enumerate().take(n) {
        assert_eq!(*val, cols[2].value(i).unwrap());
    }

    assert!(
        tracker.used() > 0,
        "PartCache should charge dict + block bytes to MemoryTracker"
    );
    cache.evict_table(table.storage.table_id);
    assert_eq!(
        tracker.used(),
        0,
        "evict_table must release all cached ZSTD dict and block memory"
    );

    // Corrupting the `.zdict` file must surface ChecksumDoesntMatch.
    let f = files.open(&dpath).unwrap();
    let last = f.len().unwrap() - 1;
    let mut b = [0u8];
    f.read_exact_at(&mut b, last).unwrap();
    f.write_all_at(&[b[0] ^ 0x55], last).unwrap();
    let reader_corrupt = PartReader::open(&files, dir, &table, &key).unwrap();
    let err = reader_corrupt.column(1).err().unwrap();
    assert_eq!(err.error_code(), ErrorCode::ChecksumDoesntMatch);
}

#[test]
fn fixed_width_codecs_reject_multi_stream_and_low_cardinality_and_unwrap_simple_agg() {
    let invalid_cases: &[(&str, &str, Vec<CodecSpec>)] = &[
        (
            "low_cardinality_u64_delta",
            "LowCardinality(UInt64)",
            vec![spec("DELTA"), spec("LZ4")],
        ),
        (
            "low_cardinality_f64_delta",
            "LowCardinality(Float64)",
            vec![spec("DELTA"), spec("LZ4")],
        ),
        (
            "low_cardinality_u64_rle",
            "LowCardinality(UInt64)",
            vec![spec("RLE")],
        ),
        ("point_rle", "Point", vec![spec("RLE")]),
        ("point_delta", "Point", vec![spec("DELTA"), spec("LZ4")]),
        (
            "tuple_u32_u32_rle",
            "Tuple(UInt32, UInt32)",
            vec![spec("RLE")],
        ),
        (
            "tuple_u32_u32_delta",
            "Tuple(UInt32, UInt32)",
            vec![spec("DELTA"), spec("LZ4")],
        ),
        (
            "tuple_u8_u16_u8_t64",
            "Tuple(UInt8, UInt16, UInt8)",
            vec![spec("T64"), spec("LZ4")],
        ),
        (
            "simple_agg_float_delta",
            "SimpleAggregateFunction(any, Float64)",
            vec![spec("DELTA"), spec("LZ4")],
        ),
        (
            "simple_agg_low_cardinality_rle",
            "SimpleAggregateFunction(any, LowCardinality(UInt64))",
            vec![spec("RLE")],
        ),
    ];
    for (label, type_name, specs) in invalid_cases {
        let ty = DataType::from_name(type_name).unwrap();
        let err = validate_and_resolve_column_codec(&ty, specs).unwrap_err();
        assert_eq!(
            err.error_code(),
            ErrorCode::InvalidDefinition,
            "expected InvalidDefinition for {label}, got {}",
            err.message()
        );
    }

    // Pure outer codecs remain valid on LowCardinality, Tuple, and Point.
    for type_name in ["LowCardinality(UInt64)", "Tuple(UInt32, UInt32)", "Point"] {
        let ty = DataType::from_name(type_name).unwrap();
        assert!(validate_and_resolve_column_codec(&ty, &[spec("LZ4")]).is_ok());
    }

    // SimpleAggregateFunction unwraps to its stored stream type(s).
    let simple_nullable =
        DataType::from_name("SimpleAggregateFunction(sum, Nullable(Int64))").unwrap();
    let plans = validate_and_resolve_column_codec(&simple_nullable, &[spec("RLE")]).unwrap();
    assert_eq!(plans.len(), 2);
    assert_eq!(plans[0].structural, crate::codec::StructuralCodec::None);
    assert_eq!(
        plans[1].structural,
        crate::codec::StructuralCodec::Rle { elem_width: 8 }
    );

    let simple_f64 = DataType::from_name("SimpleAggregateFunction(max, Float64)").unwrap();
    assert!(validate_and_resolve_column_codec(&simple_f64, &[spec("ALP")]).is_ok());
    assert!(
        validate_and_resolve_column_codec(&simple_f64, &[spec("GORILLA"), spec("LZ4")]).is_ok()
    );
}
