/*!
 * Unit tests for payload-index construction, persistence round-trips, and filter-guard semantics.
 */

use std::sync::Arc;

use coordinator_expr::EvalExpr;
use coordinator_files::{FileStore, MemFiles};
use coordinator_types::{CompareSource, ComparisonOp, DataType, Error, Result, Row, Value};
use roaring::RoaringBitmap;

use crate::codec::{OpenColumnFile, SegmentColumnMeta};

use super::array::lookup_inverted_value;
use super::eval::at_least_k_bitmaps;
use super::helpers::{
    contains_bytes, eq_ascii_folded, starts_with_ascii_folded, types_share_raw_order,
    uuid_to_be_bytes, value_to_f64,
};
use super::json_map::{encode_json_int_key, encode_json_str_key, lookup_map_kv_bitmap};
use super::*;

#[test]
fn binned_float_sorted_int_and_sorted_hash_roundtrip() {
    let store = MemFiles::new();
    store.create_dir("seg").unwrap();

    // 1. Unsorted Float64 -> BinnedFloat (tag 5)
    let frows: Vec<Row> = (0..512u32)
        .map(|i| vec![Value::Float64(((i * 97) % 512) as f64 * 0.25)])
        .collect();
    let bidx = ColumnPayloadIndex::build(&DataType::Float64, &frows, 0).unwrap();
    assert!(matches!(bidx, ColumnPayloadIndex::BinnedFloat { .. }));
    bidx.write_file(&store, "seg", 0, false).unwrap();
    let bidx2 = ColumnPayloadIndex::read_file(&store, "seg", 0).unwrap();
    assert!(matches!(bidx2, ColumnPayloadIndex::BinnedFloat { .. }));

    // 2. Unsorted high-cardinality Int64 (> 65_536 distinct) -> SortedInt (tag 6)
    let n = MAX_INVERTED_DISTINCT + 128;
    let irows: Vec<Row> = (0..n)
        .map(|i| vec![Value::Int64(((i * 48_271 + 17) % n) as i64)])
        .collect();
    let sidx = ColumnPayloadIndex::build(&DataType::Int64, &irows, 0).unwrap();
    assert!(matches!(sidx, ColumnPayloadIndex::SortedInt { .. }));
    sidx.write_file(&store, "seg", 1, false).unwrap();
    let sidx2 = ColumnPayloadIndex::read_file(&store, "seg", 1).unwrap();
    match sidx2 {
        ColumnPayloadIndex::SortedInt { keys, docs, .. } => {
            assert_eq!(keys.len(), n);
            assert_eq!(docs.len(), n);
            assert!(keys.windows(2).all(|w| w[0] <= w[1]));
        }
        other => panic!("expected SortedInt, got {other:?}"),
    }

    // 3. Unsorted high-cardinality String (> 65_536 distinct) -> SortedHashBytes (tag 7)
    let srows: Vec<Row> = (0..n)
        .map(|i| {
            vec![Value::String(
                format!("org-{:06}", (i * 31_337) % n).into_bytes().into(),
            )]
        })
        .collect();
    let hidx = ColumnPayloadIndex::build(&DataType::String, &srows, 0).unwrap();
    assert!(matches!(hidx, ColumnPayloadIndex::SortedHashBytes { .. }));
    hidx.write_file(&store, "seg", 2, false).unwrap();
    let hidx2 = ColumnPayloadIndex::read_file(&store, "seg", 2).unwrap();
    match hidx2 {
        ColumnPayloadIndex::SortedHashBytes { hashes, docs, .. } => {
            assert_eq!(hashes.len(), n);
            assert_eq!(docs.len(), n);
            assert!(hashes.windows(2).all(|w| w[0] <= w[1]));
        }
        other => panic!("expected SortedHashBytes, got {other:?}"),
    }

    // 4. Array(String) & Array(Int64) -> InvertedBytes / InvertedInt
    let a_str_rows: Vec<Row> = vec![
        vec![Value::Array(
            vec![
                Value::String(b"rust".to_vec().into()),
                Value::String(b"prod".to_vec().into()),
            ]
            .into_boxed_slice(),
        )],
        vec![Value::Array(
            vec![
                Value::String(b"cloud".to_vec().into()),
                Value::String(b"prod".to_vec().into()),
            ]
            .into_boxed_slice(),
        )],
    ];
    let a_str_idx = ColumnPayloadIndex::build(
        &DataType::Array(std::sync::Arc::new(DataType::String)),
        &a_str_rows,
        0,
    )
    .unwrap();
    assert!(matches!(
        a_str_idx,
        ColumnPayloadIndex::InvertedArray { .. }
    ));
    a_str_idx.write_file(&store, "seg", 3, false).unwrap();
    let a_str_idx = ColumnPayloadIndex::read_file(&store, "seg", 3).unwrap();
    assert!(matches!(
        a_str_idx,
        ColumnPayloadIndex::InvertedArray { .. }
    ));
    assert_eq!(
        lookup_inverted_value(&a_str_idx, &Value::String(b"prod".to_vec().into()))
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        lookup_inverted_value(&a_str_idx, &Value::String(b"rust".to_vec().into()))
            .unwrap()
            .len(),
        1
    );

    let a_int_rows: Vec<Row> = vec![
        vec![Value::Array(
            vec![Value::Int64(104), Value::Int64(219)].into_boxed_slice(),
        )],
        vec![Value::Array(
            vec![Value::Int64(219), Value::Int64(307)].into_boxed_slice(),
        )],
    ];
    let a_int_idx = ColumnPayloadIndex::build(
        &DataType::Array(std::sync::Arc::new(DataType::Int64)),
        &a_int_rows,
        0,
    )
    .unwrap();
    assert!(matches!(
        a_int_idx,
        ColumnPayloadIndex::InvertedArray { .. }
    ));
    assert_eq!(
        lookup_inverted_value(&a_int_idx, &Value::Int64(219))
            .unwrap()
            .len(),
        2
    );
    // Verify at_least_k_bitmaps (min_should threshold counting)
    let b0: RoaringBitmap = [0, 1, 2].into_iter().collect();
    let b1: RoaringBitmap = [1, 2, 3].into_iter().collect();
    let b2: RoaringBitmap = [2, 3, 4].into_iter().collect();
    assert_eq!(
        at_least_k_bitmaps(&[b0.clone(), b1.clone(), b2.clone()], 2)
            .iter()
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert_eq!(
        at_least_k_bitmaps(&[b0, b1, b2], 3)
            .iter()
            .collect::<Vec<_>>(),
        vec![2]
    );
    // Embedding columns Array(Float32) must NOT build payload indexes.
    let vec_rows: Vec<Row> = vec![vec![Value::Array(
        vec![Value::Float64(0.1), Value::Float64(0.2)].into_boxed_slice(),
    )]];
    assert!(
        ColumnPayloadIndex::build(
            &DataType::Array(std::sync::Arc::new(DataType::Float32)),
            &vec_rows,
            0,
        )
        .is_none()
    );

    // 5. Map(String, String) -> InvertedBytes (presence + kv + missing key = "")
    let map_ty = DataType::Map(std::sync::Arc::new(coordinator_types::MapDef {
        key: DataType::String,
        value: DataType::String,
    }));
    let map_rows: Vec<Row> = vec![
        vec![Value::Map(Box::new([
            (
                Value::String(b"env".to_vec().into()),
                Value::String(b"prod".to_vec().into()),
            ),
            (
                Value::String(b"vip".to_vec().into()),
                Value::String(b"gold".to_vec().into()),
            ),
        ]))],
        vec![Value::Map(Box::new([(
            Value::String(b"env".to_vec().into()),
            Value::String(b"dev".to_vec().into()),
        )]))],
    ];
    let midx = ColumnPayloadIndex::build(&map_ty, &map_rows, 0).unwrap();
    let ColumnPayloadIndex::InvertedBytes {
        keys,
        offsets,
        blobs,
        ..
    } = midx
    else {
        panic!("expected InvertedBytes for Map(String, String)");
    };
    let prod = lookup_map_kv_bitmap(2, &keys, &offsets, &blobs, b"env", b"prod");
    assert_eq!(prod.iter().collect::<Vec<_>>(), vec![0]);
    let missing_vip = lookup_map_kv_bitmap(2, &keys, &offsets, &blobs, b"vip", b"");
    assert_eq!(missing_vip.iter().collect::<Vec<_>>(), vec![1]);

    // 6. ASCII case-fold and substring helpers
    assert!(eq_ascii_folded(b"Acme07", b"acme07", false));
    assert!(!eq_ascii_folded(b"Acme07", b"ACME07", false));
    assert!(eq_ascii_folded(b"Acme07", b"ACME07", true));
    assert!(starts_with_ascii_folded(
        b"DocsApi04P12",
        b"docsapi04",
        false
    ));
    assert!(contains_bytes(b"Guide_1_VectorDB_v2", b"vectordb", true));
    assert!(!contains_bytes(b"Guide_1_VectorDB_v2", b"vectordb", false));

    // 7. UUID payload index (low-card -> InvertedBytes with big-endian 16B keys;
    //    high-card > 65_536 -> SortedHashBytes) + DateTime high-card -> SortedInt
    let u0 = Value::UInt128([0x1111_2222_3333_4444, 0xaaaa_bbbb_cccc_dddd]);
    let u1 = Value::UInt128([0x5555_6666_7777_8888, 0xffff_0000_1111_2222]); // high bit set (> i128::MAX)
    let urows: Vec<Row> = vec![vec![u0.clone()], vec![u1.clone()], vec![u0.clone()]];
    let uidx = ColumnPayloadIndex::build(&DataType::Uuid, &urows, 0).unwrap();
    let ColumnPayloadIndex::InvertedBytes {
        keys,
        offsets,
        blobs,
        ..
    } = uidx
    else {
        panic!("expected InvertedBytes for UUID");
    };
    assert_eq!(keys.len(), 2);
    let target_be = uuid_to_be_bytes(&u1).unwrap();
    let pos = keys
        .binary_search_by(|k| k.as_slice().cmp(&target_be))
        .unwrap();
    assert_eq!(
        ColumnPayloadIndex::decode_blob(&offsets, &blobs, pos)
            .iter()
            .collect::<Vec<_>>(),
        vec![1]
    );

    let dt_rows: Vec<Row> = (0..1024u64)
        .map(|i| vec![Value::UInt64(1_700_000_000 + ((i * 7919) % 1024))])
        .collect();
    let dt_idx = ColumnPayloadIndex::build(&DataType::DateTime(None), &dt_rows, 0).unwrap();
    assert!(matches!(dt_idx, ColumnPayloadIndex::SortedInt { .. }));

    // 8. Nested JSON payload index (String, order-preserving signed Int64, Bool)
    let json_ty = DataType::Json(Arc::new(coordinator_types::JsonDef::default()));
    let make_json = |team: &str, tier: i64, active: bool| {
        Value::Json(Box::new(coordinator_types::JsonObject {
            paths: Box::new([
                (
                    Box::from("flags.active"),
                    Value::Dynamic(Box::new((DataType::Bool, Value::UInt64(u64::from(active))))),
                ),
                (
                    Box::from("user.team"),
                    Value::Dynamic(Box::new((
                        DataType::String,
                        Value::String(team.as_bytes().to_vec().into()),
                    ))),
                ),
                (
                    Box::from("user.tier"),
                    Value::Dynamic(Box::new((DataType::Int64, Value::Int64(tier)))),
                ),
            ]),
        }))
    };
    let jrows: Vec<Row> = vec![
        vec![make_json("alpha", -5, true)],
        vec![make_json("beta", 4, false)],
        vec![make_json("alpha", 10, true)],
    ];
    let jidx = ColumnPayloadIndex::build(&json_ty, &jrows, 0).unwrap();
    let ColumnPayloadIndex::InvertedBytes {
        keys,
        offsets,
        blobs,
        ..
    } = jidx
    else {
        panic!("expected InvertedBytes for JSON");
    };
    let k_alpha = encode_json_str_key(b"user.team", b"alpha");
    let idx = keys
        .binary_search_by(|k| k.as_slice().cmp(&k_alpha))
        .unwrap();
    assert_eq!(
        ColumnPayloadIndex::decode_blob(&offsets, &blobs, idx)
            .iter()
            .collect::<Vec<_>>(),
        vec![0, 2]
    );
    // Verify order-preserving signed i64 encoding: -5 < 4 < 10.
    assert!(encode_json_int_key(b"user.tier", -5) < encode_json_int_key(b"user.tier", 4));
    assert!(encode_json_int_key(b"user.tier", 4) < encode_json_int_key(b"user.tier", 10));
}

#[test]
fn payload_filter_guards_collation_nan_precision_and_cross_types() {
    use coordinator_expr::InSet;
    use coordinator_types::{ArgType, Collation};
    use std::num::NonZeroU32;

    struct StubSource {
        rows: u32,
        meta: SegmentColumnMeta,
        pidx: ColumnPayloadIndex,
    }

    impl SegmentFilterSource for StubSource {
        fn row_count(&self) -> u32 {
            self.rows
        }
        fn column_meta(&self, table_col: usize) -> Option<(usize, &SegmentColumnMeta)> {
            (table_col == 0).then_some((0, &self.meta))
        }
        fn payload_index(&self, seg_col: usize) -> Result<Option<&ColumnPayloadIndex>> {
            Ok((seg_col == 0).then_some(&self.pidx))
        }
        fn open_column(&self, _seg_col: usize) -> Result<&OpenColumnFile> {
            Err(Error::format("stub source has no column files"))
        }
    }

    // 1. Exactness guard on `value_to_f64` for large integers (> 2^53)
    assert_eq!(
        value_to_f64(&Value::Int64(1i64 << 53)),
        Some((1i64 << 53) as f64)
    );
    assert_eq!(value_to_f64(&Value::Int64((1i64 << 53) + 1)), None);
    assert_eq!(value_to_f64(&Value::Int64(i64::MAX)), None);
    assert_eq!(value_to_f64(&Value::Int64(i64::MIN)), Some(i64::MIN as f64));
    assert_eq!(value_to_f64(&Value::UInt64(u64::MAX)), None);
    assert_eq!(value_to_f64(&Value::UInt64((1u64 << 53) + 1)), None);

    // 2. Cross-type raw-order guard rejects unit/scale/padding mismatches
    assert!(!types_share_raw_order(
        &DataType::DateTime(None),
        &DataType::Date
    ));
    assert!(!types_share_raw_order(
        &DataType::DateTime(None),
        &DataType::Date32
    ));
    assert!(!types_share_raw_order(
        &DataType::DateTime(None),
        &DataType::DateTime64(3, None)
    ));
    assert!(!types_share_raw_order(
        &DataType::Date,
        &DataType::DateTime(None)
    ));
    assert!(!types_share_raw_order(
        &DataType::DateTime64(3, None),
        &DataType::DateTime64(6, None)
    ));
    assert!(!types_share_raw_order(
        &DataType::DateTime64(3, None),
        &DataType::Int64
    ));
    assert!(!types_share_raw_order(
        &DataType::Int64,
        &DataType::Decimal {
            precision: 10,
            scale: 2,
        }
    ));
    assert!(!types_share_raw_order(
        &DataType::Float64,
        &DataType::Decimal {
            precision: 10,
            scale: 2,
        }
    ));
    assert!(!types_share_raw_order(
        &DataType::String,
        &DataType::FixedString(8)
    ));
    assert!(types_share_raw_order(&DataType::Date, &DataType::Date32));
    assert!(types_share_raw_order(
        &DataType::DateTime(None),
        &DataType::from_name("DateTime('UTC')").unwrap()
    ));
    assert!(types_share_raw_order(
        &DataType::DateTime64(3, None),
        &DataType::from_name("DateTime64(3, 'UTC')").unwrap()
    ));
    assert!(types_share_raw_order(&DataType::Int64, &DataType::UInt32));
    assert!(types_share_raw_order(&DataType::Float64, &DataType::Int64));

    // 3. `Float64 != NaN` matches all non-NULL rows in both NumericMetaFloat and BinnedFloat
    let meta_f64 = SegmentColumnMeta {
        name: "score".into(),
        data_type: DataType::Nullable(Arc::new(DataType::Float64)),
        kind: crate::codec::ColumnStorageKind::Fixed { width: 8 },
        bytes_on_disk: 0,
    };
    let mut nulls = RoaringBitmap::new();
    nulls.insert(1);
    let num_src = StubSource {
        rows: 3,
        meta: meta_f64.clone(),
        pidx: ColumnPayloadIndex::NumericMetaFloat {
            min: 1.0,
            max: 5.0,
            sorted_asc: false,
            nulls: nulls.clone(),
        },
    };
    let neq_nan = EvalExpr::Compare {
        op: ComparisonOp::NotEquals,
        null_safe: false,
        call: Arc::new(
            CompareSource::dispatch(
                ComparisonOp::NotEquals,
                Collation::Binary,
                ArgType::column(&meta_f64.data_type),
                ArgType::constant(&DataType::Float64),
            )
            .unwrap(),
        ),
        left: Box::new(EvalExpr::Column(0)),
        right: Box::new(EvalExpr::Literal(Value::Float64(f64::NAN))),
    };
    let eq_nan = EvalExpr::Compare {
        op: ComparisonOp::Equals,
        null_safe: false,
        call: Arc::new(
            CompareSource::dispatch(
                ComparisonOp::Equals,
                Collation::Binary,
                ArgType::column(&meta_f64.data_type),
                ArgType::constant(&DataType::Float64),
            )
            .unwrap(),
        ),
        left: Box::new(EvalExpr::Column(0)),
        right: Box::new(EvalExpr::Literal(Value::Float64(f64::NAN))),
    };
    assert_eq!(
        eval_filter_bitmap(&num_src, &neq_nan)
            .unwrap()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![0, 2]
    );
    assert!(
        eval_filter_bitmap(&num_src, &eq_nan)
            .unwrap()
            .unwrap()
            .is_empty()
    );

    let frows: Vec<Row> = (0..512u32)
        .map(|i| {
            if i == 1 {
                vec![Value::Null]
            } else {
                vec![Value::Float64(((i * 97) % 512) as f64 * 0.25)]
            }
        })
        .collect();
    let bidx = ColumnPayloadIndex::build(&meta_f64.data_type, &frows, 0).unwrap();
    assert!(matches!(bidx, ColumnPayloadIndex::BinnedFloat { .. }));
    let bin_src = StubSource {
        rows: 512,
        meta: meta_f64,
        pidx: bidx,
    };
    let bin_neq = eval_filter_bitmap(&bin_src, &neq_nan).unwrap().unwrap();
    assert_eq!(bin_neq.len(), 511);
    assert!(!bin_neq.contains(1));
    assert!(
        eval_filter_bitmap(&bin_src, &eq_nan)
            .unwrap()
            .unwrap()
            .is_empty()
    );

    // 4. Non-binary collation falls back cleanly for Compare, Between, and InList
    let srows = vec![
        vec![Value::String(b"Alice".to_vec().into())],
        vec![Value::String(b"bob".to_vec().into())],
    ];
    let sidx = ColumnPayloadIndex::build(&DataType::String, &srows, 0).unwrap();
    let str_src = StubSource {
        rows: 2,
        meta: SegmentColumnMeta {
            name: "name".into(),
            data_type: DataType::String,
            kind: crate::codec::ColumnStorageKind::PlainString,
            bytes_on_disk: 0,
        },
        pidx: sidx,
    };
    let locale = Collation::Locale(NonZeroU32::new(1).unwrap());
    let locale_eq = EvalExpr::Compare {
        op: ComparisonOp::Equals,
        null_safe: false,
        call: Arc::new(
            CompareSource::dispatch(
                ComparisonOp::Equals,
                locale,
                ArgType::column(&DataType::String),
                ArgType::constant(&DataType::String),
            )
            .unwrap(),
        ),
        left: Box::new(EvalExpr::Column(0)),
        right: Box::new(EvalExpr::Literal(Value::String(b"alice".to_vec().into()))),
    };
    assert!(eval_filter_bitmap(&str_src, &locale_eq).unwrap().is_none());

    let locale_in = EvalExpr::InList {
        return_type: DataType::UInt8,
        negated: false,
        subject: Box::new(EvalExpr::Column(0)),
        set: InSet {
            ty: DataType::String,
            collation: locale,
            values: Arc::from([Value::String(b"alice".to_vec().into())]),
        },
        items: Vec::new(),
    };
    assert!(eval_filter_bitmap(&str_src, &locale_in).unwrap().is_none());
}
