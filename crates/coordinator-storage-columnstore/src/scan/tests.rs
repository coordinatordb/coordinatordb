use std::ops::Range;

use coordinator_storage::{KeyPrefix, KeyRange};
use coordinator_types::{DataType, Value};
use roaring::RoaringTreemap;

use super::morsels::MorselLayout;
use super::pruning::{Bound, OwnedRange, row_granule_ranges, select_granules, selected_left};

fn range(low: Option<(i64, bool)>, high: Option<(i64, bool)>) -> OwnedRange {
    let bound = |b: Option<(i64, bool)>| {
        b.map(|(v, inclusive)| Bound {
            values: vec![Value::Int64(v)],
            inclusive,
        })
    };
    OwnedRange {
        low: bound(low),
        high: bound(high),
    }
}

/** Granules starting at 0, 10, 10, 20, 30 (part max 35). */
fn select(ranges: &[OwnedRange]) -> Vec<Range<u64>> {
    let index: Vec<Value> = [0, 10, 10, 20, 30].map(Value::Int64).to_vec();
    select_granules(&[DataType::Int64], &index, &[Value::Int64(35)], 5, ranges)
}

#[test]
fn morsel_layout_packs_part_tails_and_large_runs_without_enumerating_granules() {
    let mut layout = MorselLayout::default();
    layout.add(2, 3, 10);
    layout.add(1, 1, 10);
    layout.add(1_000_000, 4, 10);
    if layout.pending_granules > 0 {
        layout.emit(1, layout.pending_granules);
    }
    assert_eq!(layout.range(0), Some(0..4));
    assert_eq!(layout.range(1), Some(4..7));
    assert_eq!(layout.range(layout.len() - 1).unwrap().end, 1_000_003);
    assert!(layout.range(layout.len()).is_none());
    assert!(layout.runs.len() <= 3);
}

// The expected value is a list of granule ranges, often of one.
#[test]
#[allow(clippy::single_range_in_vec_init)]
fn granules_are_selected_by_their_key_bounds() {
    assert_eq!(
        select(&[range(Some((10, true)), Some((10, true)))]),
        [0..3],
        "10 may end granule 0"
    );
    assert_eq!(
        select(&[range(Some((10, false)), Some((15, true)))]),
        [2..3],
        "granule 1 holds only 10"
    );
    assert_eq!(select(&[range(Some((36, true)), None)]), []);
    assert_eq!(select(&[range(None, Some((0, false)))]), []);
    assert_eq!(select(&[range(None, Some((0, true)))]), [0..1]);
    assert_eq!(select(&[range(Some((35, true)), None)]), [4..5]);
    assert_eq!(
        select(&[
            range(Some((21, true)), Some((22, true))),
            range(Some((0, true)), Some((1, true)))
        ]),
        [0..1, 3..4]
    );
    assert_eq!(
        select(&[
            range(Some((0, true)), Some((12, true))),
            range(Some((11, true)), Some((25, true)))
        ]),
        [0..4]
    );
    assert_eq!(select(&[range(None, None)]), [0..5]);
}

#[test]
fn a_bound_past_the_primary_key_is_cut_and_widened() {
    let values = [Value::Int64(5), Value::Int64(7)];
    let narrow = KeyRange {
        low: Some(KeyPrefix {
            values: &values,
            inclusive: false,
        }),
        high: None,
    };
    let owned = OwnedRange::of(&narrow, 1);
    let low = owned.low.unwrap();
    assert_eq!((low.values, low.inclusive), (vec![Value::Int64(5)], true));
}

#[test]
fn sparse_row_addresses_select_only_their_granules_and_visible_rows() {
    let rows = RoaringTreemap::from_iter([0u64, 3, 9, 17, 20, 20, 40]);
    assert_eq!(
        row_granule_ranges(
            &rows,
            crate::part::meta::GranuleMap {
                rows: 48,
                step: 8,
                ends: &[]
            }
        ),
        [0..3, 5..6]
    );
    let mask = RoaringTreemap::from_iter([3u64, 20]);
    assert_eq!(selected_left(&rows, Some(&mask), 0, 8), 1);
    assert_eq!(selected_left(&rows, Some(&mask), 8, 8), 1);
    assert_eq!(selected_left(&rows, Some(&mask), 16, 8), 1);
    assert_eq!(selected_left(&rows, Some(&mask), 0, 48), 4);
    assert_eq!(selected_left(&rows, None, 0, 48), 6);
}

mod metrics_tests {
    use std::sync::Arc;

    use coordinator_catalog::{PartitionKey, ProjectionDef, SortingKey, TableDef};
    use coordinator_columns::BlockSchema;
    use coordinator_expr::EvalExpr;
    use coordinator_files::{FileStore, MemFiles};
    use coordinator_memory::MemoryTracker;
    use coordinator_sql::{Expr, Statement, parse};
    use coordinator_storage::{
        DEFAULT_RUNTIME_FILTER_MAX_BYTES, EngineState, IndexFilter, KeyPrefix, KeyRange,
        PartitionCompiler, PartitionCompilerSlot, PartitionPredicate, PartitionProgram,
        ProjectionRange, ReadCtx, RowExpr, RuntimeFilter, RuntimeFilterBinding,
        RuntimeFilterBuilder, ScanMetrics, ScanRequest, SkipCompiler, SkipCompilerSlot,
        SkipPredicate, SkipProgram, StorageEngine, TextScan, VectorScan, WriteCtx,
    };
    use coordinator_types::{ComparisonOp, DataType, Result, Value};

    use crate::{ColumnStoreEngine, PART_CACHE_BYTES};

    struct ColExpr(usize);

    impl RowExpr for ColExpr {
        fn is_deterministic(&self) -> bool {
            true
        }

        fn eval(&self, row: &[Value]) -> Result<Value> {
            Ok(row[self.0].clone())
        }

        fn holds(&self, _row: &[Value]) -> Result<bool> {
            Ok(true)
        }

        fn reads(&self) -> &[usize] {
            std::slice::from_ref(&self.0)
        }
    }

    struct SimpleSkipCompiler;

    impl SkipCompiler for SimpleSkipCompiler {
        fn compile(&self, table: &TableDef) -> Result<Vec<SkipProgram>> {
            Ok(table
                .skipping_indexes()
                .iter()
                .map(|index| SkipProgram {
                    index: index.clone(),
                    expression: Arc::new(ColExpr(index.dependencies[0])),
                })
                .collect())
        }
    }

    struct SimplePartitionCompiler;

    impl PartitionCompiler for SimplePartitionCompiler {
        fn compile_partition(&self, def: &TableDef) -> Result<Option<Arc<PartitionProgram>>> {
            let Some(pk) = &def.storage.partition_key else {
                return Ok(None);
            };
            if pk.columns.is_empty() {
                return Ok(None);
            }
            Ok(Some(Arc::new(PartitionProgram {
                exprs: pk
                    .columns
                    .iter()
                    .map(|&col| Arc::new(ColExpr(col)) as Arc<dyn RowExpr>)
                    .collect(),
                data_types: pk.data_types.clone(),
                columns: pk.columns.clone(),
            })))
        }

        fn eval_partition_target(&self, _def: &TableDef, _expr: &Expr) -> Result<Vec<Value>> {
            Ok(Vec::new())
        }
    }

    struct SimpleTypeInference;

    impl coordinator_catalog::ColumnTypeInference for SimpleTypeInference {
        fn expression_type(
            &self,
            table: &TableDef,
            _untyped: &[usize],
            expr: coordinator_catalog::ColumnExpression<'_>,
        ) -> Result<Option<DataType>> {
            let inner = match expr {
                coordinator_catalog::ColumnExpression::Default(e)
                | coordinator_catalog::ColumnExpression::Generated(e)
                | coordinator_catalog::ColumnExpression::IndexKey(e) => e,
            };
            if let Expr::Column { name, .. } = inner
                && let Some(col) = table.columns.iter().find(|c| c.name == *name)
            {
                return Ok(Some(col.data_type.clone()));
            }
            Ok(None)
        }

        fn default_value(
            &self,
            _table: &TableDef,
            _expr: &Expr,
            _ty: &DataType,
        ) -> Result<Option<Value>> {
            Ok(None)
        }

        fn check_aggregate_states(&self, _ty: &DataType) -> Result<()> {
            Ok(())
        }
    }

    fn parse_table(sql: &str, table_id: u128, sorting_cols: Vec<usize>) -> TableDef {
        let Statement::CreateTable(stmt) = &parse(sql).unwrap().statements[0] else {
            unreachable!()
        };
        let mut def =
            coordinator_catalog::table_def_from_ast(stmt, Some(&SimpleTypeInference)).unwrap();
        def.storage.engine = crate::ENGINE_NAME.to_owned();
        def.storage.table_id = table_id;
        def.storage.metadata_revision = 1;
        def.storage.clause = stmt.storage.clone();
        def.storage.sorting_key = Some(SortingKey {
            primary_len: sorting_cols.len(),
            columns: sorting_cols,
        });
        for (idx, skip) in def.storage.skipping_indexes.iter_mut().enumerate() {
            skip.id = (idx + 1) as u128;
        }
        def
    }

    fn insert_part(
        engine: &ColumnStoreEngine,
        files: &Arc<dyn FileStore>,
        def: &TableDef,
        rows: Vec<Vec<Value>>,
    ) {
        let state = EngineState::new(Arc::clone(files));
        let table = engine.open_table(&state, def, &[]).unwrap();
        let rctx = ReadCtx::new(files);
        for row in rows {
            table.append(rctx, row).unwrap();
        }
        let mut wctx = WriteCtx::new(files);
        table.prepare_statement(&mut wctx).unwrap();
        table.finish_statement(&mut wctx).unwrap();
    }

    fn drain_rows(cursor: &mut dyn coordinator_storage::ScanCursor) -> Vec<Vec<Value>> {
        let mut out = Vec::new();
        while let Some(row) = cursor.next_row().unwrap() {
            out.push(row);
        }
        out
    }

    fn drain_blocks(
        cursor: &mut dyn coordinator_storage::ScanCursor,
        schema: &Arc<BlockSchema>,
    ) -> usize {
        let mut count = 0;
        while let Some(block) = cursor.next_block(schema).unwrap() {
            count += block.rows();
        }
        count
    }

    #[test]
    fn metrics_sequential_cold_and_warm_cache_scan() {
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = ColumnStoreEngine::with_cache_bytes(PART_CACHE_BYTES, 4 << 20);
        let def = parse_table(
            "CREATE TABLE t (id UInt64, val Int64, txt String) ENGINE = ColumnStore ORDER BY id SETTINGS index_step = 10",
            100,
            vec![0],
        );

        for part_idx in 0..2u64 {
            let rows = (0..40u64)
                .map(|i| {
                    let id = part_idx * 100 + i;
                    vec![
                        Value::UInt64(id),
                        Value::Int64(id as i64 * 10),
                        Value::string(format!("payload-{id:04}")),
                    ]
                })
                .collect();
            insert_part(&engine, &files, &def, rows);
        }

        let state = EngineState::new(Arc::clone(&files));
        let table = engine.open_table(&state, &def, &[]).unwrap();
        let rctx = ReadCtx::new(&files);
        let schema = Arc::new(BlockSchema::new(
            def.columns
                .iter()
                .map(|c| c.data_type.clone())
                .collect::<Vec<_>>(),
        ));

        // Cold scan with metrics enabled.
        let cold = Arc::new(ScanMetrics::new());
        let req = ScanRequest {
            metrics: Some(&cold),
            ..ScanRequest::default()
        };
        let mut cur = table.scan(rctx, &req).unwrap();
        assert_eq!(drain_blocks(cur.as_mut(), &schema), 80);

        let snap = cold.snapshot();
        assert_eq!(snap.parts_total, 2);
        assert_eq!(snap.parts_read, 2);
        assert_eq!(snap.parts_pruned_partition, 0);
        assert_eq!(snap.parts_pruned_pk, 0);
        assert_eq!(snap.parts_pruned_index, 0);
        assert_eq!(snap.parts_pruned_runtime_filter, 0);
        assert_eq!(snap.granules_total, 8);
        assert_eq!(snap.granules_read, 8);
        assert_eq!(snap.rows_scanned, 80);
        assert_eq!(snap.rows_after_prewhere, 0);
        assert!(snap.bytes_compressed > 0);
        assert!(snap.bytes_uncompressed > 0);
        assert!(snap.cache_misses > 0);

        // Warm second scan hits PartCache and uncompressed block cache.
        let warm = Arc::new(ScanMetrics::new());
        let req_warm = ScanRequest {
            metrics: Some(&warm),
            ..ScanRequest::default()
        };
        let mut cur = table.scan(rctx, &req_warm).unwrap();
        assert_eq!(drain_blocks(cur.as_mut(), &schema), 80);

        let snap_warm = warm.snapshot();
        assert_eq!(snap_warm.parts_total, 2);
        assert_eq!(snap_warm.parts_read, 2);
        assert_eq!(snap_warm.granules_total, 8);
        assert_eq!(snap_warm.granules_read, 8);
        assert_eq!(snap_warm.rows_scanned, 80);
        assert!(snap_warm.bytes_compressed > 0);
        assert!(snap_warm.bytes_uncompressed > 0);
        assert!(snap_warm.cache_hits > 0);
        assert_eq!(snap_warm.cache_misses, 0);
    }

    #[test]
    fn metrics_partition_pk_and_skip_index_pruning() {
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        files
            .caches()
            .get::<SkipCompilerSlot>()
            .set(Arc::new(SimpleSkipCompiler));
        files
            .caches()
            .get::<PartitionCompilerSlot>()
            .set(Arc::new(SimplePartitionCompiler));

        let engine = ColumnStoreEngine::new();
        let mut def = parse_table(
            "CREATE TABLE t (p UInt64, id UInt64, val Int64, INDEX idx_val val TYPE minmax GRANULARITY 1) ENGINE = ColumnStore ORDER BY id SETTINGS index_step = 10",
            101,
            vec![1],
        );
        def.storage.partition_key = Some(PartitionKey {
            exprs: vec![Expr::Column {
                schema: None,
                table: None,
                name: "p".to_owned(),
            }],
            data_types: vec![DataType::UInt64],
            columns: vec![0],
        });
        let idx_id = def.skipping_indexes()[0].id;

        // Part 1: p = 1, id in [0..40), val in [0..40)
        insert_part(
            &engine,
            &files,
            &def,
            (0..40u64)
                .map(|i| vec![Value::UInt64(1), Value::UInt64(i), Value::Int64(i as i64)])
                .collect(),
        );
        // Part 2: p = 1, id in [100..140), val in [100..140)
        insert_part(
            &engine,
            &files,
            &def,
            (100..140u64)
                .map(|i| vec![Value::UInt64(1), Value::UInt64(i), Value::Int64(i as i64)])
                .collect(),
        );
        // Part 3: p = 2, id in [0..40), val in [1000..1040)
        insert_part(
            &engine,
            &files,
            &def,
            (0..40u64)
                .map(|i| {
                    vec![
                        Value::UInt64(2),
                        Value::UInt64(i),
                        Value::Int64(1000 + i as i64),
                    ]
                })
                .collect(),
        );

        let state = EngineState::new(Arc::clone(&files));
        let table = engine.open_table(&state, &def, &[]).unwrap();
        let rctx = ReadCtx::new(&files);

        // 1. Partition filter (p = 1) + PK range (id in [20, 29]).
        let part_pred = [PartitionPredicate::KeyItem {
            item: 0,
            op: ComparisonOp::Equals,
            value: Value::UInt64(1),
        }];
        let low_v = [Value::UInt64(20)];
        let high_v = [Value::UInt64(29)];
        let key_ranges = [KeyRange {
            low: Some(KeyPrefix {
                values: &low_v,
                inclusive: true,
            }),
            high: Some(KeyPrefix {
                values: &high_v,
                inclusive: true,
            }),
        }];
        let metrics = Arc::new(ScanMetrics::new());
        let req = ScanRequest {
            partition_filter: &part_pred,
            key_ranges: &key_ranges,
            metrics: Some(&metrics),
            ..ScanRequest::default()
        };
        let mut cur = table.scan(rctx, &req).unwrap();
        let rows = drain_rows(cur.as_mut());
        assert_eq!(rows.len(), 20); // granule 1 (10..20) may end at 20 + granule 2 (20..30)
        let snap = metrics.snapshot();
        assert_eq!(snap.parts_total, 3);
        assert_eq!(snap.parts_pruned_partition, 1);
        assert_eq!(snap.parts_pruned_pk, 1);
        assert_eq!(snap.parts_read, 1);
        assert_eq!(snap.granules_total, 4);
        assert_eq!(snap.granules_pruned_pk, 2);
        assert_eq!(snap.granules_read, 2);

        // 2. MinMax skipping index prunes all 3 parts (val = 999999).
        let skip_none = [IndexFilter::Probe {
            id: idx_id,
            predicate: SkipPredicate::Compare {
                component: None,
                op: ComparisonOp::Equals,
                value: Value::Int64(999_999),
            },
        }];
        let metrics = Arc::new(ScanMetrics::new());
        let req = ScanRequest {
            indexes: &skip_none,
            metrics: Some(&metrics),
            ..ScanRequest::default()
        };
        let mut cur = table.scan(rctx, &req).unwrap();
        assert!(drain_rows(cur.as_mut()).is_empty());
        let snap = metrics.snapshot();
        assert_eq!(snap.parts_total, 3);
        assert_eq!(snap.parts_pruned_index, 3);
        assert_eq!(snap.parts_read, 0);
        assert_eq!(snap.granules_total, 12);
        assert_eq!(snap.granules_pruned_index, 12);
        assert_eq!(snap.granules_read, 0);

        // 3. MinMax skipping index matches 1 granule in Part 3 (val = 1025).
        let skip_one = [IndexFilter::Probe {
            id: idx_id,
            predicate: SkipPredicate::Compare {
                component: None,
                op: ComparisonOp::Equals,
                value: Value::Int64(1025),
            },
        }];
        let metrics = Arc::new(ScanMetrics::new());
        let req = ScanRequest {
            indexes: &skip_one,
            metrics: Some(&metrics),
            ..ScanRequest::default()
        };
        let mut cur = table.scan(rctx, &req).unwrap();
        assert_eq!(drain_rows(cur.as_mut()).len(), 10);
        let snap = metrics.snapshot();
        assert_eq!(snap.parts_total, 3);
        assert_eq!(snap.parts_pruned_index, 2);
        assert_eq!(snap.parts_read, 1);
        assert_eq!(snap.granules_total, 12);
        assert_eq!(snap.granules_pruned_index, 11);
        assert_eq!(snap.granules_read, 1);
    }

    #[test]
    fn metrics_prewhere_and_runtime_filter_pruning() {
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = ColumnStoreEngine::new();
        let def = parse_table(
            "CREATE TABLE t (id UInt64, val Int64, payload String) ENGINE = ColumnStore ORDER BY id SETTINGS index_step = 10",
            102,
            vec![0],
        );

        // Part 1: id in [0..50), val in [0..50)
        insert_part(
            &engine,
            &files,
            &def,
            (0..50u64)
                .map(|i| {
                    vec![
                        Value::UInt64(i),
                        Value::Int64(i as i64),
                        Value::string(format!("p-{i}")),
                    ]
                })
                .collect(),
        );
        // Part 2: id in [100..150), val in [100..150)
        insert_part(
            &engine,
            &files,
            &def,
            (100..150u64)
                .map(|i| {
                    vec![
                        Value::UInt64(i),
                        Value::Int64(i as i64),
                        Value::string(format!("p-{i}")),
                    ]
                })
                .collect(),
        );

        let state = EngineState::new(Arc::clone(&files));
        let table = engine.open_table(&state, &def, &[]).unwrap();
        let rctx = ReadCtx::new(&files);

        // 1. PREWHERE: val >= 145 (eliminates Part 1 via part_predicate and 4 granules of Part 2).
        let call = Arc::new(
            coordinator_types::CompareSource::dispatch(
                ComparisonOp::GreaterOrEquals,
                coordinator_types::Collation::Binary,
                coordinator_types::ArgType::column(&DataType::Int64),
                coordinator_types::ArgType::constant(&DataType::Int64),
            )
            .unwrap(),
        );
        let prewhere = EvalExpr::Compare {
            op: ComparisonOp::GreaterOrEquals,
            null_safe: false,
            call,
            left: Box::new(EvalExpr::Column(1)),
            right: Box::new(EvalExpr::Literal(Value::Int64(145))),
        };
        let metrics = Arc::new(ScanMetrics::new());
        let req = ScanRequest {
            prewhere: Some(&prewhere),
            metrics: Some(&metrics),
            ..ScanRequest::default()
        };
        let mut cur = table.scan(rctx, &req).unwrap();
        let rows = drain_rows(cur.as_mut());
        assert_eq!(rows.len(), 5);
        let snap = metrics.snapshot();
        assert_eq!(snap.parts_total, 2);
        assert_eq!(snap.parts_read, 1);
        assert_eq!(snap.granules_total, 10);
        assert_eq!(snap.granules_pruned_prewhere, 9);
        assert_eq!(snap.granules_read, 1);
        assert_eq!(snap.rows_scanned, 50);
        assert_eq!(snap.rows_after_prewhere, 5);

        // 2. Runtime filter on PK `id` in {125}: prunes Part 1 at part level,
        //    prunes granules of Part 2 via RF PK envelope, and prunes non-matching rows.
        let memory = MemoryTracker::unlimited();
        let rf = Arc::new(RuntimeFilter::new(1, DataType::UInt64));
        let mut builder =
            RuntimeFilterBuilder::new(DataType::UInt64, DEFAULT_RUNTIME_FILTER_MAX_BYTES, &memory);
        builder.insert_u64(125);
        assert!(builder.finish_into(&rf));
        let binding = [RuntimeFilterBinding {
            column: 0,
            filter: rf,
        }];
        let metrics = Arc::new(ScanMetrics::new());
        let req = ScanRequest {
            runtime_filters: &binding,
            metrics: Some(&metrics),
            ..ScanRequest::default()
        };
        let mut cur = table.scan(rctx, &req).unwrap();
        let rows = drain_rows(cur.as_mut());
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Value::UInt64(125));
        let snap = metrics.snapshot();
        assert_eq!(snap.parts_total, 2);
        assert_eq!(snap.parts_pruned_runtime_filter, 1);
        assert_eq!(snap.parts_read, 1);
        assert_eq!(snap.granules_total, 5);
        assert!(snap.granules_pruned_runtime_filter >= 3);
        assert!(snap.rows_pruned_runtime_filter > 0);
        assert!(snap.granules_read >= 1);
    }

    #[test]
    fn metrics_parallel_scan_aggregates_lock_free_across_threads() {
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = ColumnStoreEngine::new();
        let def = parse_table(
            "CREATE TABLE t (id UInt64, val Int64, payload String) ENGINE = ColumnStore ORDER BY id SETTINGS index_step = 10",
            103,
            vec![0],
        );

        for part_idx in 0..2u64 {
            insert_part(
                &engine,
                &files,
                &def,
                (0..200u64)
                    .map(|i| {
                        let id = part_idx * 1000 + i;
                        vec![
                            Value::UInt64(id),
                            Value::Int64(id as i64),
                            Value::string(format!("row-{id:04}")),
                        ]
                    })
                    .collect(),
            );
        }

        let state = EngineState::new(Arc::clone(&files));
        let table = engine.open_table(&state, &def, &[]).unwrap();
        let rctx = ReadCtx::new(&files);
        let schema = Arc::new(BlockSchema::new(
            def.columns
                .iter()
                .map(|c| c.data_type.clone())
                .collect::<Vec<_>>(),
        ));

        let metrics = Arc::new(ScanMetrics::new());
        let req = ScanRequest {
            metrics: Some(&metrics),
            ..ScanRequest::default()
        };
        let morsels = table.parallel_scan(rctx, &req, 40).unwrap().unwrap();
        assert!(morsels.len() >= 4, "expected parallel split into morsels");

        let total_rows: usize = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..morsels.len())
                .map(|m| {
                    let morsels = Arc::clone(&morsels);
                    let schema = Arc::clone(&schema);
                    scope.spawn(move || {
                        let mut cur = morsels.open(m).unwrap();
                        drain_blocks(cur.as_mut(), &schema)
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).sum()
        });

        assert_eq!(total_rows, 400);
        let snap = metrics.snapshot();
        assert_eq!(snap.parts_total, 2);
        assert_eq!(
            snap.parts_read, 2,
            "parts_read must deduplicate across morsels"
        );
        assert_eq!(snap.granules_total, 40);
        assert_eq!(snap.granules_read, 40);
        assert_eq!(snap.rows_scanned, 400);
        assert!(snap.bytes_compressed > 0);
        assert!(snap.bytes_uncompressed > 0);
    }

    #[test]
    fn metrics_projection_used_sequential_and_parallel() {
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = ColumnStoreEngine::new();
        let mut def = parse_table(
            "CREATE TABLE t (id Int64, label String, payload String) ENGINE = ColumnStore ORDER BY id SETTINGS index_step = 1024",
            104,
            vec![0],
        );
        def.storage.projections = Some(Arc::new(vec![ProjectionDef {
            id: 77,
            name: "by_label".to_owned(),
            keys: vec![1],
            aggregates: Vec::new(),
        }]));

        let mut random = 123456789u64;
        let mut rows = Vec::with_capacity(8192);
        for i in 0..8192i64 {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            let key = match i % 19 {
                0 => "0".to_owned(),
                1 => "z".to_owned(),
                _ => format!("m{random:016x}"),
            };
            let label = format!("{:03}/{key}", i / 1024);
            rows.push(vec![
                Value::Int64(i / 512),
                Value::string(label),
                Value::string("payload-padding-value-for-projection-cost-check"),
            ]);
        }
        insert_part(&engine, &files, &def, rows);

        let state = EngineState::new(Arc::clone(&files));
        let table = engine.open_table(&state, &def, &[]).unwrap();
        let rctx = ReadCtx::new(&files);

        let target_val = [Value::string("000/0")];
        let bound = Some(KeyPrefix {
            values: &target_val,
            inclusive: true,
        });
        let proj_ranges = [ProjectionRange {
            id: 77,
            ranges: vec![KeyRange {
                low: bound,
                high: bound,
            }],
        }];

        // Sequential scan selects projection `by_label`.
        let seq_metrics = Arc::new(ScanMetrics::new());
        let req = ScanRequest {
            projection_ranges: &proj_ranges,
            metrics: Some(&seq_metrics),
            ..ScanRequest::default()
        };
        let mut cur = table.scan(rctx, &req).unwrap();
        let matched = drain_rows(cur.as_mut());
        assert_eq!(matched.len(), (0..1024).step_by(19).count());
        let snap = seq_metrics.snapshot();
        assert_eq!(snap.projection_used.as_deref(), Some("by_label"));
        assert_eq!(snap.parts_total, 1);
        assert_eq!(snap.parts_read, 1);
        assert_eq!(snap.granules_total, 8);
        assert_eq!(snap.granules_pruned_index, 7);
        assert_eq!(snap.granules_read, 1);

        // Parallel scan also records projection `by_label`.
        let par_metrics = Arc::new(ScanMetrics::new());
        let req = ScanRequest {
            projection_ranges: &proj_ranges,
            metrics: Some(&par_metrics),
            ..ScanRequest::default()
        };
        let morsels = table.parallel_scan(rctx, &req, 2048).unwrap().unwrap();
        let mut count = 0;
        for m in 0..morsels.len() {
            let mut cur = morsels.open(m).unwrap();
            count += drain_rows(cur.as_mut()).len();
        }
        assert_eq!(count, matched.len());
        let snap = par_metrics.snapshot();
        assert_eq!(snap.projection_used.as_deref(), Some("by_label"));
        assert_eq!(snap.parts_total, 1);
        assert_eq!(snap.parts_read, 1);
        assert_eq!(snap.granules_total, 8);
        assert_eq!(snap.granules_pruned_index, 7);
        assert_eq!(snap.granules_read, 1);
    }

    #[test]
    fn metrics_vector_and_text_search() {
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        files
            .caches()
            .get::<SkipCompilerSlot>()
            .set(Arc::new(SimpleSkipCompiler));
        let engine = ColumnStoreEngine::new();
        let def = parse_table(
            "CREATE TABLE docs (id UInt64, emb Array(Float32), body String, INDEX idx_vec emb TYPE vector_similarity('hnsw', 'l2_distance', 4) GRANULARITY 4, INDEX idx_txt body TYPE full_text('simple') GRANULARITY 4) ENGINE = ColumnStore ORDER BY id SETTINGS index_step = 8",
            105,
            vec![0],
        );
        let vec_id = def.skipping_indexes()[0].id;
        let txt_id = def.skipping_indexes()[1].id;

        let rows = (0..16u64)
            .map(|i| {
                let v = Value::Array(
                    vec![
                        Value::Float64(i as f64),
                        Value::Float64(0.0),
                        Value::Float64(0.0),
                        Value::Float64(0.0),
                    ]
                    .into_boxed_slice(),
                );
                let body = if i % 4 == 0 {
                    format!("rust database search engine doc {i}")
                } else {
                    format!("unrelated document number {i}")
                };
                vec![Value::UInt64(i), v, Value::string(body)]
            })
            .collect();
        insert_part(&engine, &files, &def, rows);

        let state = EngineState::new(Arc::clone(&files));
        let table = engine.open_table(&state, &def, &[]).unwrap();
        let rctx = ReadCtx::new(&files);
        let memory = MemoryTracker::unlimited();

        // 1. Vector HNSW search via parallel_vector_scan.
        let ref_vec = Value::Array(
            vec![
                Value::Float64(1.0),
                Value::Float64(0.0),
                Value::Float64(0.0),
                Value::Float64(0.0),
            ]
            .into_boxed_slice(),
        );
        let ref_ty = DataType::Array(Arc::new(DataType::Float32));
        let vec_metrics = Arc::new(ScanMetrics::new());
        let vec_req = ScanRequest {
            vector: Some(VectorScan {
                index: vec_id,
                reference: &ref_vec,
                reference_type: &ref_ty,
                candidates: 4,
                expansion_search: 16,
                exact: false,
            }),
            metrics: Some(&vec_metrics),
            ..ScanRequest::default()
        };
        let morsels = table
            .parallel_vector_scan(rctx, &vec_req, 8)
            .unwrap()
            .unwrap();
        let mut got = 0u64;
        for m in 0..morsels.len() {
            let mut cur = morsels.open_candidates(m, &[], &memory).unwrap();
            while cur.next_candidate().unwrap().is_some() {
                got += 1;
            }
        }
        morsels.rows_after_filter(got);
        let snap = vec_metrics.snapshot();
        assert_eq!(snap.search_strategy.as_deref(), Some("hnsw"));
        assert_eq!(snap.search_rounds, 1);
        assert!(snap.search_candidates >= 4);
        assert!(snap.search_rescored >= 4);
        assert_eq!(snap.search_after_filter, got);
        assert_eq!(snap.parts_total, 1);
        assert_eq!(snap.parts_read, 1);

        // 2. Full-text BM25 search via parallel_vector_scan.
        let txt_metrics = Arc::new(ScanMetrics::new());
        let txt_req = ScanRequest {
            text: Some(TextScan {
                index: txt_id,
                query: "rust database",
                candidates: 10,
                global_stats: None,
            }),
            metrics: Some(&txt_metrics),
            ..ScanRequest::default()
        };
        let morsels = table
            .parallel_vector_scan(rctx, &txt_req, 8)
            .unwrap()
            .unwrap();
        let mut txt_got = 0u64;
        for m in 0..morsels.len() {
            let mut cur = morsels.open_candidates(m, &[], &memory).unwrap();
            while cur.next_candidate().unwrap().is_some() {
                txt_got += 1;
            }
        }
        morsels.rows_after_filter(txt_got);
        let snap = txt_metrics.snapshot();
        assert_eq!(snap.search_strategy.as_deref(), Some("bm25"));
        assert_eq!(snap.search_rounds, 1);
        assert_eq!(snap.search_candidates, 4);
        assert_eq!(snap.search_after_filter, 4);
        assert_eq!(snap.parts_total, 1);
        assert_eq!(snap.parts_read, 1);

        // 3. Distributed search primitives: bm25_term_stats, global IDF override, and pinned snapshot fetch.
        let stats = table
            .bm25_term_stats(rctx, txt_id, "rust database")
            .unwrap()
            .expect("ColumnStore returns bm25_term_stats");
        assert_eq!(stats.total_docs, 16);
        assert!(stats.total_field_tokens > 0);
        assert_eq!(stats.term_doc_freqs.get("rust"), Some(&4));
        assert_eq!(stats.term_doc_freqs.get("database"), Some(&4));

        let mut local_best = 0.0f64;
        let mut locators = Vec::new();
        for m in 0..morsels.len() {
            let mut cur = morsels.open_candidates(m, &[], &memory).unwrap();
            while let Some(c) = cur.next_candidate().unwrap() {
                local_best = local_best.max(c.distance);
                locators.push(
                    morsels
                        .row_locator(c.address)
                        .expect("ColumnStore TextMorsels maps address to RowLocator"),
                );
            }
        }
        assert_eq!(locators.len(), 4);
        locators.reverse();
        locators.push(locators[0]);

        let global_stats = coordinator_storage::Bm25TermStats {
            total_docs: 10_000,
            total_field_tokens: 50_000,
            term_doc_freqs: std::collections::BTreeMap::from([
                ("rust".to_owned(), 4),
                ("database".to_owned(), 4),
            ]),
        };
        let global_morsels = table
            .parallel_vector_scan(
                rctx,
                &ScanRequest {
                    text: Some(TextScan {
                        index: txt_id,
                        query: "rust database",
                        candidates: 10,
                        global_stats: Some(&global_stats),
                    }),
                    ..ScanRequest::default()
                },
                8,
            )
            .unwrap()
            .unwrap();
        let mut global_best = 0.0f64;
        for m in 0..global_morsels.len() {
            let mut cur = global_morsels.open_candidates(m, &[], &memory).unwrap();
            while let Some(c) = cur.next_candidate().unwrap() {
                global_best = global_best.max(c.distance);
            }
        }
        assert!(global_best > local_best);

        let pinned = table
            .pin_search_snapshot(rctx)
            .unwrap()
            .expect("ColumnStore pins search snapshot");
        let before_block = pinned
            .fetch_by_locators(&locators, &[2, 0], &memory, &|| Ok(()))
            .unwrap();
        assert_eq!(before_block.rows(), locators.len());

        // Insert a second part and merge all parts via OPTIMIZE FINAL.
        let extra_rows = vec![vec![
            Value::UInt64(100),
            Value::Array(vec![Value::Float64(100.0); 4].into_boxed_slice()),
            Value::string("new merged row"),
        ]];
        insert_part(&engine, &files, &def, extra_rows);
        let opt_table = engine.open_table(&state, &def, &[]).unwrap();
        opt_table.optimize(rctx, None, true).unwrap();

        // Pinned snapshot still resolves the exact same rows in the exact same order.
        let after_block = pinned
            .fetch_by_locators(&locators, &[2, 0], &memory, &|| Ok(()))
            .unwrap();
        assert_eq!(after_block.rows(), before_block.rows());
        for r in 0..before_block.rows() {
            assert_eq!(after_block.row(r).unwrap(), before_block.row(r).unwrap());
        }
        assert_eq!(after_block.row(4).unwrap(), after_block.row(0).unwrap());
    }

    #[test]
    fn bm25_term_stats_multi_part_tombstones_global_idf_exact_match_and_locator_errors() {
        use coordinator_storage::{RowLocator, StorageTable};
        use coordinator_types::{Error, ErrorCode, Row};
        use std::collections::HashMap;

        let engine = ColumnStoreEngine::new();
        let memory = MemoryTracker::unlimited();

        let make_store = |table_id: u128| {
            let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
            files
                .caches()
                .get::<SkipCompilerSlot>()
                .set(Arc::new(SimpleSkipCompiler));
            let def = parse_table(
                "CREATE TABLE docs (id UInt64, body String, INDEX idx_txt body TYPE full_text('simple') GRANULARITY 4) ENGINE = ColumnStore ORDER BY id SETTINGS index_step = 4",
                table_id,
                vec![0],
            );
            let state = EngineState::new(Arc::clone(&files));
            (files, state, def)
        };

        let rows_of = |items: &[(u64, &str)]| -> Vec<Row> {
            items
                .iter()
                .map(|&(id, body)| vec![Value::UInt64(id), Value::string(body)])
                .collect()
        };

        let shard_a_part0: &[(u64, &str)] = &[
            (100, "alpha beta deleted document"),
            (101, "beta rare signal target"),
            (102, "alpha common filler one"),
            (103, "alpha common filler two"),
        ];
        let shard_a_part1: &[(u64, &str)] = &[
            (104, "alpha common filler three"),
            (105, "alpha common filler four"),
            (106, "beta second rare target"),
            (107, "alpha beta combined match"),
        ];
        let shard_b_part0: &[(u64, &str)] = &[
            (201, "alpha solitary shard match"),
            (202, "neutral filler text a"),
            (203, "neutral filler text b"),
        ];
        let shard_b_part1: &[(u64, &str)] = &[
            (204, "neutral filler text c"),
            (205, "neutral filler text d"),
            (206, "neutral filler text e"),
        ];

        let (files_a, state_a, def_a) = make_store(301);
        insert_part(&engine, &files_a, &def_a, rows_of(shard_a_part0));
        insert_part(&engine, &files_a, &def_a, rows_of(shard_a_part1));

        let (files_b, state_b, def_b) = make_store(302);
        insert_part(&engine, &files_b, &def_b, rows_of(shard_b_part0));
        insert_part(&engine, &files_b, &def_b, rows_of(shard_b_part1));

        let (files_all, state_all, def_all) = make_store(303);
        insert_part(&engine, &files_all, &def_all, rows_of(shard_a_part0));
        insert_part(&engine, &files_all, &def_all, rows_of(shard_a_part1));
        insert_part(&engine, &files_all, &def_all, rows_of(shard_b_part0));
        insert_part(&engine, &files_all, &def_all, rows_of(shard_b_part1));

        // Lightweight delete (tombstone) of row 100 in part 0 on both shard A and combined.
        let delete_first = |files: &Arc<dyn FileStore>, state: &EngineState, def: &TableDef| {
            let rctx = ReadCtx::new(files);
            let t = engine.open_table(state, def, &[]).unwrap();
            t.stage_row_deletes(rctx, &[RowLocator::new(0, 0)]).unwrap();
            let mut wctx = WriteCtx::new(files);
            t.prepare_statement(&mut wctx).unwrap();
            t.finish_statement(&mut wctx).unwrap();
        };
        delete_first(&files_a, &state_a, &def_a);
        delete_first(&files_all, &state_all, &def_all);

        let txt_a = def_a.skipping_indexes()[0].id;
        let txt_b = def_b.skipping_indexes()[0].id;
        let txt_all = def_all.skipping_indexes()[0].id;

        let table_a = engine.open_table(&state_a, &def_a, &[]).unwrap();
        let table_b = engine.open_table(&state_b, &def_b, &[]).unwrap();
        let table_all = engine.open_table(&state_all, &def_all, &[]).unwrap();

        let stats_a = table_a
            .bm25_term_stats(ReadCtx::new(&files_a), txt_a, "alpha beta")
            .unwrap()
            .unwrap();
        let stats_b = table_b
            .bm25_term_stats(ReadCtx::new(&files_b), txt_b, "alpha beta")
            .unwrap()
            .unwrap();
        let stats_all = table_all
            .bm25_term_stats(ReadCtx::new(&files_all), txt_all, "alpha beta")
            .unwrap()
            .unwrap();

        let mut combined = stats_a.clone();
        combined.merge_from(&stats_b);
        combined.clamp_invariants();
        assert_eq!(combined, stats_all);
        assert_eq!(combined.total_docs, 14);
        assert_eq!(combined.term_doc_freqs.get("alpha"), Some(&7));
        assert_eq!(combined.term_doc_freqs.get("beta"), Some(&4));

        let collect_scores = |table: &dyn StorageTable,
                              files: &Arc<dyn FileStore>,
                              idx_id: u128,
                              global: Option<&coordinator_storage::Bm25TermStats>|
         -> HashMap<u64, f64> {
            let rctx = ReadCtx::new(files);
            let morsels = table
                .parallel_vector_scan(
                    rctx,
                    &ScanRequest {
                        text: Some(TextScan {
                            index: idx_id,
                            query: "alpha beta",
                            candidates: 50,
                            global_stats: global,
                        }),
                        ..ScanRequest::default()
                    },
                    8,
                )
                .unwrap()
                .unwrap();
            let mut addrs = Vec::new();
            let mut score_by_addr = HashMap::new();
            for m in 0..morsels.len() {
                let mut cur = morsels.open_candidates(m, &[], &memory).unwrap();
                while let Some(c) = cur.next_candidate().unwrap() {
                    addrs.push(c.address);
                    score_by_addr.insert(c.address, c.distance);
                }
            }
            let mut out = HashMap::new();
            let mut mat = morsels.materialize(&addrs, &[0], &memory).unwrap();
            while let Some((addr, row)) = mat.next_addressed_row().unwrap() {
                let id = row[0].as_u64().unwrap();
                out.insert(id, score_by_addr[&addr]);
            }
            out
        };

        let ref_scores = collect_scores(table_all.as_ref(), &files_all, txt_all, None);
        assert!(
            !ref_scores.contains_key(&100),
            "tombstoned row 100 must be excluded"
        );

        let mut split_scores = collect_scores(table_a.as_ref(), &files_a, txt_a, Some(&combined));
        split_scores.extend(collect_scores(
            table_b.as_ref(),
            &files_b,
            txt_b,
            Some(&combined),
        ));
        assert_eq!(split_scores.len(), ref_scores.len());
        for (&id, &expected) in &ref_scores {
            let actual = split_scores[&id];
            assert!(
                (actual - expected).abs() < 1e-12,
                "ColumnStore global IDF mismatch for doc {id}: got {actual}, expected {expected}"
            );
        }

        // After OPTIMIZE FINAL merges parts and purges the tombstone, bm25_term_stats reflects live rows only.
        table_a
            .optimize(ReadCtx::new(&files_a), None, true)
            .unwrap();
        let table_a_after = engine.open_table(&state_a, &def_a, &[]).unwrap();
        let stats_a_after = table_a_after
            .bm25_term_stats(ReadCtx::new(&files_a), txt_a, "alpha beta")
            .unwrap()
            .unwrap();
        assert_eq!(stats_a_after.total_docs, 7);
        assert_eq!(stats_a_after.term_doc_freqs.get("alpha"), Some(&5));
        assert_eq!(stats_a_after.term_doc_freqs.get("beta"), Some(&3));

        // Stale/invalid locator and cancellation handling on PinnedTableSnapshot.
        let pinned = table_a_after
            .pin_search_snapshot(ReadCtx::new(&files_a))
            .unwrap()
            .unwrap();
        let bad_part = pinned
            .fetch_by_locators(&[RowLocator::new(999, 0)], &[0], &memory, &|| Ok(()))
            .unwrap_err();
        assert_eq!(bad_part.error_code(), ErrorCode::InternalError);
        let bad_col = pinned
            .fetch_by_locators(&[RowLocator::new(0, 0)], &[99], &memory, &|| Ok(()))
            .unwrap_err();
        assert_eq!(bad_col.error_code(), ErrorCode::InternalError);
        let cancelled = pinned
            .fetch_by_locators(&[RowLocator::new(0, 0)], &[0], &memory, &|| {
                Err(Error::new(ErrorCode::QueryWasCancelled, "cancelled"))
            })
            .unwrap_err();
        assert_eq!(cancelled.error_code(), ErrorCode::QueryWasCancelled);
    }

    #[test]
    fn bm25_term_stats_and_search_cover_unmaterialized_and_mixed_parts() {
        use coordinator_storage::TextScan;

        let engine = ColumnStoreEngine::new();
        let memory = MemoryTracker::unlimited();
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        files
            .caches()
            .get::<SkipCompilerSlot>()
            .set(Arc::new(SimpleSkipCompiler));
        let state = EngineState::new(Arc::clone(&files));

        // Part 0 written before the full-text index existed (no materialized index blocks).
        let def_before = parse_table(
            "CREATE TABLE docs (id UInt64, body String) ENGINE = ColumnStore ORDER BY id SETTINGS index_step = 4",
            401,
            vec![0],
        );
        insert_part(
            &engine,
            &files,
            &def_before,
            vec![
                vec![Value::UInt64(1), Value::string("alpha beta")],
                vec![Value::UInt64(2), Value::string("alpha gamma")],
                vec![Value::UInt64(3), Value::string("delta")],
            ],
        );

        // Simulate ALTER TABLE ADD INDEX before MATERIALIZE INDEX.
        let def_after = parse_table(
            "CREATE TABLE docs (id UInt64, body String, INDEX idx_txt body TYPE full_text('simple') GRANULARITY 4) ENGINE = ColumnStore ORDER BY id SETTINGS index_step = 4",
            401,
            vec![0],
        );
        let txt_id = def_after.skipping_indexes()[0].id;
        let table_unmat = engine.open_table(&state, &def_after, &[]).unwrap();

        let stats_unmat = table_unmat
            .bm25_term_stats(ReadCtx::new(&files), txt_id, "alpha beta")
            .unwrap()
            .expect("bm25_term_stats must cover unmaterialized parts");
        assert_eq!(stats_unmat.total_docs, 3);
        assert_eq!(stats_unmat.total_field_tokens, 5);
        assert_eq!(stats_unmat.term_doc_freqs.get("alpha"), Some(&2));
        assert_eq!(stats_unmat.term_doc_freqs.get("beta"), Some(&1));

        // Passing those global_stats back must return all 2 matches (never empty-corpus short-circuit).
        let morsels = table_unmat
            .parallel_vector_scan(
                ReadCtx::new(&files),
                &ScanRequest {
                    text: Some(TextScan {
                        index: txt_id,
                        query: "alpha beta",
                        candidates: 10,
                        global_stats: Some(&stats_unmat),
                    }),
                    ..ScanRequest::default()
                },
                8,
            )
            .unwrap()
            .unwrap();
        let mut found = 0usize;
        for m in 0..morsels.len() {
            let mut cur = morsels.open_candidates(m, &[], &memory).unwrap();
            while let Some(c) = cur.next_candidate().unwrap() {
                assert!(c.distance > 0.0);
                found += 1;
            }
        }
        assert_eq!(found, 2);

        // Insert Part 1 with materialized full-text index blocks; stats must combine both parts.
        insert_part(
            &engine,
            &files,
            &def_after,
            vec![
                vec![Value::UInt64(4), Value::string("beta epsilon")],
                vec![Value::UInt64(5), Value::string("zeta")],
            ],
        );
        let table_mixed = engine.open_table(&state, &def_after, &[]).unwrap();
        let stats_mixed = table_mixed
            .bm25_term_stats(ReadCtx::new(&files), txt_id, "alpha beta")
            .unwrap()
            .unwrap();
        assert_eq!(stats_mixed.total_docs, 5);
        assert_eq!(stats_mixed.total_field_tokens, 8);
        assert_eq!(stats_mixed.term_doc_freqs.get("alpha"), Some(&2));
        assert_eq!(stats_mixed.term_doc_freqs.get("beta"), Some(&2));
    }
}
