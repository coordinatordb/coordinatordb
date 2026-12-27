/*! Count and sum a probe key using build-side multiplicities. A left join
 * contributes the probe once, plus one copy for each additional match. */
use super::runtime_filter::JoinRuntimeFilters;
use super::*;
use coordinator_storage::{KeyPrefix, KeyRange, ReadCtx, ScanRequest, StorageTable};
use coordinator_types::DataType::{String as Bytes, UInt64};

type Counts = HashMap<u64, HashMap<Box<[u8]>, u64>>;

pub(super) fn build<'e>(
    a: &'e coordinator_plan::Aggregate,
    j: &'e Join,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    if a.phase != coordinator_plan::AggregatePhase::Single
        || !matches!(j.join_type, JoinType::Left | JoinType::Inner)
        || j.on.is_some()
        || !a.group_by.is_empty()
        || !a.grouping_sets.is_empty()
        || a.totals_set_id.is_some()
        || a.having.is_some()
    {
        return Ok(None);
    }
    let JoinStrategy::Hash {
        left_keys,
        right_keys,
        key_types,
        key_collations,
    } = &j.strategy
    else {
        return Ok(None);
    };
    let (int, text) = match key_types.as_slice() {
        [UInt64, Bytes] => (0, 1),
        [Bytes, UInt64] => (1, 0),
        _ => return Ok(None),
    };
    let (
        EvalExpr::Column(id),
        EvalExpr::Column(label),
        EvalExpr::Column(right_id),
        EvalExpr::Column(right_label),
    ) = (
        &left_keys[int],
        &left_keys[text],
        &right_keys[int],
        &right_keys[text],
    )
    else {
        return Ok(None);
    };
    if key_collations.iter().any(|&c| c != Collation::Binary)
        || !a.aggregates.iter().all(|call| {
            !call.distinct
                && call.filter.is_none()
                && call.params.is_empty()
                && call.order_by.is_empty()
                && ((call.func.is_row_count() && call.args.is_empty())
                    || (call.bound.kernel.is_unsigned_sum()
                        && call.arg_types == [UInt64]
                        && matches!(call.args.as_slice(), [EvalExpr::Column(i)] if i == id)))
        })
    {
        return Ok(None);
    }
    let leaf = match j.left.as_ref() {
        PlanNode::Parallel { input } => input.as_ref(),
        leaf => leaf,
    };
    let (db, name) = match leaf {
        PlanNode::SeqScan(s) => (s.db, &s.table),
        PlanNode::SortingKeyScan(s)
            if !s.final_merge
                && s.key.is_empty()
                && s.prewhere.is_none()
                && s.indexes.is_empty()
                && s.projection_keys.is_empty()
                && s.partition_filter.is_empty()
                && s.vector.is_none()
                && s.text.is_none()
                && s.qbit.is_none()
                && s.aggregate_projection.is_none() =>
        {
            (s.db, &s.table)
        }
        _ => return Ok(None),
    };
    let def = crate::row::resolve_base_table(env.catalog, db, name)?;
    let Some(key) = &def.storage.sorting_key else {
        return Ok(None);
    };
    if key.primary_len < 2
        || !def
            .storage
            .capabilities
            .contains(coordinator_catalog::Capability::DataSkippingIndex)
        || !matches!(&key.columns[..2], [x,y] if (x == id && y == label) || (x == label && y == id))
        || def.columns[*id].data_type != UInt64
        || def.columns[*label].data_type != Bytes
        || [*id, *label]
            .iter()
            .any(|&i| def.columns[i].generated.is_some() || def.columns[i].has_computed_default())
        || estimated_join_rows(&j.right, env)?.is_none_or(|rows| rows > 4096)
    {
        return Ok(None);
    }
    let table = env.storage.table(env.catalog, db, def)?;
    let ctx = env.storage.read(db)?;
    let right_node = match j.right.as_ref() {
        PlanNode::Parallel { input } => input.as_ref(),
        node => node,
    };
    let Some(right) = super::super::block::build(right_node, env, &[])? else {
        return Ok(None);
    };
    if right.schema().is_none_or(|s| {
        s.types().get(*right_id) != Some(&UInt64) || s.types().get(*right_label) != Some(&Bytes)
    }) {
        return Ok(None);
    }
    let schema = Arc::new(BlockSchema::new(
        def.columns
            .iter()
            .map(|c| c.data_type.clone())
            .collect::<Vec<_>>(),
    ));
    Ok(Some(Box::new(Weighted {
        table,
        ctx,
        right: Some(right),
        right_id: *right_id,
        right_label: *right_label,
        schema,
        output: Arc::new(BlockSchema::new(vec![UInt64; a.aggregates.len()])),
        sums: a
            .aggregates
            .iter()
            .map(|c| !c.func.is_row_count())
            .collect(),
        id: *id,
        label: *label,
        id_first: key.columns[0] == *id,
        outer: matches!(j.join_type, JoinType::Left),
        runtime_filters: &j.runtime_filters,
    })))
}

struct Weighted<'e> {
    table: &'e dyn StorageTable,
    ctx: ReadCtx<'e>,
    right: Option<Box<dyn BlockCursor + 'e>>,
    right_id: usize,
    right_label: usize,
    schema: Arc<BlockSchema>,
    output: Arc<BlockSchema>,
    sums: Vec<bool>,
    id: usize,
    label: usize,
    id_first: bool,
    outer: bool,
    runtime_filters: &'e [coordinator_plan::RuntimeFilterProducer],
}

#[derive(Default)]
struct Totals {
    rows: u64,
    sum: u64,
}

impl Totals {
    fn add(&mut self, other: Self) {
        self.rows = self.rows.saturating_add(other.rows);
        self.sum = self.sum.wrapping_add(other.sum);
    }
}

/** The scan may return an entire candidate granule. Verify both key components
 * before applying its weight, even for a primary-key point range. */
struct Probe {
    keys: Counts,
    bounds: (u64, u64),
    id: usize,
    label: usize,
}

impl Probe {
    fn fold(&self, block: &Block, base: bool, out: &mut Totals) -> Result<()> {
        let id = block.column(self.id)?;
        if base {
            out.rows = out.rows.saturating_add(block.rows() as u64);
            if let Some((b, RowSelection::All)) = id.buffer()
                && let ColumnView::UInt64(values) = b.view().values
            {
                out.sum = values.iter().fold(out.sum, |a, &v| a.wrapping_add(v));
                return Ok(());
            }
            for row in 0..block.rows() {
                out.sum = out
                    .sum
                    .wrapping_add(id.as_u64(row).expect("UInt64 probe key"));
            }
            return Ok(());
        }
        let labels = block.column(self.label)?;
        for row in 0..block.rows() {
            let value = id.as_u64(row).expect("UInt64 probe key");
            if value >= self.bounds.0
                && value <= self.bounds.1
                && let Some(bucket) = self.keys.get(&value)
                && let Some(weight) = labels.as_bytes(row).and_then(|text| bucket.get(text))
            {
                out.rows = out.rows.saturating_add(*weight);
                out.sum = out.sum.wrapping_add(weight.wrapping_mul(value));
            }
        }
        Ok(())
    }
}

impl Weighted<'_> {
    fn scan(
        &self,
        rt: &mut Runtime,
        probe: &Arc<Probe>,
        ranges: &[KeyRange<'_>],
        base: bool,
    ) -> Result<Totals> {
        let columns = [self.id, self.label];
        let scan_metrics = rt
            .profiler()
            .and_then(|profiler| profiler.ensure_current_scan_metrics());
        let req = ScanRequest {
            columns: Some(&columns[..if base { 1 } else { 2 }]),
            key_ranges: ranges,
            probe_read_ahead: !base,
            metrics: scan_metrics.as_ref(),
            ..Default::default()
        };
        let workers = rt.query_settings().workers();
        let tasks = if workers > 1 {
            self.table
                .parallel_scan(self.ctx, &req, rt.query_settings().merge_min_rows_per_task)?
        } else {
            None
        };
        let mut total = Totals::default();
        if let Some(tasks) = tasks {
            tasks.track_memory(rt.memory());
            let next = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let jobs = (0..workers.min(tasks.len()))
                .map(|_| {
                    let (next, tasks, schema, probe) = (
                        next.clone(),
                        tasks.clone(),
                        self.schema.clone(),
                        probe.clone(),
                    );
                    let check = rt.statement_check();
                    let process = rt.query_status();
                    crate::pipeline::Processor::new(Vec::new(), move || {
                        let _thread = process.as_ref().map(QueryStatus::enter_thread);
                        let mut total = Totals::default();
                        loop {
                            let task = next.fetch_add(1, Ordering::Relaxed);
                            if task >= tasks.len() {
                                break;
                            }
                            let mut cursor = tasks.open(task)?;
                            while let Some(block) = cursor.next_block(&schema)? {
                                check.check()?;
                                if let Some(p) = &process {
                                    p.add_read(block.rows() as u64, block.estimated_bytes());
                                }
                                probe.fold(&block, base, &mut total)?;
                            }
                        }
                        Ok(total)
                    })
                })
                .collect();
            for result in crate::pipeline::run(workers, jobs)? {
                total.add(result);
            }
        } else {
            let mut cursor = self.table.scan(self.ctx, &req)?;
            while let Some(block) = cursor.next_block(&self.schema)? {
                rt.check_deadline()?;
                rt.process_block_read(&block);
                rt.check_read_rows_limit()?;
                probe.fold(&block, base, &mut total)?;
            }
        }
        Ok(total)
    }
}

impl BlockCursor for Weighted<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(self.output.clone())
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        let Some(mut right) = self.right.take() else {
            return Ok(None);
        };
        JoinRuntimeFilters::bypass_all(rt, self.runtime_filters);
        let mut keys = Counts::new();
        let mut held = Reservation::batched(rt.memory());
        while let Some(block) = right.next_block(rt)? {
            rt.check_deadline()?;
            let (ids, labels) = (
                block.column(self.right_id)?,
                block.column(self.right_label)?,
            );
            for row in 0..block.rows() {
                if let (Some(id), Some(label)) = (ids.as_u64(row), labels.as_bytes(row)) {
                    let bucket = keys.entry(id).or_default();
                    if let Some(count) = bucket.get_mut(label) {
                        *count += 1;
                    } else {
                        held.grow((label.len() + 128) as u64)?;
                        bucket.insert(label.into(), 1);
                    }
                }
            }
        }
        if self.outer {
            for bucket in keys.values_mut() {
                bucket.retain(|_, count| {
                    *count -= 1;
                    *count > 0
                });
            }
            keys.retain(|_, bucket| !bucket.is_empty());
        }
        let mut points = Vec::new();
        for (&id, bucket) in &keys {
            for text in bucket.keys() {
                held.grow(
                    (size_of::<[Value; 2]>() + size_of::<KeyRange<'_>>() + text.len()) as u64,
                )?;
                let mut point = [Value::UInt64(id), Value::string(text)];
                if !self.id_first {
                    point.swap(0, 1);
                }
                points.push(point);
            }
        }
        let ranges: Vec<_> = points
            .iter()
            .map(|point| {
                let bound = Some(KeyPrefix {
                    values: point,
                    inclusive: true,
                });
                KeyRange {
                    low: bound,
                    high: bound,
                }
            })
            .collect();
        let bounds = keys.keys().fold((u64::MAX, 0), |(low, high), &id| {
            (low.min(id), high.max(id))
        });
        let probe = Arc::new(Probe {
            keys,
            bounds,
            id: self.id,
            label: self.label,
        });
        let mut total = Totals::default();
        rt.process_total_rows(self.table.total_rows(self.ctx)?);
        if self.outer {
            total = self.scan(rt, &probe, &[], true)?;
        }
        if !ranges.is_empty() {
            total.add(self.scan(rt, &probe, &ranges, false)?);
        }
        let row = self
            .sums
            .iter()
            .map(|sum| Value::UInt64(if *sum { total.sum } else { total.rows }))
            .collect();
        Ok(Some(Block::from_rows(self.output.clone(), vec![row])?))
    }
}
