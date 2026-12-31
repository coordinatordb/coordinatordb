/*! Bounded aggregation runs. Sorting by the encoded canonical group key makes every
 * partial of a group adjacent, including signed zeros and nested keys. The merge
 * holds one group at a time regardless of key distribution. Completed groups feed the output cursor directly. */
use super::*;
use crate::memory::MemoryTracker;
use crate::ops::sort::{MemoryRun, SortRun, SpillRuns, disk_run, write_items};
use crate::spill::SpillManager;
use coordinator_expr::SortKey;

mod partition;
use partition::Partitions;

#[allow(clippy::large_enum_variant)]
pub(crate) enum Batch {
    Sorted(Runs),
    Partitioned(Partitions),
}

const GROUP_ORDER: &[SortKey] = &[SortKey {
    expr: EvalExpr::Column(0),
    ty: DataType::String,
    desc: false,
    nulls_first: None,
    collation: Collation::Binary,
}];
const PAYLOAD: &[DataType] = &[DataType::String];

/**
 * Map value types to the types produced by [`row_key`] for external-sort key encoding.
 *
 * Under a non-binary collation, [`crate::keys::cell_key`] replaces every `Value::String`
 * reached through `Nullable`, `LowCardinality`, `Array`, `Nested`, and `Tuple` with
 * variable-length collation sort-key bytes. Any `FixedString(N)` reached along those paths
 * therefore no longer has length `N` and must be encoded as length-prefixed `String`.
 */
pub(super) fn key_encoding_types(types: &[DataType], collations: &[Collation]) -> Vec<DataType> {
    fn map_collated(ty: &DataType) -> DataType {
        match ty {
            DataType::FixedString(_) => DataType::String,
            DataType::Nullable(inner) => DataType::Nullable(Arc::new(map_collated(inner))),
            DataType::LowCardinality(inner) => {
                DataType::LowCardinality(Arc::new(map_collated(inner)))
            }
            DataType::Array(inner) => DataType::Array(Arc::new(map_collated(inner))),
            DataType::Tuple(def) => DataType::Tuple(Arc::new(coordinator_types::TupleDef {
                elements: def.elements.iter().map(map_collated).collect(),
                names: def.names.clone(),
            })),
            DataType::Nested(def) => DataType::Nested(Arc::new(coordinator_types::TupleDef {
                elements: def.elements.iter().map(map_collated).collect(),
                names: def.names.clone(),
            })),
            other => other.clone(),
        }
    }
    types
        .iter()
        .enumerate()
        .map(|(i, ty)| {
            let collation = collations.get(i).copied().unwrap_or(Collation::Binary);
            if collation.is_binary() {
                ty.clone()
            } else {
                map_collated(ty)
            }
        })
        .collect()
}

pub(crate) struct Runs {
    readers: SpillRuns,
    items: Vec<HeapItem<'static>>,
    held: Reservation,
}

impl Runs {
    fn new(memory: &MemoryTracker) -> Self {
        Self {
            readers: SpillRuns::default(),
            items: Vec::new(),
            held: Reservation::spillable(memory),
        }
    }

    fn push(
        &mut self,
        item: HeapItem<'static>,
        types: &[DataType],
        manager: &SpillManager,
        budget: u64,
    ) -> Result<()> {
        let bytes = item.bytes();
        if !self.items.is_empty() && self.held.bytes().saturating_add(bytes) > budget {
            self.flush(manager, types, budget)?;
        }
        if let Err(error) = self.held.grow(bytes) {
            if self.items.is_empty() {
                return Err(error);
            }
            self.flush(manager, types, budget)?;
            self.held.grow(bytes)?;
        }
        self.items.push(item);
        Ok(())
    }

    fn flush(&mut self, manager: &SpillManager, types: &[DataType], budget: u64) -> Result<()> {
        if let Some(item) = self.items.first() {
            let keys = item.sort_keys;
            let reader = write_items(manager, &mut std::mem::take(&mut self.items), keys, types)?;
            self.held.shrink(self.held.bytes());
            self.readers
                .add(reader, manager, keys, types, usize::MAX, budget)?;
        }
        Ok(())
    }

    fn append<'k>(
        mut self,
        runs: &mut Vec<Box<dyn SortRun<'k> + 'k>>,
        keys: &'k [SortKey],
        types: &[DataType],
    ) {
        runs.extend(
            self.readers
                .into_readers()
                .map(|r| disk_run(r, keys, types)),
        );
        if !self.items.is_empty() {
            self.items.sort_unstable_by(HeapItem::output_cmp);
            runs.push(MemoryRun::reserved(self.items, self.held));
        }
    }
}

/** One worker's local aggregate table and its sorted, independently mergeable runs. */
pub(crate) struct GroupWriter {
    manager: Arc<SpillManager>,
    budget: u64,
    memory: MemoryTracker,
    partial: bool,
    local_rows: usize,
    keys: Option<HashMap<u64, u128>>,
    partitions: Option<Partitions>,
    string_columns: Option<(usize, usize)>,
    groups: Vec<GroupState>,
    index: HashMap<Vec<BlockKey>, usize>,
    held: Reservation,
    runs: Runs,
    scratch: Vec<Value>,
}

impl GroupWriter {
    pub(crate) fn new(
        a: &Aggregate,
        manager: Arc<SpillManager>,
        memory: &MemoryTracker,
        budget: u64,
    ) -> Self {
        let partial = a.aggregates.iter().all(|call| {
            !call.distinct
                && call.order_by.is_empty()
                && call.func.merges_in_any_order_with_params(
                    &call.params,
                    &call.arg_types,
                    call.arg_collations
                        .first()
                        .copied()
                        .unwrap_or(Collation::Binary),
                )
        });
        let budget = SpillManager::working_budget(memory, budget);
        let count_distinct = matches!(a.aggregates.as_slice(), [call] if call.distinct && call.order_by.is_empty() && call.func.is_row_count());
        let string_columns = Self::string_distinct_columns(a);
        let partitions = (a.grouping_sets.is_empty()
            && a.aggregates.iter().all(|call| call.order_by.is_empty())
            && ((budget >= 256 * 1024 && ((partial && !a.group_by.is_empty()) || count_distinct))
                || (budget >= 8 * 1024
                    && (memory.limit() == 0 || memory.limit() >= 4 * 1024 * 1024)
                    && string_columns.is_some())))
        .then(|| {
            let mut partitions = Partitions::new(memory, count_distinct);
            partitions.string_distinct = string_columns.is_some();
            partitions
        });
        Self {
            partitions,
            string_columns,
            manager,
            budget: budget.max(1),
            memory: memory.clone(),
            partial,
            local_rows: 0,
            keys: (a.group_types == [DataType::UInt64] && distinct_key(a)).then(HashMap::new),
            groups: Vec::new(),
            index: HashMap::new(),
            held: Reservation::spillable(memory),
            runs: Runs::new(memory),
            scratch: Vec::new(),
        }
    }

    fn record(&mut self, key: &[Value], a: &Aggregate, seq: u128, payload: Vec<u8>) -> Result<()> {
        let mut bytes = Vec::new();
        let key_types = a.output_key_types();
        let key_collations = a.output_key_collations();
        let encoded_types = key_encoding_types(&key_types, &key_collations);
        write_values(&encoded_types, &row_key(key, &key_collations), &mut bytes)?;
        self.runs.push(
            HeapItem {
                keys: vec![Value::String(bytes.into())],
                seq,
                row: vec![Value::String(payload.into())],
                sort_keys: GROUP_ORDER,
            },
            PAYLOAD,
            &self.manager,
            self.budget.saturating_sub(self.held.bytes()),
        )
    }

    /** Keep only the first input position for a bare UInt64 key. A sparse key costs
     * one entry regardless of its value, including under small spill thresholds. */
    fn unsigned_key(&mut self, a: &Aggregate, key: u64, first: u128) -> Result<()> {
        let keys = self.keys.as_mut().expect("unsigned grouping");
        let capacity = keys.capacity();
        keys.entry(key)
            .and_modify(|seq| *seq = (*seq).min(first))
            .or_insert(first);
        if keys.capacity() != capacity {
            self.held
                .grow(((keys.capacity() - capacity) * (size_of::<(u64, u128)>() + 8)) as u64)?;
        }
        if self.held.bytes() >= self.budget / 4 {
            self.flush_keys(a)?;
        }
        Ok(())
    }

    fn flush_keys(&mut self, a: &Aggregate) -> Result<()> {
        let Some(keys) = self.keys.as_mut() else {
            return Ok(());
        };
        for (key, first) in std::mem::take(keys) {
            let values = [Value::UInt64(key)];
            let mut payload = vec![1];
            write_values(&a.group_types, &values, &mut payload)?;
            if let Some(partitions) = &mut self.partitions {
                partitions.state(a, &values, first, payload, &self.manager, self.budget)?;
            } else {
                self.record(&values, a, first, payload)?;
            }
        }
        self.held.shrink(self.held.bytes());
        Ok(())
    }

    fn spill_groups(&mut self, a: &Aggregate) -> Result<()> {
        self.index = HashMap::new();
        let key_types = a.output_key_types();
        for g in std::mem::take(&mut self.groups) {
            self.held.shrink(g.held_bytes(&[]) as u64);
            let mut payload = vec![1];
            write_values(&key_types, &g.key_vals, &mut payload)?;
            for state in &g.aggs {
                state.acc.write_state(&mut payload)?;
            }
            if let Some(partitions) = &mut self.partitions {
                partitions.state(a, &g.key_vals, g.first, payload, &self.manager, self.budget)?;
            } else {
                self.record(&g.key_vals, a, g.first, payload)?;
            }
        }
        self.held = Reservation::spillable(&self.memory);
        Ok(())
    }

    pub(crate) fn block<C: EvalContext + coordinator_functions::TableFunctionContext>(
        &mut self,
        a: &Aggregate,
        block: &Block,
        first: u128,
        ctx: &mut C,
    ) -> Result<()> {
        if self.keys.is_some() {
            ctx.check_deadline()?;
            let column =
                coordinator_expr::eval_block(&a.group_by[0], &DataType::UInt64, block, ctx)?;
            return for_each_u64(&column, |row, key| {
                self.unsigned_key(a, key, first + row as u128)
            });
        }
        if let Some((group, value)) = self.string_columns {
            let groups = block.column(group)?;
            let values = block.column(value)?;
            if let Some(partitions) = &mut self.partitions
                && partitions.string_distinct
            {
                let view = values
                    .buffer()
                    .map(|(buffer, selection)| (buffer.view(), selection));
                return for_each_u64(groups, |row, group| {
                    if row % 1024 == 0 {
                        self.manager.check.check()?;
                    }
                    let key = match &view {
                        Some((view, selection)) => {
                            let source = selection.source_row(row);
                            if view.is_null(source) {
                                None
                            } else {
                                view.as_bytes(source)
                            }
                        }
                        None => values.as_bytes(row),
                    };
                    let materialized;
                    let key =
                        if key.is_none() && !values.is_null(row) {
                            materialized = values.value(row)?;
                            Some(materialized.as_bytes().ok_or_else(|| {
                                Error::internal("expected binary string argument")
                            })?)
                        } else {
                            key
                        };
                    partitions.string_pair(
                        group,
                        key,
                        first + row as u128,
                        &self.manager,
                        self.budget,
                    )
                });
            }
            if self.string_distinct_block(a, groups, values, first)? {
                return Ok(());
            }
        }
        let mut start = 0;
        while start < block.rows() {
            ctx.check_deadline()?;
            // Bound the working batch even when the threshold is smaller than one input block.
            let per_row = (128 + 64 * (a.aggregates.len() + a.group_by.len())) as u64;
            let table_budget = if self.partitions.is_some() {
                self.budget / 2
            } else {
                self.budget
            };
            let available = table_budget.saturating_sub(self.held.bytes());
            let count = (available / per_row).clamp(1, 8192) as usize;
            let end = (start + count).min(block.rows());
            let batch = block.slice(start..end)?;
            if !self.partial {
                self.raw_block(a, &batch, first + start as u128, ctx)?;
                start = end;
                continue;
            }
            let created = if a.grouping_sets.is_empty() {
                ingest_grouped_block(
                    a,
                    ctx,
                    &batch,
                    &mut self.groups,
                    &mut None,
                    &mut self.index,
                    &mut self.held,
                    &mut self.scratch,
                    false,
                )?
            } else {
                ingest_multi_set_block(
                    a,
                    ctx,
                    &batch,
                    first + start as u128,
                    &mut self.groups,
                    &mut self.index,
                    &mut self.held,
                    &mut self.scratch,
                    false,
                )?
            };
            let initial = self.groups.len() - created.len();
            for (group, row) in self.groups[initial..].iter_mut().zip(created) {
                group.first = first + (start + row) as u128;
            }
            self.local_rows = self.local_rows.saturating_add(batch.rows());
            if self.held.bytes() + self.runs.held.bytes()
                >= table_budget.saturating_sub(per_row).max(1)
            {
                // When nearly every input creates a group, partition subsequent rows directly.
                if self.partitions.is_some() && self.groups.len() > self.local_rows / 2 {
                    self.partial = false;
                }
                self.local_rows = 0;
                self.spill_groups(a)?;
                self.runs.flush(&self.manager, PAYLOAD, self.budget)?;
            }
            start = end;
        }
        Ok(())
    }

    pub(in crate::ops) fn string_distinct_columns(a: &Aggregate) -> Option<(usize, usize)> {
        if !a.grouping_sets.is_empty() {
            return None;
        }
        let [call] = a.aggregates.as_slice() else {
            return None;
        };
        let [EvalExpr::Column(group)] = a.group_by.as_slice() else {
            return None;
        };
        let [EvalExpr::Column(value)] = call.args.as_slice() else {
            return None;
        };
        if !call.distinct
            || !call.order_by.is_empty()
            || !call.func.is_row_count()
            || call.filter.is_some()
            || call
                .arg_collations
                .iter()
                .any(|&collation| collation != Collation::Binary)
            || !call.arg_types[0].base().is_string_or_fixed_string()
            || !matches!(
                a.group_types[0],
                DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
            )
        {
            return None;
        }
        Some((*group, *value))
    }

    /** Repeated rows need only one spill record per group and argument in a batch.
     * Keep one NULL record so a group with no non-NULL arguments still appears. */
    fn string_distinct_block(
        &mut self,
        a: &Aggregate,
        groups: &Column,
        values: &Column,
        first: u128,
    ) -> Result<bool> {
        let slots = ((self.budget / 128) as usize).min(4096);
        if slots < 32 {
            return Ok(false);
        }
        let mut reservation = Reservation::new(&self.memory);
        if reservation
            .grow((slots * 2 * (size_of::<(u64, Option<&[u8]>)>() + 1)) as u64)
            .is_err()
        {
            return Ok(false);
        }
        let mut seen = hashbrown::HashSet::with_capacity(slots);
        let view = values
            .buffer()
            .map(|(buffer, selection)| (buffer.view(), selection));
        if view.as_ref().is_some_and(|(view, _)| {
            !matches!(
                view.values,
                ColumnView::Strings { .. }
                    | ColumnView::Fixed { .. }
                    | ColumnView::Dictionary { .. }
            )
        }) {
            return Ok(false);
        }
        for row in 0..groups.len() {
            if row % 1024 == 0 {
                self.manager.check.check()?;
            }
            let group = groups
                .as_u64(row)
                .ok_or_else(|| Error::internal("expected unsigned group key"))?;
            let key = match &view {
                Some((view, selection)) => {
                    let pos = selection.source_row(row);
                    if view.is_null(pos) {
                        None
                    } else {
                        view.as_bytes(pos)
                    }
                }
                None => values.as_bytes(row),
            };
            if seen.len() == slots {
                seen.clear();
            }
            if seen.insert((group, key)) {
                self.raw(
                    a,
                    AggRecord {
                        key_vals: vec![Value::UInt64(group)],
                        args: vec![Some(vec![key.map_or(Value::Null, Value::string)])],
                        order_keys: vec![None],
                        seq: first + row as u128,
                    },
                )?;
            }
        }
        Ok(true)
    }

    /** Evaluate each argument (and ORDER BY) column only on the rows kept by that aggregate's FILTER. */
    fn raw_block<C: EvalContext>(
        &mut self,
        a: &Aggregate,
        block: &Block,
        first: u128,
        ctx: &mut C,
    ) -> Result<()> {
        let keys = a
            .group_by
            .iter()
            .zip(&a.group_types)
            .map(|(expr, ty)| coordinator_expr::eval_block(expr, ty, block, ctx))
            .collect::<Result<Vec<_>>>()?;
        let mut calls = Vec::with_capacity(a.aggregates.len());
        for call in &a.aggregates {
            let selection = match &call.filter {
                Some(expr) => eval_block_auto(expr, block, ctx)?.true_selection(),
                None => RowSelection::All,
            };
            let input = block.selected(selection.clone())?;
            let args = call
                .args
                .iter()
                .zip(&call.arg_types)
                .map(|(expr, ty)| coordinator_expr::eval_block(expr, ty, &input, ctx))
                .collect::<Result<Vec<_>>>()?;
            let order_cols = call
                .order_by
                .iter()
                .map(|key| coordinator_expr::eval_block(&key.expr, &key.ty, &input, ctx))
                .collect::<Result<Vec<_>>>()?;
            calls.push((selection, args, order_cols, !call.order_by.is_empty(), 0));
        }
        for row in 0..block.rows() {
            let raw_keys = keys
                .iter()
                .map(|c| c.value(row))
                .collect::<Result<Vec<_>>>()?;
            let mut args = Vec::with_capacity(calls.len());
            let mut order_keys = Vec::with_capacity(calls.len());
            for (selection, columns, order_cols, has_order, next) in &mut calls {
                if *next < selection.len(block.rows()) && selection.source_row(*next) == row {
                    args.push(Some(
                        columns
                            .iter()
                            .map(|c| c.value(*next))
                            .collect::<Result<Vec<_>>>()?,
                    ));
                    if *has_order {
                        order_keys.push(Some(
                            order_cols
                                .iter()
                                .map(|c| c.value(*next))
                                .collect::<Result<Vec<_>>>()?,
                        ));
                    } else {
                        order_keys.push(None);
                    }
                    *next += 1;
                } else {
                    args.push(None);
                    order_keys.push(None);
                }
            }
            if a.grouping_sets.is_empty() {
                self.raw(
                    a,
                    AggRecord {
                        key_vals: raw_keys,
                        args,
                        order_keys,
                        seq: first + row as u128,
                    },
                )?;
            } else {
                for (set_id, gset) in a.grouping_sets.iter().enumerate() {
                    let mut key_vals = Vec::with_capacity(a.group_by.len() + 1);
                    for (k, raw_key) in raw_keys.iter().enumerate() {
                        if gset.keys.contains(&k) {
                            key_vals.push(raw_key.clone());
                        } else {
                            key_vals.push(a.grouping_set_fill(k));
                        }
                    }
                    key_vals.push(Value::UInt64(set_id as u64));
                    self.raw(
                        a,
                        AggRecord {
                            key_vals,
                            args: args.clone(),
                            order_keys: order_keys.clone(),
                            seq: first + row as u128,
                        },
                    )?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn raw(&mut self, a: &Aggregate, mut record: AggRecord) -> Result<()> {
        if self.keys.is_some() {
            let key = record.key_vals[0]
                .as_u64()
                .ok_or_else(|| Error::internal("an unsigned group key has no integer value"))?;
            return self.unsigned_key(a, key, record.seq);
        }
        if let Some(partitions) = &mut self.partitions {
            if partitions.string_distinct {
                let group = record.key_vals[0]
                    .as_u64()
                    .ok_or_else(|| Error::internal("expected unsigned group key"))?;
                let key = record.args[0].as_ref().and_then(|args| args[0].as_bytes());
                return partitions.string_pair(group, key, record.seq, &self.manager, self.budget);
            }
            return partitions.push(a, &record, &self.manager, self.budget);
        }
        let has_unordered_distinct = a
            .aggregates
            .iter()
            .any(|c| c.distinct && c.order_by.is_empty());
        if !has_unordered_distinct {
            let mut payload = vec![0];
            payload.extend(encode_record(a, &record)?);
            return self.record(&record.key_vals, a, record.seq, payload);
        }
        // A distinct tuple is sorted under (group, call, arguments, input sequence).
        // The first occurrence alone is replayed, even when one group has millions of tuples.
        let mut prefix = vec![0; 8];
        let key_types = a.output_key_types();
        let key_collations = a.output_key_collations();
        let encoded_key_types = key_encoding_types(&key_types, &key_collations);
        write_values(
            &encoded_key_types,
            &row_key(&record.key_vals, &key_collations),
            &mut prefix,
        )?;
        let end = prefix.len() as u64;
        prefix[..8].copy_from_slice(&end.to_le_bytes());
        let mut emitted = false;
        for (i, call) in a
            .aggregates
            .iter()
            .enumerate()
            .filter(|(_, c)| c.distinct && c.order_by.is_empty())
        {
            let Some(args) = record.args[i].take() else {
                continue;
            };
            let mut key = prefix.clone();
            key.push(1);
            key.extend_from_slice(&(i as u64).to_le_bytes());
            let encoded_arg_types = key_encoding_types(&call.arg_types, &call.arg_collations);
            write_values(
                &encoded_arg_types,
                &row_key(&args, &call.arg_collations),
                &mut key,
            )?;
            let mut single = AggRecord {
                key_vals: record.key_vals.clone(),
                seq: record.seq,
                args: vec![None; record.args.len()],
                order_keys: vec![None; record.order_keys.len()],
            };
            single.args[i] = Some(args);
            self.raw_item(a, key, &single)?;
            emitted = true;
        }
        if !emitted || record.args.iter().any(Option::is_some) {
            // A filtered-out row can still be the first row of its group.
            prefix.push(0);
            write_u128(record.seq, &mut prefix);
            self.raw_item(a, prefix, &record)?;
        }
        Ok(())
    }

    fn raw_item(&mut self, a: &Aggregate, key: Vec<u8>, record: &AggRecord) -> Result<()> {
        let mut payload = vec![0];
        payload.extend(encode_record(a, record)?);
        self.runs.push(
            HeapItem {
                keys: vec![Value::String(key.into())],
                seq: record.seq,
                row: vec![Value::String(payload.into())],
                sort_keys: GROUP_ORDER,
            },
            PAYLOAD,
            &self.manager,
            self.budget,
        )
    }

    pub(crate) fn finish(mut self, a: &Aggregate) -> Result<Batch> {
        self.flush_keys(a)?;
        self.spill_groups(a)?;
        if let Some(partitions) = self.partitions.take() {
            return Ok(Batch::Partitioned(partitions));
        }
        Ok(Batch::Sorted(self.runs))
    }
}

/** Keep the earliest input for each DISTINCT argument tuple, then restore the
 * (group, sequence) order needed by order-sensitive accumulators. */
fn unique_arguments<'k>(mut input: SortedRuns<'k>, rt: &mut Runtime, budget: u64) -> Result<Runs> {
    let manager = rt.spill_manager()?;
    let mut output = Runs::new(rt.memory());
    let mut previous = None;
    while let Some(mut item) = input.next_item(rt)? {
        let key = item.keys.pop();
        if previous == key {
            continue;
        }
        let bytes = key
            .as_ref()
            .and_then(Value::as_bytes)
            .ok_or_else(|| Error::format("missing distinct run key"))?;
        let (prefix, _) = bytes
            .split_first_chunk::<8>()
            .ok_or_else(|| Error::format("truncated distinct run key"))?;
        let group = bytes
            .get(8..u64::from_le_bytes(*prefix) as usize)
            .ok_or_else(|| Error::format("invalid distinct group length"))?;
        output.push(
            HeapItem {
                keys: vec![Value::String(group.into())],
                row: item.row,
                seq: item.seq,
                sort_keys: GROUP_ORDER,
            },
            PAYLOAD,
            &manager,
            budget,
        )?;
        previous = key;
    }
    Ok(output)
}

pub(in crate::ops) fn merge<'e>(
    a: &'e Aggregate,
    batches: Vec<Batch>,
    env: Env<'e>,
    rt: &mut Runtime,
    held_bytes: u64,
) -> Result<GroupRows<'e>> {
    let mut runs = Vec::new();
    let budget = SpillManager::working_budget(rt.memory(), rt.query_settings().max_group_by_memory)
        .saturating_sub(held_bytes)
        .max(1);
    let mut partitions = Vec::new();
    for batch in batches {
        match batch {
            Batch::Sorted(batch) => batch.append(&mut runs, GROUP_ORDER, PAYLOAD),
            Batch::Partitioned(batch) => partitions.push(batch),
        }
    }
    let mut partials = Vec::new();
    if !partitions.is_empty() {
        for result in partition::reduce(a, partitions, rt, budget)? {
            result.states.append(&mut partials, GROUP_ORDER, PAYLOAD);
            result.fallback.append(&mut runs, GROUP_ORDER, PAYLOAD);
        }
    }
    if !runs.is_empty()
        && a.aggregates
            .iter()
            .any(|call| call.distinct && call.order_by.is_empty())
    {
        let input = SortedRuns::with_budget(rt, runs, usize::MAX, GROUP_ORDER, PAYLOAD, budget)?;
        runs = Vec::new();
        unique_arguments(input, rt, budget)?.append(&mut runs, GROUP_ORDER, PAYLOAD);
    }
    runs.append(&mut partials);
    let input = SortedRuns::with_budget(rt, runs, usize::MAX, GROUP_ORDER, PAYLOAD, budget)?;
    Ok(GroupRows::new(
        a,
        env,
        Groups::External(ExternalGroups {
            input,
            pending: None,
            empty: true,
            seen_empty_sets: vec![false; a.grouping_sets.len()],
            next_empty_set: 0,
            held: Reservation::new(rt.memory()),
        }),
    ))
}

/** Combine adjacent on-disk states until the next group is ready to finalize. */
pub(super) struct ExternalGroups {
    input: SortedRuns<'static>,
    pending: Option<HeapItem<'static>>,
    empty: bool,
    seen_empty_sets: Vec<bool>,
    next_empty_set: usize,
    held: Reservation,
}

impl ExternalGroups {
    pub(super) fn next_group(
        &mut self,
        a: &Aggregate,
        env: Env<'_>,
        rt: &mut Runtime,
    ) -> Result<Option<GroupState>> {
        let held = &mut self.held;
        held.shrink(held.bytes());
        let key_types = a.output_key_types();
        let mut group: Option<GroupState> = None;
        let mut previous = None;
        loop {
            let item = match self.pending.take() {
                Some(item) => item,
                None => match self.input.next_item(rt)? {
                    Some(item) => item,
                    None => break,
                },
            };
            if group.is_some() && previous.as_ref() != item.keys.last() {
                self.pending = Some(item);
                break;
            }
            if group.is_none() {
                previous = item.keys.last().cloned();
            }
            self.empty = false;
            let bytes = item.row[0]
                .as_bytes()
                .ok_or_else(|| Error::format("invalid group run"))?;
            let (&tag, mut data) = bytes
                .split_first()
                .ok_or_else(|| Error::format("empty group run"))?;
            let (values, raw_call_data) = match tag {
                0 => {
                    let record = parse_record(a, data)?;
                    (record.key_vals, Some((record.args, record.order_keys)))
                }
                1 => (read_values_prefix(&key_types, &mut data)?, None),
                _ => return Err(Error::format("invalid group record tag")),
            };
            if !a.grouping_sets.is_empty()
                && let Some(Value::UInt64(set_id)) = values.get(a.group_by.len())
                && let Some(seen) = self.seen_empty_sets.get_mut(*set_id as usize)
            {
                *seen = true;
            }
            let active_group = match group.as_mut() {
                Some(existing) => existing,
                None => {
                    let mut state = GroupState::new(values, &a.aggregates);
                    state.first = item.seq;
                    held.grow(state.held_bytes(&[]) as u64)?;
                    group.insert(state)
                }
            };
            for (i, agg) in active_group.aggs.iter_mut().enumerate() {
                if let Some((args, order_keys)) = &raw_call_data {
                    if let Some(values) = &args[i] {
                        if !a.aggregates[i].order_by.is_empty() {
                            let sort_keys = order_keys[i].clone().unwrap_or_default();
                            agg.push_ordered(sort_keys, values.clone(), item.seq, held)?;
                        } else {
                            agg.acc.step(
                                values,
                                &mut EvalCtx {
                                    rt,
                                    env,
                                    outer: NO_OUTER,
                                },
                            )?;
                        }
                    }
                } else {
                    agg.acc.merge_state(&mut data)?;
                }
                let heap = agg.acc.heap_bytes();
                if heap > agg.heap {
                    held.grow((heap - agg.heap) as u64)?;
                } else {
                    held.shrink((agg.heap - heap) as u64);
                }
                agg.heap = heap;
            }
            if raw_call_data.is_none() && !data.is_empty() {
                return Err(Error::format("trailing bytes in aggregate states"));
            }
        }
        if group.is_none() {
            if !a.grouping_sets.is_empty() {
                while self.next_empty_set < a.grouping_sets.len() {
                    let set_id = self.next_empty_set;
                    self.next_empty_set += 1;
                    if a.grouping_sets[set_id].keys.is_empty()
                        && !self.seen_empty_sets.get(set_id).copied().unwrap_or(false)
                    {
                        let mut key_vals = Vec::with_capacity(a.group_by.len() + 1);
                        for k in 0..a.group_by.len() {
                            key_vals.push(a.grouping_set_fill(k));
                        }
                        key_vals.push(Value::UInt64(set_id as u64));
                        group = Some(GroupState::new(key_vals, &a.aggregates));
                        break;
                    }
                }
            } else if self.empty
                && a.group_by.is_empty()
                && a.phase != coordinator_plan::AggregatePhase::Partial
            {
                self.empty = false;
                group = Some(GroupState::new(Vec::new(), &a.aggregates));
            }
        }
        Ok(group)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_types::{TextCollator, intern_collator};

    struct TestExpandedCi;

    impl TextCollator for TestExpandedCi {
        fn name(&self) -> &str {
            "test_external_agg_ci_expanded"
        }

        fn write_sort_key(&self, bytes: &[u8], out: &mut Vec<u8>) {
            out.extend(bytes.iter().map(u8::to_ascii_lowercase));
            out.push(0);
        }
    }

    #[test]
    fn collated_fixed_string_in_tuple_encodes_as_variable_sort_key() {
        let ci = intern_collator("test_external_agg_ci_expanded", |_| {
            Ok(Arc::new(TestExpandedCi))
        })
        .unwrap();
        let tuple_ty = DataType::from_name("Tuple(String, FixedString(4))").unwrap();
        let arr_ty = DataType::from_name("Array(Tuple(String, FixedString(4)))").unwrap();
        let types = [tuple_ty.clone(), arr_ty.clone()];
        let collations = [ci, ci];
        let encoded_types = key_encoding_types(&types, &collations);

        let v1 = [
            Value::Tuple(Box::new([Value::string("Abc"), Value::string("XYZW")])),
            Value::Array(Box::new([Value::Tuple(Box::new([
                Value::string("Hi"),
                Value::string("1234"),
            ]))])),
        ];
        let v2 = [
            Value::Tuple(Box::new([Value::string("abc"), Value::string("xyzw")])),
            Value::Array(Box::new([Value::Tuple(Box::new([
                Value::string("HI"),
                Value::string("1234"),
            ]))])),
        ];

        let mut bytes1 = Vec::new();
        let mut bytes2 = Vec::new();
        write_values(&encoded_types, &row_key(&v1, &collations), &mut bytes1).unwrap();
        write_values(&encoded_types, &row_key(&v2, &collations), &mut bytes2).unwrap();
        assert_eq!(bytes1, bytes2);

        // Binary collation preserves FixedString(4) unchanged.
        assert_eq!(
            key_encoding_types(std::slice::from_ref(&tuple_ty), &[Collation::Binary]),
            [tuple_ty]
        );
    }
}
