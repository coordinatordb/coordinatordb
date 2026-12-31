/*! Radix partitions for mergeable aggregate states and a single distinct count.
 * A count partitions by both group and argument so a hot group with many different
 * arguments can be processed on multiple workers without double counting. */
use super::*;
use crate::ops::parallel::WorkerCtx;
use crate::spill::{SpillReader, SpillWriter};
use std::hash::{BuildHasher, Hash, Hasher};

const RADIX: usize = 16;

#[derive(Default)]
struct Bin {
    records: Vec<Vec<u8>>,
    file: Option<SpillWriter>,
    pairs: PairTable,
}

pub(crate) struct Partitions {
    bins: [Bin; RADIX],
    held: Reservation,
    distinct: bool,
    pub(super) string_distinct: bool,
}

type PairTable = hashbrown::HashTable<StringPair>;

struct StringPair {
    hash: u64,
    group: u64,
    value: Option<Box<[u8]>>,
    first: u128,
}

#[derive(Clone, Copy)]
struct PairRef<'a> {
    hash: u64,
    group: u64,
    value: Option<&'a [u8]>,
    first: u128,
}

impl StringPair {
    fn borrowed(&self) -> PairRef<'_> {
        PairRef {
            hash: self.hash,
            group: self.group,
            value: self.value.as_deref(),
            first: self.first,
        }
    }
}

impl PairRef<'_> {
    fn payload_bytes(self) -> usize {
        self.value.map_or(0, <[u8]>::len)
    }

    fn encode(self, out: &mut Vec<u8>) {
        out.clear();
        out.extend_from_slice(&self.hash.to_le_bytes());
        out.push(2);
        out.extend_from_slice(&self.group.to_le_bytes());
        write_u128(self.first, out);
        out.push(u8::from(self.value.is_some()));
        if let Some(value) = self.value {
            out.extend_from_slice(value);
        }
    }

    fn decode(mut frame: &[u8]) -> Result<PairRef<'_>> {
        let read_u64 = |input: &mut &[u8]| -> Result<u64> {
            let (bytes, tail) = input
                .split_first_chunk::<8>()
                .ok_or_else(|| Error::format("truncated distinct pair"))?;
            *input = tail;
            Ok(u64::from_le_bytes(*bytes))
        };
        let hash = read_u64(&mut frame)?;
        let Some((2, tail)) = frame.split_first() else {
            return Err(Error::format("invalid distinct pair tag"));
        };
        frame = tail;
        let group = read_u64(&mut frame)?;
        let first = read_u128(&mut frame)?;
        let value = match frame.split_first() {
            Some((0, [])) => None,
            Some((1, value)) => Some(value),
            _ => return Err(Error::format("invalid distinct pair value")),
        };
        Ok(PairRef {
            hash,
            group,
            value,
            first,
        })
    }
}

/** Compare full keys on hash matches. Return false before inserting if the table
 * or string bytes would exceed the working budget. */
fn insert_pair(
    table: &mut PairTable,
    held: &mut Reservation,
    budget: u64,
    pair: PairRef<'_>,
) -> bool {
    if let Some(key) = table.find_mut(pair.hash, |key| {
        key.group == pair.group && key.value.as_deref() == pair.value
    }) {
        key.first = key.first.min(pair.first);
        return true;
    }
    let payload = pair.payload_bytes() as u64;
    let grows = table.len() == table.capacity();
    let old = table.allocation_size() as u64;
    // Reserve the new table while the old allocation is still live during rehash.
    let next = if !grows {
        old
    } else if old == 0 {
        (4 * (size_of::<StringPair>() + 1) + 64) as u64
    } else {
        old.saturating_mul(2)
    };
    let charge = payload.saturating_add(if grows { next } else { 0 });
    if held
        .bytes()
        .saturating_add(payload)
        .saturating_add(next - old)
        > budget
        || held.grow(charge).is_err()
    {
        return false;
    }
    if grows {
        table.reserve(1, |key| key.hash);
        let reserved = next.saturating_add(old);
        let actual = table.allocation_size() as u64;
        if actual < reserved {
            held.shrink(reserved - actual);
        } else if actual > reserved {
            let _ = held.grow(actual - reserved);
        }
    }
    table.insert_unique(
        pair.hash,
        StringPair {
            hash: pair.hash,
            group: pair.group,
            value: pair.value.map(Box::from),
            first: pair.first,
        },
        |key| key.hash,
    );
    true
}

fn pair_bytes(table: &PairTable) -> u64 {
    (table.allocation_size()
        + table
            .iter()
            .map(|pair| pair.borrowed().payload_bytes())
            .sum::<usize>()) as u64
}

impl Bin {
    fn writer(&mut self, manager: &SpillManager) -> Result<&mut SpillWriter> {
        if self.file.is_none() {
            self.file = Some(manager.writer("group-partition")?);
        }
        self.file
            .as_mut()
            .ok_or_else(|| coordinator_types::Error::internal("spill partition writer missing"))
    }
}

impl Partitions {
    pub(super) fn new(memory: &MemoryTracker, distinct: bool) -> Self {
        Self {
            bins: Default::default(),
            held: Reservation::spillable(memory),
            distinct,
            string_distinct: false,
        }
    }

    pub(super) fn string_pair(
        &mut self,
        group: u64,
        value: Option<&[u8]>,
        first: u128,
        manager: &SpillManager,
        budget: u64,
    ) -> Result<()> {
        let hash = foldhash::fast::FixedState::default().hash_one((group, value));
        let pair = PairRef {
            hash,
            group,
            value,
            first,
        };
        let slot = (hash as usize) & (RADIX - 1);
        if insert_pair(&mut self.bins[slot].pairs, &mut self.held, budget, pair) {
            return Ok(());
        }
        self.flush(manager)?;
        let bin = &mut self.bins[slot];
        if !insert_pair(&mut bin.pairs, &mut self.held, budget, pair) {
            let mut frame = Vec::new();
            pair.encode(&mut frame);
            bin.writer(manager)?.write_record(&frame)?;
        }
        Ok(())
    }

    pub(super) fn push(
        &mut self,
        a: &Aggregate,
        record: &AggRecord,
        manager: &SpillManager,
        budget: u64,
    ) -> Result<()> {
        let mut hash = foldhash::fast::FixedState::default().build_hasher();
        row_key(&record.key_vals, &a.group_collations).hash(&mut hash);
        if self.distinct
            && let Some(args) = &record.args[0]
        {
            row_key(args, &a.aggregates[0].arg_collations).hash(&mut hash);
        }
        let mut frame = hash.finish().to_le_bytes().to_vec();
        frame.push(0);
        encode_record_into(a, record, &mut frame)?;
        self.insert(frame, 0, manager, budget)
    }

    /** Route a mergeable accumulator state to the same partition as its raw rows. */
    pub(super) fn state(
        &mut self,
        a: &Aggregate,
        key: &[Value],
        first: u128,
        payload: Vec<u8>,
        manager: &SpillManager,
        budget: u64,
    ) -> Result<()> {
        let mut frame = foldhash::fast::FixedState::default()
            .hash_one(row_key(key, &a.group_collations))
            .to_le_bytes()
            .to_vec();
        frame.push(1);
        write_u128(first, &mut frame);
        frame.extend_from_slice(&payload[1..]);
        self.insert(frame, 0, manager, budget)
    }

    fn insert(
        &mut self,
        frame: Vec<u8>,
        shift: u32,
        manager: &SpillManager,
        budget: u64,
    ) -> Result<()> {
        let (hash, _) = frame
            .split_first_chunk::<8>()
            .ok_or_else(|| Error::format("truncated aggregate partition"))?;
        let hash = u64::from_le_bytes(*hash);
        let slot = ((hash >> shift) as usize) & (RADIX - 1);
        let bytes = (frame.capacity() + 2 * size_of::<Vec<u8>>()) as u64;
        if self.held.bytes().saturating_add(bytes) > budget / 2 {
            self.flush(manager)?;
        }
        if let Err(error) = self.held.grow(bytes) {
            if self.held.bytes() == 0 {
                return Err(error);
            }
            self.flush(manager)?;
            self.held.grow(bytes)?;
        }
        self.bins[slot].records.push(frame);
        Ok(())
    }

    fn flush(&mut self, manager: &SpillManager) -> Result<()> {
        let mut frame = Vec::new();
        for bin in &mut self.bins {
            if bin.records.is_empty() && bin.pairs.is_empty() {
                continue;
            }
            manager.check.check()?;
            let records = std::mem::take(&mut bin.records);
            let pairs = std::mem::take(&mut bin.pairs);
            let writer = bin.writer(manager)?;
            for record in records {
                writer.write_record(&record)?;
            }
            for pair in pairs {
                pair.borrowed().encode(&mut frame);
                writer.write_record(&frame)?;
            }
        }
        self.held.shrink(self.held.bytes());
        Ok(())
    }

    fn finish(mut self, manager: &SpillManager, flush: bool) -> Result<Vec<Vec<Input>>> {
        if flush || self.bins.iter().any(|bin| bin.file.is_some()) {
            self.flush(manager)?;
        }
        self.bins
            .into_iter()
            .map(|bin| {
                if let Some(file) = bin.file {
                    return Ok(vec![Input::Disk(file.finish()?)]);
                }
                if !bin.pairs.is_empty() {
                    let bytes = pair_bytes(&bin.pairs);
                    self.held.shrink(bytes);
                    let mut held = Reservation::spillable(&manager.memory);
                    held.grow(bytes)?;
                    return Ok(vec![Input::Pairs(bin.pairs, held)]);
                }
                if bin.records.is_empty() {
                    return Ok(Vec::new());
                }
                let bytes = bin
                    .records
                    .iter()
                    .map(|r| r.capacity() + 2 * size_of::<Vec<u8>>())
                    .sum::<usize>() as u64;
                self.held.shrink(bytes);
                let mut held = Reservation::spillable(&manager.memory);
                held.grow(bytes)?;
                Ok(vec![Input::Memory(bin.records, held)])
            })
            .collect()
    }
}

enum Input {
    Memory(Vec<Vec<u8>>, Reservation),
    Disk(SpillReader),
    Pairs(PairTable, Reservation),
}

impl Input {
    /** Return false if the consumer stopped early because its table reached the budget. */
    fn visit(&mut self, mut consume: impl FnMut(&[u8]) -> Result<bool>) -> Result<bool> {
        match self {
            Self::Memory(records, _held) => {
                for frame in records {
                    if !consume(frame)? {
                        return Ok(false);
                    }
                }
            }
            Self::Disk(reader) => {
                reader.rewind();
                while let Some(frame) = reader.next_record()? {
                    if !consume(frame)? {
                        return Ok(false);
                    }
                }
            }
            Self::Pairs(pairs, _held) => {
                let mut frame = Vec::new();
                for pair in pairs {
                    pair.borrowed().encode(&mut frame);
                    if !consume(&frame)? {
                        return Ok(false);
                    }
                }
            }
        }
        Ok(true)
    }

    fn visit_pairs(
        &mut self,
        mut consume: impl FnMut(PairRef<'_>) -> Result<bool>,
    ) -> Result<bool> {
        if let Self::Pairs(pairs, _held) = self {
            for pair in pairs {
                if !consume(pair.borrowed())? {
                    return Ok(false);
                }
            }
            Ok(true)
        } else {
            self.visit(|frame| consume(PairRef::decode(frame)?))
        }
    }
}

pub(super) struct Reduced {
    pub(super) states: Runs,
    pub(super) fallback: Runs,
}

pub(super) fn reduce(
    a: &Aggregate,
    batches: Vec<Partitions>,
    rt: &mut Runtime,
    budget: u64,
) -> Result<Vec<Reduced>> {
    let manager = rt.spill_manager()?;
    let string_distinct = batches.first().is_some_and(|batch| batch.string_distinct);
    let mut bins: [Vec<Input>; RADIX] = Default::default();
    let flush =
        !string_distinct && batches.iter().map(|b| b.held.bytes()).sum::<u64>() > budget / 4;
    for batch in batches {
        for (bin, mut parts) in bins.iter_mut().zip(batch.finish(&manager, flush)?) {
            bin.append(&mut parts);
        }
    }
    let active = bins.iter().filter(|b| !b.is_empty()).count().max(1);
    let workers = rt.query_settings().workers().clamp(1, active);
    let share = (budget / workers as u64).max(1);
    let write_output = bins
        .iter()
        .flatten()
        .any(|input| matches!(input, Input::Disk(_)));
    let a = Arc::new(Aggregate {
        phase: coordinator_plan::AggregatePhase::Single,
        key_limit: None,
        input: Box::new(PlanNode::SingleRow),
        group_by: a.group_by.clone(),
        group_types: a.group_types.clone(),
        group_collations: a.group_collations.clone(),
        grouping_sets: Vec::new(),
        totals_set_id: None,
        aggregates: a.aggregates.clone(),
        having: None,
    });
    let processors = bins
        .into_iter()
        .enumerate()
        .filter(|(_, inputs)| !inputs.is_empty())
        .map(|(i, inputs)| {
            let manager = Arc::clone(&manager);
            let a = Arc::clone(&a);
            let process = rt.query_status();
            let deadline = rt.deadline();
            let session = rt.worker_session();
            let now = rt.now_ns();
            crate::pipeline::Processor::new(Vec::new(), move || {
                let _thread = process.as_ref().map(QueryStatus::enter_thread);
                let mut ctx = WorkerCtx::new(i)
                    .with_session(&session)
                    .with_now_ns(now)
                    .with_resources(manager.memory.clone(), deadline, process.clone());
                let mut reducer = Reducer {
                    a: &a,
                    manager: &manager,
                    budget: share,
                    output_budget: (budget / (4 * active as u64)).max(1),
                    ctx: &mut ctx,
                    states: Runs::new(&manager.memory),
                    fallback: GroupWriter::new(&a, Arc::clone(&manager), &manager.memory, share),
                    string_distinct,
                };
                reducer.fallback.partitions = None;
                reducer.fallback.keys = None;
                reducer.fallback.string_columns = None;
                reducer.bucket(inputs, 4, false)?;
                if write_output {
                    reducer.states.flush(&manager, PAYLOAD, share)?;
                    reducer.fallback.runs.flush(&manager, PAYLOAD, share)?;
                }
                Ok(Reduced {
                    states: reducer.states,
                    fallback: reducer.fallback.runs,
                })
            })
        })
        .collect();
    crate::pipeline::run(workers, processors)
}

enum Updates<'a> {
    Raw(Vec<Option<Vec<Value>>>),
    State(&'a [u8]),
}

fn decode<'a>(a: &Aggregate, frame: &'a [u8]) -> Result<(u128, Row, Updates<'a>)> {
    let data = frame
        .get(9..)
        .ok_or_else(|| Error::format("truncated aggregate partition"))?;
    match frame[8] {
        0 => {
            let r = parse_record(a, data)?;
            Ok((r.seq, r.key_vals, Updates::Raw(r.args)))
        }
        1 => {
            let mut data = data;
            let first = read_u128(&mut data)?;
            let key = read_values_prefix(&a.group_types, &mut data)?;
            Ok((first, key, Updates::State(data)))
        }
        2 => {
            let pair = PairRef::decode(frame)?;
            Ok((
                pair.first,
                vec![Value::UInt64(pair.group)],
                Updates::Raw(vec![Some(vec![
                    pair.value.map_or(Value::Null, Value::string),
                ])]),
            ))
        }
        _ => Err(Error::format("invalid aggregate partition record")),
    }
}

struct Reducer<'a, 'ctx, 'db> {
    a: &'a Aggregate,
    manager: &'a SpillManager,
    budget: u64,
    output_budget: u64,
    ctx: &'ctx mut WorkerCtx<'db>,
    states: Runs,
    fallback: GroupWriter,
    string_distinct: bool,
}

impl Reducer<'_, '_, '_> {
    fn bucket(&mut self, mut inputs: Vec<Input>, shift: u32, stalled: bool) -> Result<()> {
        let combined = if self.string_distinct {
            self.combine_pairs(&mut inputs)?
        } else {
            self.combine(&mut inputs)?
        };
        if combined {
            return Ok(());
        }
        if stalled || shift >= 64 {
            for mut input in inputs {
                input.visit(|frame| {
                    self.manager.check.check()?;
                    let (seq, key_vals, updates) = decode(self.a, frame)?;
                    match updates {
                        Updates::Raw(args) => self.fallback.raw(
                            self.a,
                            AggRecord {
                                seq,
                                key_vals,
                                order_keys: vec![None; args.len()],
                                args,
                            },
                        )?,
                        Updates::State(data) => {
                            let mut payload = vec![1];
                            write_values(&self.a.group_types, &key_vals, &mut payload)?;
                            payload.extend_from_slice(data);
                            self.fallback.record(&key_vals, self.a, seq, payload)?;
                        }
                    }
                    Ok(true)
                })?;
            }
            return Ok(());
        }
        let mut children = Partitions::new(&self.manager.memory, false);
        for mut input in inputs {
            input.visit(|frame| {
                self.manager.check.check()?;
                children.insert(frame.to_vec(), shift, self.manager, self.budget)?;
                Ok(true)
            })?;
        }
        let bins = children.finish(self.manager, true)?;
        let stalled = bins.iter().filter(|b| !b.is_empty()).count() <= 1;
        for child in bins.into_iter().filter(|b| !b.is_empty()) {
            self.bucket(child, shift + 4, stalled)?;
        }
        Ok(())
    }

    fn combine_pairs(&mut self, inputs: &mut [Input]) -> Result<bool> {
        let mut pairs = PairTable::new();
        let mut held = Reservation::spillable(&self.manager.memory);
        for input in inputs {
            if !input.visit_pairs(|pair| {
                self.manager.check.check()?;
                Ok(insert_pair(&mut pairs, &mut held, self.budget, pair))
            })? {
                return Ok(false);
            }
        }
        let mut groups = HashMap::<u64, (u128, u64)>::new();
        let table_bytes = pairs.allocation_size() as u64;
        for pair in pairs {
            let key = pair.borrowed();
            held.shrink(key.payload_bytes() as u64);
            let group = match groups.entry(key.group) {
                std::collections::hash_map::Entry::Occupied(group) => group.into_mut(),
                std::collections::hash_map::Entry::Vacant(group) => {
                    held.grow((2 * (size_of::<(u64, (u128, u64))>() + 1)) as u64)?;
                    group.insert((key.first, 0))
                }
            };
            group.0 = group.0.min(key.first);
            group.1 = group.1.saturating_add(u64::from(key.value.is_some()));
        }
        held.shrink(table_bytes);
        for (group, (seq, count)) in groups {
            let mut bytes = Vec::new();
            write_values(&self.a.group_types, &[Value::UInt64(group)], &mut bytes)?;
            let mut payload = vec![1];
            payload.extend_from_slice(&bytes);
            leb128::write_var_uint(count, &mut payload);
            self.states.push(
                HeapItem {
                    keys: vec![Value::String(bytes.into())],
                    seq,
                    row: vec![Value::String(payload.into())],
                    sort_keys: GROUP_ORDER,
                },
                PAYLOAD,
                self.manager,
                self.output_budget,
            )?;
        }
        Ok(true)
    }

    fn combine(&mut self, inputs: &mut [Input]) -> Result<bool> {
        let mut groups = HashMap::new();
        let mut held = Reservation::spillable(&self.manager.memory);
        for input in inputs {
            if !input.visit(|frame| {
                self.manager.check.check()?;
                let (seq, key_vals, mut updates) = decode(self.a, frame)?;
                let key = row_key(&key_vals, &self.a.group_collations);
                let group = match groups.entry(key) {
                    std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                    std::collections::hash_map::Entry::Vacant(e) => {
                        let group = GroupState::new(key_vals.clone(), &self.a.aggregates);
                        if held.grow(group.held_bytes(e.key()) as u64).is_err() {
                            return Ok(false);
                        }
                        e.insert(group)
                    }
                };
                if seq < group.first {
                    group.first = seq;
                    group.key_vals = key_vals;
                }
                for (i, agg) in group.aggs.iter_mut().enumerate() {
                    match &mut updates {
                        Updates::State(data) => agg.acc.merge_state(data)?,
                        Updates::Raw(calls) => {
                            let Some(args) = &calls[i] else {
                                continue;
                            };
                            if let Some(seen) = &mut agg.seen {
                                let key: Vec<_> =
                                    row_key(args, &self.a.aggregates[i].arg_collations)
                                        .into_iter()
                                        .map(|v| {
                                            if v.is_null() {
                                                BlockKey::Null
                                            } else {
                                                BlockKey::Value(v)
                                            }
                                        })
                                        .collect();
                                let bytes = match &seen.values {
                                    DistinctValues::U64(_)
                                    | DistinctValues::I64(_)
                                    | DistinctValues::F64(_) => 16,
                                    _ => key.iter().map(BlockKey::bytes).sum(),
                                };
                                if !seen.insert_key(key) {
                                    continue;
                                }
                                if held.grow(bytes).is_err() {
                                    return Ok(false);
                                }
                            }
                            agg.acc.step(args, self.ctx)?;
                        }
                    }
                    let heap = agg.acc.heap_bytes();
                    if heap > agg.heap {
                        if held.grow((heap - agg.heap) as u64).is_err() {
                            return Ok(false);
                        }
                    } else {
                        held.shrink((agg.heap - heap) as u64);
                    }
                    agg.heap = heap;
                }
                if matches!(updates, Updates::State(data) if !data.is_empty()) {
                    return Err(Error::format("trailing bytes in aggregate states"));
                }
                Ok(held.bytes() <= self.budget / 2)
            })? {
                return Ok(false);
            }
        }
        let encoded_key_types = key_encoding_types(&self.a.group_types, &self.a.group_collations);
        for (key, group) in groups {
            let mut bytes = Vec::new();
            write_values(&encoded_key_types, &key, &mut bytes)?;
            let mut payload = vec![1];
            write_values(&self.a.group_types, &group.key_vals, &mut payload)?;
            for state in group.aggs {
                state.acc.write_state(&mut payload)?;
            }
            self.states.push(
                HeapItem {
                    keys: vec![Value::String(bytes.into())],
                    seq: group.first,
                    row: vec![Value::String(payload.into())],
                    sort_keys: GROUP_ORDER,
                },
                PAYLOAD,
                self.manager,
                self.output_budget,
            )?;
        }
        Ok(true)
    }
}
