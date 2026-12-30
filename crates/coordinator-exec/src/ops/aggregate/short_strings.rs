/*! Query-wide dictionary for binary DISTINCT strings in small unsigned groups.
 * Short ASCII keys leave one bit per byte for group membership. A slot contains
 * the complete padded key and eight membership bits; trailing NUL and other
 * unrepresentable keys go through the ordinary exact aggregate. */
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use super::*;
use coordinator_columns::RowSelection;

const HIGH_BITS: u64 = 0x8080_8080_8080_8080;

pub(in crate::ops) struct ShortStrings {
    group: usize,
    value: usize,
    slots: Box<[AtomicU64]>,
    first: Mutex<[u128; 256]>,
    held: Reservation,
}

impl ShortStrings {
    pub(in crate::ops) fn new(
        a: &Aggregate,
        memory: &crate::memory::MemoryTracker,
        budget: u64,
        rows: Option<u64>,
        workers: usize,
    ) -> Option<Box<Self>> {
        let (group, value) = external::GroupWriter::string_distinct_columns(a)?;
        if a.having.is_some()
            || a.key_limit.is_some()
            || a.group_types != [DataType::UInt8]
            || a.aggregates[0].arg_types != [DataType::String]
            || rows.unwrap_or_default() < 65536
        {
            return None;
        }
        let available = if budget == 0 {
            256 * 1024
        } else {
            budget / 4 * 3
        };
        if available < 32768 || (memory.limit() != 0 && memory.limit() < 4 * 1024 * 1024) {
            return None;
        }
        let bytes = available.min(256 * 1024);
        // Every worker uses its own first-row array during ingestion.
        let fixed = size_of::<Self>()
            + workers.checked_mul(size_of::<[u128; 8]>() + size_of::<[u64; 4]>())?;
        let slots = (bytes as usize).checked_sub(fixed)? / 8;
        if slots < 1024 {
            return None;
        }
        let mut held = Reservation::new(memory);
        held.grow((fixed + slots * 8) as u64).ok()?;
        Some(Box::new(Self {
            group,
            value,
            slots: (0..slots).map(|_| AtomicU64::new(0)).collect(),
            first: Mutex::new([u128::MAX; 256]),
            held,
        }))
    }

    pub(in crate::ops) fn bytes(&self) -> u64 {
        self.held.bytes()
    }

    /** Slots only acquire membership bits. Once all probes hold other keys,
     * this key belongs to the fallback for the rest of the statement. */
    #[inline]
    fn insert(&self, text: &[u8], groups: u64) -> bool {
        if text.len() > 8 || text.last() == Some(&0) {
            return false;
        }
        let mut bytes = [0; 8];
        bytes[..text.len()].copy_from_slice(text);
        let key = u64::from_le_bytes(bytes);
        if key & HIGH_BITS != 0 {
            return false;
        }
        let hash = crate::hash_table::hash_value(key);
        let start = ((u128::from(hash) * self.slots.len() as u128) >> 64) as usize;
        for slot in self.slots[start..]
            .iter()
            .chain(&self.slots[..start])
            .take(128)
        {
            let mut old = slot.load(Relaxed);
            loop {
                if old != 0 && old & !HIGH_BITS != key {
                    break;
                }
                if old & groups == groups {
                    return true;
                }
                match slot.compare_exchange_weak(old, key | old | groups, Relaxed, Relaxed) {
                    Ok(_) => return true,
                    Err(now) => old = now,
                }
            }
        }
        false
    }

    /** Consume represented pairs and return only rows that need ordinary aggregation. */
    pub(in crate::ops) fn remainder(&self, block: Block, first: u128) -> Result<Option<Block>> {
        let groups = block.column(self.group)?;
        let values = block.column(self.value)?;
        let mut earliest = [u128::MAX; 8];
        if let (Some((g, RowSelection::All)), Some((v, RowSelection::All))) =
            (groups.buffer(), values.buffer())
            && let ColumnView::UInt8(group) = g.view().values
            && let Some(cycles) = v.string_cycles()
        {
            let strings = v.view();
            let mut complete = true;
            for cycle in cycles {
                let mut mask = 0u64;
                let chunks = group[cycle.start..cycle.end].chunks_exact(cycle.period);
                let tail = chunks.remainder();
                let tail_start = cycle.end - tail.len();
                for (index, chunk) in chunks.enumerate() {
                    let id = chunk[0];
                    if id >= 8 || !chunk.iter().all(|&other| other == id) {
                        complete = false;
                        break;
                    }
                    let pos = cycle.start + index * cycle.period;
                    earliest[id as usize] = earliest[id as usize].min(first + pos as u128);
                    mask |= 0x80u64 << (id * 8);
                }
                if !complete {
                    break;
                }
                if mask != 0 {
                    for row in cycle.start..cycle.start + cycle.period {
                        if !self.insert(strings.as_bytes(row).expect("plain string cycle"), mask) {
                            complete = false;
                            break;
                        }
                    }
                }
                if !complete {
                    break;
                }
                for (offset, &id) in tail.iter().enumerate() {
                    if id >= 8 {
                        complete = false;
                        break;
                    }
                    let pos = tail_start + offset;
                    earliest[id as usize] = earliest[id as usize].min(first + pos as u128);
                    if !self.insert(
                        strings
                            .as_bytes(cycle.start + offset)
                            .expect("plain string cycle"),
                        0x80u64 << (id * 8),
                    ) {
                        complete = false;
                        break;
                    }
                }
                if !complete {
                    break;
                }
            }
            if complete {
                self.remember(&earliest);
                return Ok(None);
            }
        }
        let mut remainder = Vec::new();
        let mut seen = [0u64; 4];
        for row in 0..block.rows() {
            let id = groups
                .as_u64(row)
                .ok_or_else(|| Error::internal("expected unsigned group"))?
                as usize;
            if id < earliest.len() {
                earliest[id] = earliest[id].min(first + row as u128);
            } else if seen[id / 64] & (1 << (id % 64)) == 0 {
                seen[id / 64] |= 1 << (id % 64);
                let mut global = self.first.lock().unwrap_or_else(|e| e.into_inner());
                global[id] = global[id].min(first + row as u128);
            }
            if id >= 8
                || !values
                    .as_bytes(row)
                    .is_some_and(|text| self.insert(text, 0x80u64 << (id * 8)))
            {
                remainder.push(row as u32);
            }
        }
        self.remember(&earliest);
        if remainder.is_empty() {
            Ok(None)
        } else if remainder.len() == block.rows() {
            Ok(Some(block))
        } else {
            block.selected(RowSelection::indices(remainder)).map(Some)
        }
    }

    fn remember(&self, earliest: &[u128; 8]) {
        let mut first = self.first.lock().unwrap_or_else(|e| e.into_inner());
        for (dest, &src) in first.iter_mut().zip(earliest) {
            *dest = (*dest).min(src);
        }
    }

    pub(in crate::ops) fn into_counts(self) -> StringCounts {
        let mut counts = [0u64; 256];
        for slot in &self.slots {
            let bits = slot.load(Relaxed);
            for (id, count) in counts[..8].iter_mut().enumerate() {
                *count += (bits >> (7 + 8 * id)) & 1;
            }
        }
        StringCounts {
            counts,
            held: {
                let mut held = self.held;
                held.shrink(
                    held.bytes()
                        .saturating_sub(size_of::<StringCounts>() as u64),
                );
                held
            },
            first: self.first.into_inner().unwrap_or_else(|e| e.into_inner()),
        }
    }
}

/** The compact table has been released before external runs are merged. */
pub(in crate::ops) struct StringCounts {
    held: Reservation,
    counts: [u64; 256],
    first: [u128; 256],
}

impl StringCounts {
    pub(in crate::ops) fn bytes(&self) -> u64 {
        self.held.bytes()
    }

    pub(in crate::ops) fn finish<'e>(
        self,
        mut remainder: GroupRows<'e>,
        rt: &mut Runtime,
    ) -> Result<GroupRows<'e>> {
        let Self {
            mut counts,
            first,
            held: _held,
        } = self;
        while let Some(row) = remainder.next_row(rt)? {
            counts[row[0].as_u64().expect("unsigned group") as usize] +=
                row[1].as_u64().expect("count");
        }
        let mut ids: Vec<_> = (0..256).filter(|&id| first[id] != u128::MAX).collect();
        ids.sort_unstable_by_key(|&id| first[id]);
        let mut groups = Vec::with_capacity(ids.len());
        for id in ids {
            let mut group =
                GroupState::new(vec![Value::UInt64(id as u64)], &remainder.a.aggregates);
            group.aggs[0].acc.step_many(
                counts[id] as usize,
                &[],
                &mut EvalCtx {
                    rt,
                    env: remainder.env,
                    outer: &[],
                },
            )?;
            groups.push(group);
        }
        Ok(GroupRows::generic(
            remainder.a,
            remainder.env,
            groups,
            false,
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer};
    use coordinator_types::DataType;

    use super::*;

    fn repeating_block(groups: &[u8]) -> Block {
        let mut group_buf = ColumnBuffer::new(&DataType::UInt8);
        let mut str_buf = ColumnBuffer::new(&DataType::String);
        for (i, &g) in groups.iter().enumerate() {
            group_buf.push_u64(u64::from(g)).unwrap();
            let text: &[u8] = if i % 2 == 0 { b"aa" } else { b"bb" };
            str_buf.push_bytes(text).unwrap();
        }
        str_buf.find_string_cycle();
        assert!(str_buf.string_cycles().is_some());
        let schema = Arc::new(BlockSchema::new(vec![DataType::UInt8, DataType::String]));
        Block::new(
            schema,
            vec![
                Some(Column::new(Arc::new(group_buf))),
                Some(Column::new(Arc::new(str_buf))),
            ],
            groups.len(),
        )
        .unwrap()
    }

    fn test_short_strings() -> ShortStrings {
        let tracker = crate::memory::MemoryTracker::new(0);
        ShortStrings {
            group: 0,
            value: 1,
            slots: (0..1024).map(|_| AtomicU64::new(0)).collect(),
            first: Mutex::new([u128::MAX; 256]),
            held: Reservation::new(&tracker),
        }
    }

    #[test]
    fn remainder_accounts_for_trailing_cycle_rows() {
        // 33 rows with period 2: rows 0..32 belong to group 0, trailing row 32 belongs to group 1.
        let mut groups = vec![0u8; 33];
        groups[32] = 1;
        let table = test_short_strings();
        let left = table.remainder(repeating_block(&groups), 0).unwrap();
        assert!(left.is_none());
        let counts = table.into_counts();
        assert_eq!(counts.counts[0], 2);
        assert_eq!(counts.counts[1], 1);
        assert_eq!(counts.first[1], 32);

        // Trailing row belonging to group >= 8 must be forwarded to the remainder block.
        groups[32] = 9;
        let table = test_short_strings();
        let left = table.remainder(repeating_block(&groups), 0).unwrap();
        let left = left.expect("trailing group >= 8 row must not be dropped");
        assert_eq!(left.rows(), 1);
        assert_eq!(left.column(0).unwrap().as_u64(0), Some(9));
    }
}
