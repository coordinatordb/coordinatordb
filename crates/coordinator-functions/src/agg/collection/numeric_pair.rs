/*! Store exact numeric pairs across compact sharded vectors with parallel shard merging. */

use coordinator_columns::{Column, ColumnView};
use coordinator_expr::{AggregateAccumulator, FnContext};
use coordinator_types::{DataType, Result, Value};

use super::super::state::{corrupt, in_state, read_var_uint, write_var_uint};

/** Number of independent hash shards so parallel workers merge in L2-sized pieces. */
const SHARDS: usize = 64;
/** Initial per-shard compaction threshold; doubles adaptively when cardinality is high. */
const INITIAL_COMPACT: usize = 8_192;
/** Minimum total keys across workers before spawning scoped threads in `merge_parallel`. */
const PARALLEL_MERGE_THRESHOLD: usize = 16_384;

/** Maximum unsigned key packed in the high 28 bits of a compact 64-bit `(uint, float)` key. */
const MAX_PACKED_UINT: u64 = (1u64 << 28) - 1;
/** Maximum scaled milli-unit value packed in the low 36 bits of a compact 64-bit key. */
const MAX_PACKED_MILLI: u64 = (1u64 << 36) - 1;
/** Upper bound on `f64` values eligible for exact 3-decimal-place `u64` packing. */
const MAX_PACKED_FLOAT: f64 = 68_719_476.0;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Field {
    Unsigned,
    Signed,
    Float,
}

impl Field {
    fn new(ty: &DataType) -> Option<Self> {
        match ty {
            DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date
            | DataType::DateTime(_) => Some(Self::Unsigned),
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                Some(Self::Signed)
            }
            DataType::Float32 | DataType::Float64 => Some(Self::Float),
            _ => None,
        }
    }

    fn bits(self, value: &Value) -> Option<u64> {
        match self {
            Self::Unsigned => value.as_u64(),
            Self::Signed => value.as_i64().map(|n| n as u64),
            Self::Float => value.as_f64().map(f64::to_bits),
        }
    }

    fn at(self, column: &Column, row: usize) -> Option<u64> {
        if column.is_null(row) {
            return None;
        }
        match self {
            Self::Unsigned => column.as_u64(row),
            Self::Signed => column.as_i64(row).map(|n| n as u64),
            Self::Float => column.as_f64(row).map(f64::to_bits),
        }
    }

    fn value(self, bits: u64) -> Value {
        match self {
            Self::Unsigned => Value::UInt64(bits),
            Self::Signed => Value::Int64(bits as i64),
            Self::Float => Value::Float64(f64::from_bits(bits)),
        }
    }
}

/**
 * Bit-exact bijection packing `(uint, f64)` into one `u64` when `uint < 2^28` and `f64`
 * round-trips losslessly through `round(f * 1000) / 1000` (including sign of zero).
 */
#[inline]
fn pack_uint_float(u: u64, f: f64) -> Option<u64> {
    if u <= MAX_PACKED_UINT && (0.0..=MAX_PACKED_FLOAT).contains(&f) {
        let q = (f * 1000.0).round() as u64;
        if q <= MAX_PACKED_MILLI && (q as f64 / 1000.0).to_bits() == f.to_bits() {
            return Some((u << 36) | q);
        }
    }
    None
}

#[inline]
fn unpack_uint_float(packed: u64) -> (u64, u64) {
    let u = packed >> 36;
    let q = packed & MAX_PACKED_MILLI;
    (u, (q as f64 / 1000.0).to_bits())
}

#[inline]
fn shard_u64(key: u64) -> usize {
    (key.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 58) as usize
}

#[inline]
fn shard_pair(pair: [u64; 2]) -> usize {
    let mixed =
        pair[0].wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ pair[1].wrapping_mul(0xbf58_476d_1ce4_e5b9);
    (mixed >> 58) as usize
}

struct Shard<T> {
    items: Vec<T>,
    sorted: bool,
    compact_at: usize,
}

impl<T: Copy + Ord> Shard<T> {
    fn new() -> Self {
        Self {
            items: Vec::new(),
            sorted: true,
            compact_at: INITIAL_COMPACT,
        }
    }

    #[inline]
    fn push(&mut self, item: T) {
        self.items.push(item);
        self.sorted = false;
        if self.items.len() >= self.compact_at {
            self.dedup();
            self.compact_at = self.items.len().saturating_mul(2).max(INITIAL_COMPACT);
        }
    }

    fn dedup(&mut self) {
        if !self.sorted {
            if self.items.len() > 1 {
                self.items.sort_unstable();
                self.items.dedup();
            }
            self.sorted = true;
        }
    }

    fn merge_vecs(&mut self, sources: Vec<Vec<T>>) {
        let mut largest_idx = None;
        let mut largest_len = self.items.len();
        let mut total = self.items.len();
        for (i, src) in sources.iter().enumerate() {
            total += src.len();
            if src.len() > largest_len {
                largest_len = src.len();
                largest_idx = Some(i);
            }
        }
        if total == 0 {
            self.sorted = true;
            return;
        }
        let mut dst = Vec::new();
        std::mem::swap(&mut dst, &mut self.items);
        let mut sources = sources;
        if let Some(idx) = largest_idx {
            let mut chosen = std::mem::take(&mut sources[idx]);
            chosen.reserve(total.saturating_sub(chosen.len()));
            chosen.extend_from_slice(&dst);
            drop(dst);
            dst = chosen;
        } else {
            dst.reserve(total.saturating_sub(dst.len()));
        }
        for src in sources {
            if !src.is_empty() {
                dst.extend_from_slice(&src);
            }
            drop(src);
        }
        if dst.len() > 1 {
            dst.sort_unstable();
            dst.dedup();
        }
        dst.shrink_to_fit();
        self.items = dst;
        self.sorted = true;
        self.compact_at = self.items.len().saturating_mul(2).max(INITIAL_COMPACT);
    }

    fn heap_bytes(&self) -> usize {
        self.items.capacity() * size_of::<T>()
    }
}

pub(super) struct NumericPair {
    types: [DataType; 2],
    fields: [Field; 2],
    /** `Some(false)` for `(Unsigned, Float)`, `Some(true)` for `(Float, Unsigned)`. */
    pack_swapped: Option<bool>,
    packed: Box<[Shard<u64>; SHARDS]>,
    overflow: Box<[Shard<[u64; 2]>; SHARDS]>,
}

impl NumericPair {
    pub(super) fn new(types: &[DataType]) -> Option<Self> {
        let [a, b] = types else { return None };
        let fields = [Field::new(a)?, Field::new(b)?];
        // Unsigned integer pairs already use compressed bitmap words.
        if fields.iter().all(|f| matches!(f, Field::Unsigned)) {
            return None;
        }
        let pack_swapped = match fields {
            [Field::Unsigned, Field::Float] => Some(false),
            [Field::Float, Field::Unsigned] => Some(true),
            _ => None,
        };
        Some(Self {
            types: [a.clone(), b.clone()],
            fields,
            pack_swapped,
            packed: Box::new(std::array::from_fn(|_| Shard::new())),
            overflow: Box::new(std::array::from_fn(|_| Shard::new())),
        })
    }

    #[inline]
    fn insert_pair(&mut self, a: u64, b: u64) {
        if let Some(swapped) = self.pack_swapped {
            let (u, f) = if swapped {
                (b, f64::from_bits(a))
            } else {
                (a, f64::from_bits(b))
            };
            if let Some(key) = pack_uint_float(u, f) {
                self.packed[shard_u64(key)].push(key);
                return;
            }
        }
        let pair = [a, b];
        self.overflow[shard_pair(pair)].push(pair);
    }

    fn total_items(&self) -> usize {
        self.packed.iter().map(|s| s.items.len()).sum::<usize>()
            + self.overflow.iter().map(|s| s.items.len()).sum::<usize>()
    }
}

impl AggregateAccumulator for NumericPair {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if let (Some(a), Some(b)) = (self.fields[0].bits(&args[0]), self.fields[1].bits(&args[1])) {
            self.insert_pair(a, b);
        }
        Ok(())
    }

    fn step_block(&mut self, args: &[Column], _: &mut dyn FnContext) -> Result<()> {
        if let (Some((a, sa)), Some((b, sb))) = (args[0].buffer(), args[1].buffer()) {
            let (a, b) = (a.view(), b.view());
            if a.nulls.is_none() && b.nulls.is_none() {
                match (a.values, b.values) {
                    (ColumnView::UInt64(a), ColumnView::Float64(b)) => {
                        if let (Some(aa), Some(bb)) = (sa.contiguous(a), sb.contiguous(b)) {
                            for (&u, &f) in aa.iter().zip(bb.iter()) {
                                if let Some(key) = pack_uint_float(u, f) {
                                    self.packed[shard_u64(key)].push(key);
                                } else {
                                    let pair = [u, f.to_bits()];
                                    self.overflow[shard_pair(pair)].push(pair);
                                }
                            }
                        } else {
                            for row in 0..args[0].len() {
                                let u = a[sa.source_row(row)];
                                let f = b[sb.source_row(row)];
                                if let Some(key) = pack_uint_float(u, f) {
                                    self.packed[shard_u64(key)].push(key);
                                } else {
                                    let pair = [u, f.to_bits()];
                                    self.overflow[shard_pair(pair)].push(pair);
                                }
                            }
                        }
                        return Ok(());
                    }
                    (ColumnView::Float64(a), ColumnView::UInt64(b)) => {
                        if let (Some(aa), Some(bb)) = (sa.contiguous(a), sb.contiguous(b)) {
                            for (&f, &u) in aa.iter().zip(bb.iter()) {
                                if let Some(key) = pack_uint_float(u, f) {
                                    self.packed[shard_u64(key)].push(key);
                                } else {
                                    let pair = [f.to_bits(), u];
                                    self.overflow[shard_pair(pair)].push(pair);
                                }
                            }
                        } else {
                            for row in 0..args[0].len() {
                                let f = a[sa.source_row(row)];
                                let u = b[sb.source_row(row)];
                                if let Some(key) = pack_uint_float(u, f) {
                                    self.packed[shard_u64(key)].push(key);
                                } else {
                                    let pair = [f.to_bits(), u];
                                    self.overflow[shard_pair(pair)].push(pair);
                                }
                            }
                        }
                        return Ok(());
                    }
                    _ => {}
                }
            }
        }
        for i in 0..args[0].len() {
            if let (Some(a), Some(b)) = (
                self.fields[0].at(&args[0], i),
                self.fields[1].at(&args[1], i),
            ) {
                self.insert_pair(a, b);
            }
        }
        Ok(())
    }

    fn merge_local(&mut self, other: &mut dyn AggregateAccumulator) -> bool {
        let Some(other) = (other as &mut dyn std::any::Any).downcast_mut::<Self>() else {
            return false;
        };
        if self.types != other.types {
            return false;
        }
        for s in 0..SHARDS {
            let p = std::mem::take(&mut other.packed[s].items);
            if !p.is_empty() {
                self.packed[s].merge_vecs(vec![p]);
            }
            let o = std::mem::take(&mut other.overflow[s].items);
            if !o.is_empty() {
                self.overflow[s].merge_vecs(vec![o]);
            }
        }
        true
    }

    fn merge_parallel(
        &mut self,
        others: &mut [Box<dyn AggregateAccumulator>],
        workers: usize,
    ) -> bool {
        if others.is_empty() {
            return true;
        }
        // Validate every peer before mutating any state.
        let mut total = self.total_items();
        for other in others.iter() {
            let Some(peer) = (other.as_ref() as &dyn std::any::Any).downcast_ref::<Self>() else {
                return false;
            };
            if peer.types != self.types {
                return false;
            }
            total += peer.total_items();
        }
        let mut packed_in: Vec<Vec<Vec<u64>>> = (0..SHARDS)
            .map(|_| Vec::with_capacity(others.len()))
            .collect();
        let mut overflow_in: Vec<Vec<Vec<[u64; 2]>>> = (0..SHARDS)
            .map(|_| Vec::with_capacity(others.len()))
            .collect();
        for other in others.iter_mut() {
            let peer = (other.as_mut() as &mut dyn std::any::Any)
                .downcast_mut::<Self>()
                .expect("validated NumericPair");
            for s in 0..SHARDS {
                let p = std::mem::take(&mut peer.packed[s].items);
                if !p.is_empty() {
                    packed_in[s].push(p);
                }
                let o = std::mem::take(&mut peer.overflow[s].items);
                if !o.is_empty() {
                    overflow_in[s].push(o);
                }
            }
        }
        let threads = if total >= PARALLEL_MERGE_THRESHOLD {
            workers.clamp(1, SHARDS)
        } else {
            1
        };
        if threads == 1 {
            for ((dst_p, src_p), (dst_o, src_o)) in self
                .packed
                .iter_mut()
                .zip(packed_in)
                .zip(self.overflow.iter_mut().zip(overflow_in))
            {
                if !src_p.is_empty() || !dst_p.sorted {
                    dst_p.merge_vecs(src_p);
                }
                if !src_o.is_empty() || !dst_o.sorted {
                    dst_o.merge_vecs(src_o);
                }
            }
            return true;
        }
        let mut jobs: Vec<(
            &mut Shard<u64>,
            Vec<Vec<u64>>,
            &mut Shard<[u64; 2]>,
            Vec<Vec<[u64; 2]>>,
        )> = self
            .packed
            .iter_mut()
            .zip(packed_in)
            .zip(self.overflow.iter_mut().zip(overflow_in))
            .map(|((dp, sp), (do_, so))| (dp, sp, do_, so))
            .collect();
        // Partition disjoint mutable shard slots across scoped worker threads.
        let mut buckets: Vec<Vec<_>> = (0..threads).map(|_| Vec::new()).collect();
        for (i, job) in jobs.drain(..).enumerate() {
            buckets[i % threads].push(job);
        }
        std::thread::scope(|scope| {
            for bucket in buckets {
                scope.spawn(move || {
                    for (dst_p, src_p, dst_o, src_o) in bucket {
                        if !src_p.is_empty() || !dst_p.sorted {
                            dst_p.merge_vecs(src_p);
                        }
                        if !src_o.is_empty() || !dst_o.sorted {
                            dst_o.merge_vecs(src_o);
                        }
                    }
                });
            }
        });
        true
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        let mut count = 0usize;
        for shard in self.packed.iter_mut() {
            shard.dedup();
            count += shard.items.len();
        }
        for shard in self.overflow.iter_mut() {
            shard.dedup();
            count += shard.items.len();
        }
        Ok(Value::UInt64(count as u64))
    }

    fn heap_bytes(&self) -> usize {
        self.packed.iter().map(Shard::heap_bytes).sum::<usize>()
            + self.overflow.iter().map(Shard::heap_bytes).sum::<usize>()
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        let swapped = self.pack_swapped.unwrap_or(false);
        let mut total = 0usize;
        let mut packed_dedup: Vec<Option<Vec<u64>>> = Vec::with_capacity(SHARDS);
        for shard in self.packed.iter() {
            if shard.sorted {
                total += shard.items.len();
                packed_dedup.push(None);
            } else {
                let mut copy = shard.items.clone();
                copy.sort_unstable();
                copy.dedup();
                total += copy.len();
                packed_dedup.push(Some(copy));
            }
        }
        let mut overflow_dedup: Vec<Option<Vec<[u64; 2]>>> = Vec::with_capacity(SHARDS);
        for shard in self.overflow.iter() {
            if shard.sorted {
                total += shard.items.len();
                overflow_dedup.push(None);
            } else {
                let mut copy = shard.items.clone();
                copy.sort_unstable();
                copy.dedup();
                total += copy.len();
                overflow_dedup.push(Some(copy));
            }
        }
        write_var_uint(total as u64, out);
        for (shard, dedup) in self.packed.iter().zip(packed_dedup.iter()) {
            let slice = dedup.as_deref().unwrap_or(&shard.items);
            for &key in slice {
                let (u, f_bits) = unpack_uint_float(key);
                let pair = if swapped { [f_bits, u] } else { [u, f_bits] };
                for (i, &bits) in pair.iter().enumerate() {
                    coordinator_fileformat::value_codec::write_value(
                        &self.types[i],
                        &self.fields[i].value(bits),
                        out,
                    )
                    .map_err(in_state)?;
                }
            }
        }
        for (shard, dedup) in self.overflow.iter().zip(overflow_dedup.iter()) {
            let slice = dedup.as_deref().unwrap_or(&shard.items);
            for &pair in slice {
                for (i, &bits) in pair.iter().enumerate() {
                    coordinator_fileformat::value_codec::write_value(
                        &self.types[i],
                        &self.fields[i].value(bits),
                        out,
                    )
                    .map_err(in_state)?;
                }
            }
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let count = read_var_uint(input)?;
        if count > 1_000_000_000 {
            return Err(corrupt("too many values in a collection state"));
        }
        for _ in 0..count {
            let mut key = [0; 2];
            for (i, key) in key.iter_mut().enumerate() {
                let v = coordinator_fileformat::value_codec::read_value(&self.types[i], input)
                    .map_err(in_state)?;
                *key = self.fields[i].bits(&v).expect("native numeric state");
            }
            self.insert_pair(key[0], key[1]);
        }
        Ok(())
    }
}
