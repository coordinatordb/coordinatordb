/*! Block-oriented hash join cursor, parallel probing, and output assembly. */

use hashbrown::HashMap;
use hashbrown::hash_map::Entry;
use std::collections::VecDeque;
use std::mem::size_of;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer, ColumnView, RowSelection};
use coordinator_expr::{EvalExpr, eval_block};
use coordinator_plan::{Join, JoinStrategy, JoinType, PlanNode};
use coordinator_system::QueryStatus;
use coordinator_types::{Collation, DataType, Result, Value};

use crate::BlockCursor;
use crate::context::EvalCtx;
use crate::env::Env;
use crate::keys::BlockKey;
use crate::memory::{MemoryTracker, Reservation};
use crate::runtime::Runtime;

use super::index::{
    BlockProbe, IntegerIndex, JoinField, JoinIndex, JoinIndexBuilder, PackedJoinBin,
    PackedJoinIndex, ProbeTask, block_join_key, eval_join_columns, integer_bin, integer_value,
    pack_join_key,
};
use super::membership::MembershipJoin;
use super::runtime_filter::JoinRuntimeFilters;
use super::{asof, estimated_join_rows, full_keys, is_parallel_pipeline_breaker, should_swap_join};

pub(super) fn block_join_projected<'e>(
    j: &'e Join,
    env: Env<'e>,
    required: Option<Vec<bool>>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    if matches!(j.strategy, JoinStrategy::Asof { .. }) {
        return asof::build_block(j, env, required);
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
    if !matches!(
        j.join_type,
        JoinType::Inner
            | JoinType::Left
            | JoinType::Right
            | JoinType::Full
            | JoinType::Semi
            | JoinType::Anti
            | JoinType::RightSemi
            | JoinType::RightAnti
    ) || j
        .on
        .as_ref()
        .is_some_and(|expr| !coordinator_plan::safe_to_defer(expr))
    {
        return Ok(None);
    }
    if j.on.is_some()
        && !left_keys
            .iter()
            .chain(right_keys)
            .all(coordinator_plan::safe_to_defer)
    {
        return Ok(None);
    }
    let direct = if key_types.len() == 1
        && matches!(
            &key_types[0],
            DataType::Bool
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
        ) {
        match (&left_keys[0], &right_keys[0]) {
            (EvalExpr::Column(left), EvalExpr::Column(right)) => Some((*left, *right)),
            _ => None,
        }
    } else {
        None
    };
    if matches!(j.join_type, JoinType::Full)
        && j.on.is_none()
        && key_types == &[DataType::UInt64]
        && let (Some((probe, build)), Some(used)) = (direct, required.as_deref())
        && used
            .iter()
            .enumerate()
            .all(|(i, &read)| !read || i == probe || i == j.left_width + build)
        && let Some(cursor) = full_keys::build(j, env, probe, build, used)?
    {
        return Ok(Some(cursor));
    }
    if matches!(
        j.join_type,
        JoinType::Semi | JoinType::Anti | JoinType::RightSemi | JoinType::RightAnti
    ) && j.on.is_none()
        && matches!(
            &key_types[..],
            [DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64]
        )
        && let Some((probe, build)) = direct
        && let Some(used) = &required
    {
        let right_side = matches!(j.join_type, JoinType::RightSemi | JoinType::RightAnti);
        let other_unused = if right_side {
            used[..j.left_width].iter().all(|u| !*u)
        } else {
            used[j.left_width..].iter().all(|u| !*u)
        };
        if other_unused
            && let Some(left) = crate::ops::block::build(&j.left, env, &[])?
            && let Some(right) = crate::ops::block::build(&j.right, env, &[])?
            && let (Some(ls), Some(rs)) = (left.schema(), right.schema())
        {
            let mut types = ls
                .types()
                .iter()
                .map(|t| {
                    if j.left_fill.is_empty() {
                        t.clone()
                    } else {
                        t.make_nullable()
                    }
                })
                .collect::<Vec<_>>();
            types.extend(rs.types().iter().map(|t| {
                if j.right_fill.is_empty() {
                    t.clone()
                } else {
                    t.make_nullable()
                }
            }));
            let (probe_cursor, build_cursor, probe_col, build_col) = if right_side {
                (right, left, build, probe)
            } else {
                (left, right, probe, build)
            };
            return Ok(Some(Box::new(MembershipJoin {
                left: probe_cursor,
                right: Some(build_cursor),
                probe: probe_col,
                build: build_col,
                anti: matches!(j.join_type, JoinType::Anti | JoinType::RightAnti),
                right_side,
                left_width: j.left_width,
                used: used.clone(),
                schema: Arc::new(BlockSchema::new(types)),
                set: crate::runtime::InSet::u64(),
                held: None,
                runtime_filters: &j.runtime_filters,
            })));
        }
    }
    let is_right_membership = matches!(j.join_type, JoinType::RightSemi | JoinType::RightAnti);
    let swap = j.on.is_none()
        && left_keys
            .iter()
            .chain(right_keys)
            .all(coordinator_plan::safe_to_defer)
        && (is_right_membership || should_swap_join(j, env)?);
    if is_right_membership && !swap {
        // Right semi/anti with residual ON falls back to row-mode HashJoinCursor.
        return Ok(None);
    }
    let build_input = |node: &'e PlanNode| {
        let node = if is_parallel_pipeline_breaker(node) {
            node
        } else {
            match node {
                PlanNode::Parallel { input } => &**input,
                node => node,
            }
        };
        crate::ops::block::build(node, env, &[])
    };
    let (probe_node, build_node) = if swap {
        (&j.right, &j.left)
    } else {
        (&j.left, &j.right)
    };
    let probe_breaker = is_parallel_pipeline_breaker(probe_node);
    let parallel_input = !probe_breaker
        && matches!(
            j.join_type,
            JoinType::Left | JoinType::Right | JoinType::Full
        )
        && matches!(&**probe_node, PlanNode::Parallel { .. });
    let left = if parallel_input || probe_breaker {
        crate::ops::block::build(probe_node, env, &[])?
    } else {
        build_input(probe_node)?
    };
    let Some(left) = left else { return Ok(None) };
    let Some(right) = build_input(build_node)? else {
        return Ok(None);
    };
    let left_schema = left.schema();
    let right_schema = right.schema();
    if (j.on.is_some() || !matches!(j.join_type, JoinType::Inner | JoinType::Semi))
        && (left_schema.is_none() || right_schema.is_none())
    {
        // An empty child cannot supply a missing schema for an outer row.
        return Ok(None);
    }
    let (left_width, right_width) = if swap {
        (j.right_width, j.left_width)
    } else {
        (j.left_width, j.right_width)
    };
    let left_template = left_schema
        .map(|schema| Block::new(schema, (0..left_width).map(|_| None).collect(), 0))
        .transpose()?;
    let required = required.map(|required| {
        if swap {
            required[j.left_width..]
                .iter()
                .chain(&required[..j.left_width])
                .copied()
                .collect()
        } else {
            required
        }
    });
    let (left_keys, right_keys) = if swap {
        (right_keys, left_keys)
    } else {
        (left_keys, right_keys)
    };
    let (left_fill, right_fill) = if swap {
        (&j.right_fill, &j.left_fill)
    } else {
        (&j.left_fill, &j.right_fill)
    };
    let join_type = if swap {
        match &j.join_type {
            JoinType::Left => JoinType::Right,
            JoinType::Right => JoinType::Left,
            JoinType::Inner => JoinType::Inner,
            JoinType::RightSemi => JoinType::Semi,
            JoinType::RightAnti => JoinType::Anti,
            _ => unreachable!(
                "build-side swap is restricted to inner, outer, and right semi/anti hash joins"
            ),
        }
    } else {
        j.join_type.clone()
    };
    let direct = if swap {
        direct.map(|(left, right)| (right, left))
    } else {
        direct
    };
    Ok(Some(Box::new(BlockHashJoin {
        env,
        left,
        right: Some(right),
        left_keys,
        right_keys,
        key_types,
        key_collations,
        join_type,
        left_fill,
        right_fill,
        left_width,
        right_width,
        direct,
        required,
        residual: j.on.as_ref(),
        residual_columns: j.on.as_ref().map(|expr| {
            if crate::ops::block::has_correlated_subquery(expr, env) {
                vec![true; j.left_width + j.right_width]
            } else {
                let mut used = vec![false; j.left_width + j.right_width];
                for register in coordinator_expr::column_refs(expr) {
                    used[register] = true;
                }
                used
            }
        }),
        residual_matched: false,
        swap_output: swap,
        build_rows: if direct.is_some() {
            estimated_join_rows(build_node, env)?
        } else {
            None
        },
        direct_table: IntegerIndex::default(),
        parallel_probe: None,
        parallel_input,
        probe_breaker,
        prefetched_probe: None,
        runtime_range: None,
        right_blocks: Vec::new(),
        right_schema,
        left_template,
        all_right_rows: Vec::new(),
        matched_right: Vec::new(),
        right_unmatched_done: false,
        unmatched_position: 0,
        table: JoinIndex::default(),
        packed_table: None,
        packed_key: Vec::new(),
        packed_sampled: 0,
        packed_sample_blocks: 0,
        packed_rejected: 0,
        packed_filter: false,
        next_rows: Vec::new(),
        probe_key: Vec::new(),
        probe: None,
        tasks: VecDeque::new(),
        cancel: Arc::new(AtomicBool::new(false)),
        built: false,
        done: false,
        held: None,
        runtime_filters: &j.runtime_filters,
    })))
}

struct BlockHashJoin<'e> {
    env: Env<'e>,
    left: Box<dyn BlockCursor + 'e>,
    right: Option<Box<dyn BlockCursor + 'e>>,
    left_keys: &'e [EvalExpr],
    right_keys: &'e [EvalExpr],
    key_types: &'e [DataType],
    key_collations: &'e [Collation],
    join_type: JoinType,
    left_fill: &'e [Value],
    right_fill: &'e [Value],
    left_width: usize,
    right_width: usize,
    direct: Option<(usize, usize)>,
    required: Option<Vec<bool>>,
    residual: Option<&'e EvalExpr>,
    residual_columns: Option<Vec<bool>>,
    residual_matched: bool,
    swap_output: bool,
    build_rows: Option<u64>,
    direct_table: IntegerIndex,
    parallel_probe: Option<ParallelProbe>,
    parallel_input: bool,
    probe_breaker: bool,
    prefetched_probe: Option<Block>,
    runtime_range: Option<(u64, u64)>,
    right_blocks: Vec<Block>,
    right_schema: Option<Arc<BlockSchema>>,
    left_template: Option<Block>,
    all_right_rows: Vec<(u32, u32)>,
    matched_right: Vec<bool>,
    right_unmatched_done: bool,
    unmatched_position: usize,
    table: JoinIndex<Vec<BlockKey>>,
    packed_table: Option<Arc<PackedJoinIndex>>,
    packed_key: Vec<u8>,
    packed_sampled: usize,
    packed_sample_blocks: usize,
    packed_rejected: usize,
    packed_filter: bool,
    next_rows: Vec<usize>,
    probe_key: Vec<BlockKey>,
    probe: Option<BlockProbe>,
    tasks: VecDeque<ProbeTask>,
    cancel: Arc<AtomicBool>,
    built: bool,
    done: bool,
    held: Option<Reservation>,
    runtime_filters: &'e [coordinator_plan::RuntimeFilterProducer],
}

impl BlockHashJoin<'_> {
    fn sample_packed_filter(&mut self, block: &Block, rt: &Runtime) -> Result<()> {
        if self.packed_sample_blocks >= 2 {
            return Ok(());
        }
        let Some(table) = &self.packed_table else {
            return Ok(());
        };
        if table.pair.is_some() {
            return Ok(());
        }
        if self
            .left_keys
            .iter()
            .any(|key| !matches!(key, EvalExpr::Column(_)))
        {
            return Ok(());
        }
        let keys = self
            .left_keys
            .iter()
            .map(|expr| {
                let EvalExpr::Column(register) = expr else {
                    unreachable!()
                };
                block.column(*register)
            })
            .collect::<Result<Vec<_>>>()?;
        for row in (0..block.rows()).step_by(block.rows().div_ceil(256).max(1)) {
            if let Some(hash) = pack_join_key(
                keys.iter().copied(),
                &table.fields,
                row,
                &mut self.packed_key,
            )? {
                self.packed_sampled += 1;
                self.packed_rejected +=
                    usize::from(table.first(hash, &self.packed_key, false) == usize::MAX);
            }
        }
        self.packed_sample_blocks += 1;
        self.packed_filter = self.packed_sampled >= 128
            && self.packed_rejected * 4 > self.packed_sampled
            && table.enable_filter(rt)?;
        Ok(())
    }

    /** Push a bounded set from the uncast, binary build keys into the probe's primary index. */
    fn push_key_probe(&mut self, rt: &Runtime) -> Result<()> {
        const MAX_KEYS: usize = 64;
        const MAX_BYTES: u64 = 64 * 1024;
        if self.all_right_rows.len() > 4096
            || self.key_types.len() > 8
            || self.key_collations.iter().any(|&c| c != Collation::Binary)
        {
            return Ok(());
        }
        let mut left = Vec::with_capacity(self.key_types.len());
        let mut right = Vec::with_capacity(self.key_types.len());
        for ((probe, build), ty) in self
            .left_keys
            .iter()
            .zip(self.right_keys)
            .zip(self.key_types)
        {
            let (EvalExpr::Column(probe), EvalExpr::Column(build)) = (probe, build) else {
                return Ok(());
            };
            if !coordinator_storage::supports_join_key_stats(ty)
                || self
                    .right_schema
                    .as_ref()
                    .is_some_and(|schema| schema.types().get(*build) != Some(ty))
            {
                return Ok(());
            }
            left.push((*probe, ty.clone()));
            right.push(*build);
        }
        let Some(order) = self.left.key_probe_order(&left) else {
            return Ok(());
        };
        let mut points = hashbrown::HashSet::new();
        let mut held = Reservation::new(rt.memory());
        for block in &self.right_blocks {
            let columns = order
                .iter()
                .map(|&i| block.column(right[i]))
                .collect::<Result<Vec<_>>>()?;
            for row in 0..block.rows() {
                if columns.iter().any(|column| column.is_null(row)) {
                    continue;
                }
                let bytes = 2
                    * (size_of::<Vec<Value>>()
                        + columns.len() * size_of::<Value>()
                        + columns
                            .iter()
                            .filter_map(|column| column.as_bytes(row))
                            .map(<[u8]>::len)
                            .sum::<usize>());
                if bytes as u64 > MAX_BYTES {
                    return Ok(());
                }
                let point = columns
                    .iter()
                    .map(|column| column.value(row))
                    .collect::<Result<Vec<_>>>()?;
                if !points.insert(point) {
                    continue;
                }
                if points.len() > MAX_KEYS
                    || held.bytes().saturating_add(bytes as u64) > MAX_BYTES
                    || held.grow(bytes as u64).is_err()
                {
                    return Ok(());
                }
            }
        }
        self.left.set_key_probe(points.into_iter().collect(), held);
        Ok(())
    }

    fn build(&mut self, rt: &mut Runtime) -> Result<()> {
        let mut rf_builders = JoinRuntimeFilters::start(
            self.runtime_filters,
            rt,
            self.swap_output,
            self.build_rows.and_then(|r| usize::try_from(r).ok()),
        );
        let mut right = self.right.take().expect("right input present");
        let mut buffered = VecDeque::new();
        let mut buffered_rows = 0;
        let mut held = Reservation::batched(rt.memory());
        let workers = rt
            .query_settings()
            .workers()
            .min(crate::worker::WorkerPool::capacity())
            .max(1);
        const MIN_INTEGER_ROWS: usize = 4 * 65_536;
        let large_integer = self.direct.is_some()
            && workers >= 4
            && rt.memory().limit() == 0
            && self
                .build_rows
                .is_some_and(|rows| rows >= MIN_INTEGER_ROWS as u64);
        let buffer_target = if large_integer {
            MIN_INTEGER_ROWS
        } else if self.direct.is_none() && workers > 1 {
            workers.saturating_mul(32_768)
        } else {
            0
        };
        while buffered_rows < buffer_target {
            rt.check_deadline()?;
            let Some(block) = right.next_block(rt)? else {
                break;
            };
            held.grow(block.allocated_bytes())?;
            buffered_rows += block.rows();
            buffered.push_back(block);
        }
        let lanes = if self.direct.is_none() {
            workers.min(buffered_rows / 32_768).max(1)
        } else {
            1
        };
        let packed_layout = (self.direct.is_none()
            && self.residual.is_none()
            && matches!(
                self.join_type,
                JoinType::Inner | JoinType::Left | JoinType::Semi | JoinType::Anti
            )
            && self
                .left_keys
                .iter()
                .chain(self.right_keys)
                .all(coordinator_plan::runs_anywhere)
            && self.key_collations.iter().all(|&c| c == Collation::Binary))
        .then(|| {
            self.key_types
                .iter()
                .map(|ty| match ty.base() {
                    DataType::String | DataType::FixedString(_) => Some(JoinField::Bytes),
                    DataType::Float16 | DataType::Float32 | DataType::Float64 => {
                        Some(JoinField::Float)
                    }
                    DataType::Bool
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Date
                    | DataType::Date32
                    | DataType::DateTime(_) => Some(JoinField::Integer),
                    _ => None,
                })
                .collect::<Option<Arc<[JoinField]>>>()
        })
        .flatten();
        let mut packed_bins = packed_layout.as_ref().map(|_| {
            (0..lanes)
                .map(|_| PackedJoinBin::default())
                .collect::<Vec<_>>()
        });
        let mut packed_key = Vec::new();
        let mut packed_staged = Reservation::batched(rt.memory());
        let mut table = JoinIndexBuilder::new(lanes, rt.memory());
        // A scan estimate includes rows that range pruning or PREWHERE may exclude.
        let mut partition = large_integer && buffered_rows >= MIN_INTEGER_ROWS;
        if partition {
            // A handful of heavily repeated keys gives the workers too little independent work.
            let register = self.direct.expect("integer build key").1;
            let stride = buffered_rows / 128;
            let mut sample = Vec::with_capacity(8);
            let mut offset = 0;
            for block in &buffered {
                let keys = block.column(register)?;
                while offset < block.rows() && sample.len() < 8 {
                    if let Some(key) = integer_value(keys, offset)?
                        && !sample.contains(&key)
                    {
                        sample.push(key);
                    }
                    offset += stride;
                }
                if sample.len() == 8 {
                    break;
                }
                offset -= block.rows();
            }
            partition = sample.len() == 8;
        }
        let mut integer_bins = partition.then(|| {
            let lanes = workers
                .min((self.build_rows.unwrap_or(0) / 65_536) as usize)
                .next_power_of_two();
            (0..lanes).map(|_| Vec::new()).collect::<Vec<_>>()
        });
        let mut staged = Reservation::batched(rt.memory());
        let mut direct_table: HashMap<u64, (usize, usize)> = HashMap::new();
        let mut next_rows = Vec::new();
        let mut runtime_range: Option<(u64, u64)> = None;
        loop {
            let block = if let Some(block) = buffered.pop_front() {
                block
            } else {
                let Some(block) = right.next_block(rt)? else {
                    break;
                };
                held.grow(block.allocated_bytes())?;
                block
            };
            rt.check_deadline()?;
            if self.right_schema.is_none() {
                self.right_schema = Some(Arc::clone(block.schema()));
            }
            let block_index = self.right_blocks.len() as u32;
            let keys = if self.direct.is_none() {
                eval_join_columns(rt, self.env, self.right_keys, self.key_types, &block)?
            } else {
                Vec::new()
            };
            let direct_keys = self.direct.map(|(_, i)| block.column(i)).transpose()?;
            if rf_builders.is_active() {
                if let Some(col) = direct_keys {
                    rf_builders.insert_single_column(0, col, true);
                } else {
                    rf_builders.insert_columns(&keys, true);
                }
            }
            held.grow(block.rows() as u64 * (size_of::<(u32, u32)>() + size_of::<usize>()) as u64)?;
            if let (Some(strings), Some(bins)) = (&packed_layout, &mut packed_bins) {
                let base = self.all_right_rows.len();
                next_rows.resize(base + block.rows(), usize::MAX);
                self.all_right_rows
                    .extend((0..block.rows()).map(|row| (block_index, row as u32)));
                for row in 0..block.rows() {
                    if row % 4096 == 0 {
                        rt.check_deadline()?;
                    }
                    if let Some(hash) = pack_join_key(&keys, strings, row, &mut packed_key)? {
                        bins[hash as usize % lanes].push(hash, base + row, &packed_key);
                    }
                }
                let bytes =
                    bins.iter().map(PackedJoinBin::bytes).sum::<usize>() + packed_key.capacity();
                packed_staged.grow(bytes as u64 - packed_staged.bytes())?;
                self.right_blocks.push(block);
                continue;
            }
            if let (Some(keys), Some(bins)) = (direct_keys, integer_bins.as_mut()) {
                let mask = bins.len() - 1;
                let base = self.all_right_rows.len();

                next_rows.resize(base + block.rows(), usize::MAX);
                self.all_right_rows
                    .extend((0..block.rows()).map(|row| (block_index, row as u32)));
                for row in 0..block.rows() {
                    if row % 4096 == 0 {
                        rt.check_deadline()?;
                    }
                    if let Some(key) = integer_value(keys, row)? {
                        bins[integer_bin(key, mask)].push((key, base + row));
                        runtime_range = Some(
                            runtime_range.map_or((key, key), |(lo, hi)| (lo.min(key), hi.max(key))),
                        );
                    }
                }
                let bytes =
                    bins.iter().map(Vec::capacity).sum::<usize>() * size_of::<(u64, usize)>();
                staged.grow(bytes as u64 - staged.bytes())?;
                self.right_blocks.push(block);
                continue;
            }
            for row in 0..block.rows() {
                if row % 256 == 0 {
                    rt.check_deadline()?;
                }
                let right_index = self.all_right_rows.len();
                self.all_right_rows.push((block_index, row as u32));
                next_rows.push(usize::MAX);
                if let Some(keys) = direct_keys {
                    if let Some(key) = integer_value(keys, row)? {
                        runtime_range = Some(match runtime_range {
                            Some((min, max)) => (min.min(key), max.max(key)),
                            None => (key, key),
                        });
                        match direct_table.entry(key) {
                            Entry::Occupied(mut entry) => {
                                next_rows[entry.get().1] = right_index;
                                entry.get_mut().1 = right_index;
                            }
                            Entry::Vacant(entry) => {
                                held.grow(size_of::<(u64, (usize, usize))>() as u64)?;
                                entry.insert((right_index, right_index));
                            }
                        }
                    }
                    continue;
                }
                let mut key = Vec::with_capacity(keys.len());
                if block_join_key(&keys, row, self.key_collations, &mut key) {
                    let bytes = key.iter().map(BlockKey::bytes).sum();
                    table.insert(key, right_index, bytes, &mut next_rows, &mut held)?;
                }
            }
            self.right_blocks.push(block);
        }
        self.direct_table = match integer_bins {
            Some(bins) => IntegerIndex::from_bins(
                bins,
                runtime_range,
                &mut next_rows,
                &mut held,
                staged,
                workers,
                rt,
            )?,
            None => IntegerIndex::build(direct_table, runtime_range, &mut held),
        };
        self.runtime_range = runtime_range;
        if matches!(self.join_type, JoinType::Inner | JoinType::Semi)
            && self.residual.is_none()
            && let Some((probe, _)) = self.direct
            && self.left.accepts_integer_probe(probe)
        {
            let keys = self.direct_table.probe_keys();
            let bound = if keys.is_none()
                && !self.key_types[0].base().is_unsigned_integer()
                && runtime_range.is_some_and(|(lo, hi)| lo as i64 > hi as i64)
            {
                self.direct_table.signed_bounds()
            } else {
                runtime_range
            };
            self.left.set_integer_probe(probe, keys, bound);
        }
        if self.direct.is_none()
            && matches!(self.join_type, JoinType::Inner | JoinType::Semi)
            && self.residual.is_none()
        {
            self.push_key_probe(rt)?;
        }
        if let (Some(strings), Some(bins)) = (packed_layout, packed_bins) {
            let integer_bounds = if self.all_right_rows.len() <= 4096
                && let Some(position) = strings
                    .iter()
                    .position(|&field| field == JoinField::Integer)
                && let EvalExpr::Column(register) = self.right_keys[position]
            {
                let mut range: Option<(usize, u64, u64)> = None;
                for block in &self.right_blocks {
                    let column = block.column(register)?;
                    for row in 0..block.rows() {
                        if let Some(key) = integer_value(column, row)? {
                            range = Some(range.map_or((position, key, key), |(_, low, high)| {
                                (position, low.min(key), high.max(key))
                            }));
                        }
                    }
                }
                range
            } else {
                None
            };
            self.packed_table = Some(Arc::new(PackedJoinIndex::build(
                bins,
                strings,
                integer_bounds,
                &mut next_rows,
                rt,
            )?));
            drop(packed_staged);
        } else {
            self.table = table.finish(&mut next_rows, rt)?;
        }
        self.next_rows = next_rows;
        self.matched_right = vec![false; self.all_right_rows.len()];
        held.grow(self.all_right_rows.len() as u64)?;
        // Publish finalized runtime filters strictly before opening or prefetching the probe side.
        rf_builders.publish();
        let packed_inputs = self.packed_table.as_ref().map(|table| {
            let inputs: Arc<[(EvalExpr, DataType)]> = self
                .left_keys
                .iter()
                .cloned()
                .zip(self.key_types.iter().map(DataType::make_nullable_safe))
                .collect();
            (table.clone(), inputs)
        });
        // When the probe side is a parallel pipeline breaker (e.g. `Parallel(Aggregate)`),
        // materialize its first block BEFORE reserving `ParallelProbe` slots so the inner
        // aggregation gets all CPU workers and releases them; small results (< 1 full block)
        // also skip spawning probe worker threads entirely.
        let skip_parallel_probe = if self.probe_breaker {
            self.prefetched_probe = self.left.next_block(rt)?;
            self.prefetched_probe
                .as_ref()
                .is_none_or(|b| b.rows() < 65_536)
        } else {
            false
        };
        if !skip_parallel_probe
            && (packed_inputs.is_some()
                || (self.direct.is_some()
                    && matches!(
                        self.join_type,
                        JoinType::Inner
                            | JoinType::Left
                            | JoinType::Right
                            | JoinType::Full
                            | JoinType::Semi
                            | JoinType::Anti
                    )))
            && (self.residual.is_none()
                || (matches!(self.join_type, JoinType::Inner)
                    && self.residual.is_some_and(coordinator_plan::runs_anywhere)))
            && (!matches!(self.join_type, JoinType::Right | JoinType::Full)
                || self.left_template.is_some())
            && rt.query_settings().workers() > 1
            && crate::worker::WorkerPool::available()
            && let Some(right_schema) = self.right_schema.as_ref()
            && let Some(slots) = crate::worker::WorkerPool::reserve(if self.parallel_input {
                rt.query_settings().workers().div_ceil(2)
            } else {
                rt.query_settings().workers()
            })
        {
            let mut required = self.required.clone();
            if let (Some(used), Some(residual)) = (&mut required, &self.residual_columns) {
                for (used, &predicate) in used.iter_mut().zip(residual) {
                    *used |= predicate;
                }
            }
            // Small build inputs are gathered many times. A single address space lets
            // each result block share its selection across all projected build columns.
            let rows: usize = self.right_blocks.iter().map(Block::rows).sum();
            if self.right_blocks.len() > 1 && rows <= 262144 {
                let bytes = self
                    .right_blocks
                    .iter()
                    .map(Block::allocated_bytes)
                    .sum::<u64>();
                if rt.memory().limit() == 0
                    || bytes <= rt.memory().limit().saturating_sub(rt.memory().used())
                {
                    held.grow(bytes)?;
                    let mut offsets = Vec::with_capacity(self.right_blocks.len());
                    let mut offset = 0u32;
                    for b in &self.right_blocks {
                        offsets.push(offset);
                        offset += b.rows() as u32;
                    }
                    let merged = crate::ops::block::concatenate_blocks(
                        std::mem::take(&mut self.right_blocks),
                        right_schema.clone(),
                    )?;
                    for (b, r) in &mut self.all_right_rows {
                        *r += offsets[*b as usize];
                        *b = 0;
                    }
                    self.right_blocks.push(merged);
                    held.shrink(bytes);
                }
            }
            let numeric_residual = self.residual.and_then(|expr| {
                let EvalExpr::Compare {
                    op,
                    null_safe: false,
                    left,
                    right,
                    call,
                } = expr
                else {
                    return None;
                };
                if call.arg_types() != [DataType::Float64, DataType::Float64] {
                    return None;
                }
                let (EvalExpr::Column(a), EvalExpr::Column(b)) = (left.as_ref(), right.as_ref())
                else {
                    return None;
                };
                let (probe, build, reverse) = if *a < self.left_width && *b >= self.left_width {
                    (*a, *b - self.left_width, false)
                } else if *b < self.left_width && *a >= self.left_width {
                    (*b, *a - self.left_width, true)
                } else {
                    return None;
                };
                Some((probe, build, *op, reverse))
            });
            self.parallel_probe = Some(ParallelProbe {
                slots: Arc::new(slots),
                left_register: self.direct.map_or(0, |(register, _)| register),
                packed: packed_inputs,
                right_blocks: std::mem::take(&mut self.right_blocks).into(),
                right_schema: Arc::clone(right_schema),
                left_width: self.left_width,
                right_width: self.right_width,
                required: required.map(Arc::from),
                numeric_residual,
                residual: self
                    .residual
                    .filter(|_| numeric_residual.is_none())
                    .cloned()
                    .map(Arc::new),
                session: rt.worker_session(),
                now_ns: rt.now_ns(),
                process: rt.query_status(),
                swap_output: self.swap_output,
                join_type: self.join_type.clone(),
                left_fill: Arc::from(self.left_fill),
                right_fill: Arc::from(self.right_fill),
                matched_right: matches!(self.join_type, JoinType::Right | JoinType::Full).then(
                    || {
                        Arc::new(
                            (0..self.all_right_rows.len())
                                .map(|_| AtomicBool::new(false))
                                .collect(),
                        )
                    },
                ),
                runtime_range: self.runtime_range,
                table: Arc::new(std::mem::take(&mut self.direct_table)),
                next_rows: std::mem::take(&mut self.next_rows).into(),
                all_right_rows: std::mem::take(&mut self.all_right_rows).into(),
                memory: rt.memory().clone(),
                cancel: Arc::clone(&self.cancel),
                deadline: rt.deadline(),
            });
        }
        held.settle();
        self.held = Some(held);
        self.built = true;
        Ok(())
    }

    fn first_candidate(&mut self, probe: &BlockProbe, row: usize) -> Result<usize> {
        if let Some((register, _)) = self.direct {
            let key = integer_value(probe.block.column(register)?, row)?;
            return Ok(key.map_or(usize::MAX, |key| self.direct_table.first(key)));
        }
        if block_join_key(&probe.keys, row, self.key_collations, &mut self.probe_key) {
            return Ok(self
                .table
                .get(self.probe_key.as_slice())
                .map_or(usize::MAX, |entry| entry.0));
        }
        Ok(usize::MAX)
    }

    fn predicate_mask(
        &self,
        predicate: &EvalExpr,
        left: &Block,
        left_rows: &[u32],
        right_rows: &[Option<(u32, u32)>],
        rt: &mut Runtime,
    ) -> Result<Column> {
        let pairs = assemble_output(
            &self.right_blocks,
            self.right_schema.as_ref().expect("candidate schema"),
            self.left_width,
            self.right_width,
            left,
            left_rows,
            right_rows,
            &[],
            &[],
            self.residual_columns.as_deref(),
        )?;
        let mut held = Reservation::new(rt.memory());
        held.grow(pairs.allocated_bytes())?;
        coordinator_expr::eval_block_auto(
            predicate,
            &pairs,
            &mut EvalCtx {
                env: self.env,
                rt,
                outer: &[],
            },
        )
    }

    /** Test successive candidates only for probe rows still waiting for their first
     * true match. Rows keep their original order even if their chains finish in
     * different rounds. */
    fn existence_batch(
        &mut self,
        predicate: &EvalExpr,
        probe: &mut BlockProbe,
        limit: usize,
        rt: &mut Runtime,
    ) -> Result<Option<Block>> {
        let start = probe.next_row;
        let end = (start + limit).min(probe.block.rows());
        probe.next_row = end;
        let mut pending = Vec::new();
        let mut found = vec![usize::MAX; end - start];
        for row in start..end {
            let head = self.first_candidate(probe, row)?;
            if head != usize::MAX {
                pending.push((row, head));
            }
        }
        let mut held = Reservation::new(rt.memory());
        held.grow(
            (found.capacity() * size_of::<usize>()
                + pending.capacity() * size_of::<(usize, usize)>()) as u64,
        )?;
        let mut left_rows = Vec::new();
        let mut right_rows = Vec::new();
        let mut indices = Vec::new();
        let mut staged = Reservation::new(rt.memory());
        let mut lookahead = 1;
        while !pending.is_empty() {
            rt.check_deadline()?;
            let per_row = (limit / pending.len()).clamp(1, lookahead);
            lookahead = (lookahead * 2).min(limit);
            for (row, next) in &mut pending {
                for _ in 0..per_row {
                    let index = *next;
                    left_rows.push(*row as u32);
                    right_rows.push(Some(self.all_right_rows[index]));
                    indices.push(index);
                    *next = self.next_rows[index];
                    if *next == usize::MAX {
                        break;
                    }
                }
            }
            let bytes = left_rows.capacity() * size_of::<u32>()
                + right_rows.capacity() * size_of::<Option<(u32, u32)>>()
                + indices.capacity() * size_of::<usize>();
            staged.grow(bytes as u64 - staged.bytes())?;
            let mask = self.predicate_mask(predicate, &probe.block, &left_rows, &right_rows, rt)?;
            let mut mask_held = Reservation::new(rt.memory());
            mask_held.grow(mask.allocated_bytes())?;
            for (i, (&row, &index)) in left_rows.iter().zip(&indices).enumerate() {
                let first = &mut found[row as usize - start];
                if *first == usize::MAX && mask.truth(i) == Some(true) {
                    *first = index;
                }
            }
            pending.retain(|(row, next)| *next != usize::MAX && found[*row - start] == usize::MAX);
            left_rows.clear();
            right_rows.clear();
            indices.clear();
        }
        let semi = matches!(self.join_type, JoinType::Semi);
        for (offset, index) in found.into_iter().enumerate() {
            if (index != usize::MAX) == semi {
                left_rows.push((start + offset) as u32);
                right_rows.push((index != usize::MAX).then(|| self.all_right_rows[index]));
            }
        }
        self.residual_output(&probe.block, &left_rows, &right_rows, rt)
    }

    fn residual_output(
        &self,
        left: &Block,
        left_rows: &[u32],
        right_rows: &[Option<(u32, u32)>],
        rt: &Runtime,
    ) -> Result<Option<Block>> {
        if left_rows.is_empty() {
            return Ok(None);
        }
        let output = self.output(left, left_rows, right_rows)?;
        let mut held = Reservation::new(rt.memory());
        held.grow(output.allocated_bytes())?;
        Ok(Some(output.with_reservation(held)))
    }

    /** A probe row is unmatched only after its final candidate, even when its
     * duplicate chain spans several batches. */
    fn residual_batch(&mut self, predicate: &EvalExpr, rt: &mut Runtime) -> Result<Option<Block>> {
        let limit = match rt.memory().limit() {
            0 => 8192,
            bytes => (bytes.saturating_sub(rt.memory().used()) / 128).clamp(1, 8192) as usize,
        };
        let mut probe = self.probe.take().expect("active probe");
        if matches!(self.join_type, JoinType::Semi | JoinType::Anti) {
            let output = self.existence_batch(predicate, &mut probe, limit, rt)?;
            if probe.next_row < probe.block.rows() {
                self.probe = Some(probe);
            }
            return Ok(output);
        }
        let mut events = Vec::new();
        let mut left_rows = Vec::new();
        let mut right_rows = Vec::new();
        while events.len() < limit {
            if probe.next_match == usize::MAX {
                if probe.next_row == probe.block.rows() {
                    break;
                }
                probe.next_match = self.first_candidate(&probe, probe.next_row)?;
                probe.next_row += 1;
            }
            let row = (probe.next_row - 1) as u32;
            let index = probe.next_match;
            if index != usize::MAX {
                left_rows.push(row);
                right_rows.push(Some(self.all_right_rows[index]));
                probe.next_match = self.next_rows[index];
            }
            events.push((row, index, probe.next_match == usize::MAX));
        }
        let mut held = Reservation::new(rt.memory());
        held.grow(
            (events.capacity() * size_of::<(u32, usize, bool)>()
                + left_rows.capacity() * size_of::<u32>()
                + right_rows.capacity() * size_of::<Option<(u32, u32)>>()) as u64,
        )?;
        let mask = if left_rows.is_empty() {
            None
        } else {
            let mask = self.predicate_mask(predicate, &probe.block, &left_rows, &right_rows, rt)?;
            held.grow(mask.allocated_bytes())?;
            Some(mask)
        };
        left_rows.clear();
        right_rows.clear();
        let mut at = 0;
        for (row, index, last) in events {
            if index != usize::MAX {
                if mask.as_ref().expect("candidate mask").truth(at) == Some(true) {
                    left_rows.push(row);
                    right_rows.push(Some(self.all_right_rows[index]));
                    self.residual_matched = true;
                    self.matched_right[index] = true;
                }
                at += 1;
            }
            if last {
                if !self.residual_matched
                    && matches!(self.join_type, JoinType::Left | JoinType::Full)
                {
                    left_rows.push(row);
                    right_rows.push(None);
                }
                self.residual_matched = false;
            }
        }
        let result = self.residual_output(&probe.block, &left_rows, &right_rows, rt)?;
        if probe.next_row < probe.block.rows() || probe.next_match != usize::MAX {
            self.probe = Some(probe);
        }
        Ok(result)
    }

    fn cancel_tasks(&mut self) {
        self.cancel.store(true, Ordering::Relaxed);
        let tasks = std::mem::take(&mut self.tasks);
        let mut finished = Vec::with_capacity(tasks.len());
        for task in tasks {
            drop(task.blocks);
            finished.push(task.finished);
        }
        for result in finished {
            let _ = crate::worker::WorkerPool::receive(&result);
        }
    }

    fn next_parallel(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        loop {
            rt.check_deadline()?;
            if self.tasks.is_empty() {
                if self.right_schema.is_none() {
                    while self.left.next_block(rt)?.is_some() {
                        rt.check_deadline()?;
                    }
                    self.done = true;
                    return Ok(None);
                }
                let build = self.parallel_probe.as_ref().expect("parallel join build");
                let workers = build.slots.0;
                let mut blocks = Vec::with_capacity(workers);
                for _ in 0..workers {
                    rt.check_deadline()?;
                    let next = match self.prefetched_probe.take() {
                        Some(block) => Some(block),
                        None => self.left.next_block(rt)?,
                    };
                    match next {
                        Some(block) => blocks.push(block),
                        None => break,
                    }
                }
                if blocks.is_empty() {
                    self.done = true;
                    return Ok(None);
                }
                for block in blocks {
                    self.sample_packed_filter(&block, rt)?;
                    let build = self
                        .parallel_probe
                        .as_ref()
                        .expect("parallel join build")
                        .clone();
                    let filter = self.packed_filter;
                    let (send, blocks) = mpsc::sync_channel(1);
                    let (done, finished) = mpsc::channel();
                    crate::worker::WorkerPool::spawn(move || {
                        let result = build.probe(block, filter, send);
                        let _ = done.send(result);
                    });
                    self.tasks.push_back(ProbeTask { blocks, finished });
                }
            }
            let received = crate::worker::WorkerPool::receive(
                &self.tasks.front().expect("task present").blocks,
            );
            match received {
                Ok(Ok(block)) => return Ok(Some(block)),
                Ok(Err(error)) => {
                    self.cancel_tasks();
                    return Err(error);
                }
                Err(_) => {
                    let task = self.tasks.pop_front().expect("task present");
                    match crate::worker::WorkerPool::receive(&task.finished) {
                        Ok(Ok(())) => continue,
                        Ok(Err(error)) => {
                            self.cancel_tasks();
                            return Err(error);
                        }
                        Err(_) => {
                            self.cancel_tasks();
                            return Err(coordinator_types::Error::internal(
                                "parallel join worker stopped without a result",
                            ));
                        }
                    }
                }
            }
        }
    }

    fn right_unmatched(&mut self, rt: &Runtime) -> Result<Option<Block>> {
        if self.right_unmatched_done {
            return Ok(None);
        }
        let (addresses, blocks, shared) = match &self.parallel_probe {
            Some(build) => (
                &build.all_right_rows[..],
                &build.right_blocks[..],
                build.matched_right.as_deref(),
            ),
            None => (&self.all_right_rows[..], &self.right_blocks[..], None),
        };
        let mut right_rows = Vec::new();
        let limit = if self.residual.is_some() {
            match rt.memory().limit() {
                0 => 8192,
                bytes => (bytes.saturating_sub(rt.memory().used()) / 128).clamp(1, 8192) as usize,
            }
        } else {
            8192
        };
        while self.unmatched_position < addresses.len() && right_rows.len() < limit {
            let index = self.unmatched_position;
            if index.is_multiple_of(4096) {
                rt.check_deadline()?;
            }
            self.unmatched_position += 1;
            let matched = shared.map_or_else(
                || self.matched_right[index],
                |flags| flags[index].load(Ordering::Relaxed),
            );
            if !matched {
                right_rows.push(addresses[index]);
            }
        }
        self.right_unmatched_done = self.unmatched_position == addresses.len();
        if right_rows.is_empty() {
            return Ok(None);
        }
        let left = self
            .left_template
            .as_ref()
            .expect("left schema available for unmatched right rows");
        let right_schema = self.right_schema.as_ref().expect("right schema present");
        let mut columns = Vec::with_capacity(self.left_width + self.right_width);
        let mut types = Vec::with_capacity(self.left_width + self.right_width);
        for register in 0..self.left_width {
            let output_type = if self.left_fill.is_empty() {
                left.schema().types()[register].clone()
            } else {
                left.schema().types()[register].make_nullable()
            };
            types.push(output_type.clone());
            if self
                .required
                .as_ref()
                .is_some_and(|required| !required[register])
            {
                columns.push(None);
                continue;
            }
            let fill = self
                .left_fill
                .get(register)
                .cloned()
                .unwrap_or_else(|| output_type.default_value());
            columns.push(Some(Column::constant(output_type, fill, right_rows.len())));
        }
        for register in 0..self.right_width {
            let output_type = if self.right_fill.is_empty() {
                right_schema.types()[register].clone()
            } else {
                right_schema.types()[register].make_nullable()
            };
            types.push(output_type.clone());
            if self
                .required
                .as_ref()
                .is_some_and(|required| !required[self.left_width + register])
            {
                columns.push(None);
                continue;
            }
            let mut output = ColumnBuffer::new(&output_type);
            output.reserve(right_rows.len());
            for (block, row) in &right_rows {
                match blocks[*block as usize].columns()[register].as_ref() {
                    Some(column) => output.push_column_row(column, *row as usize)?,
                    None => output.push_default(),
                }
            }
            columns.push(Some(Column::new(Arc::new(output))));
        }
        let block = Block::new(Arc::new(BlockSchema::new(types)), columns, right_rows.len())?;
        let block = reorder_output(block, self.left_width, self.swap_output)?;
        if self.residual.is_some() {
            let mut held = Reservation::new(rt.memory());
            held.grow(block.allocated_bytes())?;
            return Ok(Some(block.with_reservation(held)));
        }
        Ok(Some(block))
    }

    fn output(
        &self,
        left: &Block,
        left_rows: &[u32],
        right_rows: &[Option<(u32, u32)>],
    ) -> Result<Block> {
        let block = assemble_output(
            &self.right_blocks,
            self.right_schema.as_ref().expect("matched right schema"),
            self.left_width,
            self.right_width,
            left,
            left_rows,
            right_rows,
            self.left_fill,
            self.right_fill,
            self.required.as_deref(),
        )?;
        reorder_output(block, self.left_width, self.swap_output)
    }
}

pub(super) fn reorder_output(block: Block, left_width: usize, swap: bool) -> Result<Block> {
    if !swap {
        return Ok(block);
    }
    let mut types = block.schema().types()[left_width..].to_vec();
    types.extend_from_slice(&block.schema().types()[..left_width]);
    let mut columns = block.columns()[left_width..].to_vec();
    columns.extend_from_slice(&block.columns()[..left_width]);
    Block::new(Arc::new(BlockSchema::new(types)), columns, block.rows())
}

/** A contiguous probe run shares its source columns without building an address vector. */
fn match_selection(rows: &[u32], source_rows: usize) -> RowSelection {
    if let (Some(&first), Some(&last)) = (rows.first(), rows.last())
        && last
            .checked_sub(first)
            .is_some_and(|span| span as usize + 1 == rows.len())
        && rows.windows(2).all(|w| w[0].checked_add(1) == Some(w[1]))
    {
        if first == 0 && rows.len() == source_rows {
            return RowSelection::All;
        }
        if let Some(end) = last.checked_add(1) {
            return RowSelection::range(first..end);
        }
    }
    RowSelection::indices(rows.to_vec())
}

/** Widen matched numeric rows to the outer join's nullable type in one pass. */
fn matched_nullable(column: &Column, selection: &RowSelection) -> Result<Option<Column>> {
    let rows = selection.len(column.len());
    if let Some(value) = column.constant_value() {
        return Ok(Some(Column::constant(
            column.data_type().make_nullable(),
            value.clone(),
            rows,
        )));
    }
    let Some((buffer, source)) = column.buffer() else {
        return Ok(None);
    };
    let view = buffer.view();
    if view.nulls.is_some() {
        return Ok(None);
    }
    macro_rules! gather {
        ($values:expr, $constructor:ident) => {{
            let positions = source.select(selection, buffer.len());
            let values = match positions {
                RowSelection::All => $values.to_vec(),
                RowSelection::Range { start, end } => {
                    $values[start as usize..end as usize].to_vec()
                }
                RowSelection::Indices(rows) => rows.iter().map(|&i| $values[i as usize]).collect(),
            };
            ColumnBuffer::$constructor(values)
        }};
    }
    let values = match (column.data_type(), view.values) {
        (DataType::UInt64, ColumnView::UInt64(v)) => gather!(v, from_u64),
        (DataType::Int64, ColumnView::Int64(v)) => gather!(v, from_i64),
        (DataType::Float64, ColumnView::Float64(v)) => gather!(v, from_f64),
        _ => return Ok(None),
    };
    Ok(Some(Column::new(Arc::new(
        values.with_numeric_nulls(vec![0; rows])?,
    ))))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn assemble_output(
    right_blocks: &[Block],
    right_schema: &Arc<BlockSchema>,
    left_width: usize,
    right_width: usize,
    left: &Block,
    left_rows: &[u32],
    right_rows: &[Option<(u32, u32)>],
    left_fill: &[Value],
    right_fill: &[Value],
    required: Option<&[bool]>,
) -> Result<Block> {
    let rows = left_rows.len();
    let left_selection = match_selection(left_rows, left.rows());
    let mut columns = Vec::with_capacity(left_width + right_width);
    let mut types = Vec::with_capacity(left_width + right_width);
    for register in 0..left_width {
        let output_type = if left_fill.is_empty() {
            left.schema().types()[register].clone()
        } else {
            left.schema().types()[register].make_nullable()
        };
        let source_type = &left.schema().types()[register];
        if required.is_some_and(|required| !required[register]) {
            columns.push(None);
            types.push(output_type);
            continue;
        }
        if source_type == &output_type {
            columns.push(
                left.columns()[register]
                    .as_ref()
                    .map(|column| column.selected(left_selection.clone())),
            );
        } else if let Some(column) = &left.columns()[register]
            && let Some(nullable) = matched_nullable(column, &left_selection)?
        {
            columns.push(Some(nullable));
        } else {
            let mut output = ColumnBuffer::new(&output_type);
            output.reserve(rows);
            for &row in left_rows {
                match left.columns()[register].as_ref() {
                    Some(column) => output.push_column_row(column, row as usize)?,
                    None => output.push_default(),
                }
            }
            columns.push(Some(Column::new(Arc::new(output))));
        }
        types.push(output_type);
    }
    let same_block = right_rows
        .first()
        .and_then(|first| first.map(|(block, _)| block))
        .filter(|first| {
            right_rows
                .iter()
                .all(|address| address.map(|(block, _)| block) == Some(*first))
        });
    let right_selection = same_block.map(|_| {
        RowSelection::indices(
            right_rows
                .iter()
                .filter_map(|address| address.map(|(_, row)| row))
                .collect::<Vec<_>>(),
        )
    });
    for register in 0..right_width {
        let output_type = if right_fill.is_empty() {
            right_schema.types()[register].clone()
        } else {
            right_schema.types()[register].make_nullable()
        };
        types.push(output_type.clone());
        if required.is_some_and(|required| !required[left_width + register]) {
            columns.push(None);
            continue;
        }
        let column = if let (Some(block_index), Some(selection)) = (same_block, &right_selection)
            && let Some(column) = &right_blocks[block_index as usize].columns()[register]
        {
            if right_schema.types()[register] == output_type {
                Some(column.selected(selection.clone()))
            } else if let Some(nullable) = matched_nullable(column, selection)? {
                Some(nullable)
            } else {
                let mut output = ColumnBuffer::new(&output_type);
                output.reserve(rows);
                output.extend_column(&column.selected(selection.clone()))?;
                Some(Column::new(Arc::new(output)))
            }
        } else {
            let mut output = ColumnBuffer::new(&output_type);
            output.reserve(right_rows.len());
            for address in right_rows {
                let Some((block, row)) = address else {
                    output.push(
                        right_fill
                            .get(register)
                            .cloned()
                            .unwrap_or_else(|| output_type.default_value()),
                    )?;
                    continue;
                };
                match &right_blocks[*block as usize].columns()[register] {
                    Some(column) => output.push_column_row(column, *row as usize)?,
                    None => output.push_default(),
                }
            }
            Some(Column::new(Arc::new(output)))
        };
        columns.push(column);
    }
    Block::new(Arc::new(BlockSchema::new(types)), columns, rows)
}

type PackedProbeKeys = (Arc<PackedJoinIndex>, Arc<[(EvalExpr, DataType)]>);

#[derive(Clone)]
struct ParallelProbe {
    slots: Arc<crate::worker::WorkerSlots>,
    left_register: usize,
    packed: Option<PackedProbeKeys>,
    left_fill: Arc<[Value]>,
    right_fill: Arc<[Value]>,
    right_blocks: Arc<[Block]>,
    right_schema: Arc<BlockSchema>,
    left_width: usize,
    right_width: usize,
    residual: Option<Arc<EvalExpr>>,
    numeric_residual: Option<(usize, usize, coordinator_types::ComparisonOp, bool)>,
    session: crate::runtime::WorkerSession,
    now_ns: i128,
    process: Option<Arc<QueryStatus>>,
    required: Option<Arc<[bool]>>,
    swap_output: bool,
    join_type: JoinType,
    matched_right: Option<Arc<Vec<AtomicBool>>>,
    runtime_range: Option<(u64, u64)>,
    table: Arc<IntegerIndex>,
    next_rows: Arc<[usize]>,
    all_right_rows: Arc<[(u32, u32)]>,
    memory: MemoryTracker,
    cancel: Arc<AtomicBool>,
    deadline: Option<std::time::Instant>,
}

/** Borrow contiguous native values once per probe block; selected inputs retain their mapping. */
#[inline]
pub(super) fn contiguous<'a, T>(values: &'a [T], rows: &RowSelection) -> Option<&'a [T]> {
    match rows {
        RowSelection::All => Some(values),
        RowSelection::Range { start, end } => Some(&values[*start as usize..*end as usize]),
        RowSelection::Indices(_) => None,
    }
}

struct FloatOperand<'a> {
    source: &'a Column,
    dense: Option<&'a [f64]>,
}

impl<'a> FloatOperand<'a> {
    fn new(source: &'a Column) -> Self {
        let dense = source.buffer().and_then(|(b, rows)| match b.view().values {
            ColumnView::Float64(values) => contiguous(values, rows),
            _ => None,
        });
        Self { source, dense }
    }
    fn at(&self, row: usize) -> f64 {
        self.dense.map_or_else(
            || self.source.as_f64(row).expect("Float64 join operand"),
            |v| v[row],
        )
    }
}

impl ParallelProbe {
    fn check(&self) -> Result<()> {
        if self.cancel.load(Ordering::Relaxed)
            || self
                .process
                .as_ref()
                .is_some_and(|process| process.is_cancelled())
        {
            return Err(coordinator_types::Error::new(
                coordinator_types::ErrorCode::QueryWasCancelled,
                "Query was cancelled",
            ));
        }
        if self
            .deadline
            .is_some_and(|deadline| std::time::Instant::now() >= deadline)
        {
            return Err(coordinator_types::Error::new(
                coordinator_types::ErrorCode::TimeoutExceeded,
                "Timeout exceeded: elapsed query execution time",
            ));
        }
        Ok(())
    }

    fn emit(
        &self,
        sender: &mpsc::SyncSender<Result<Block>>,
        left: &Block,
        left_rows: &[u32],
        right_rows: &[Option<(u32, u32)>],
    ) -> Result<bool> {
        let block = assemble_output(
            &self.right_blocks,
            &self.right_schema,
            self.left_width,
            self.right_width,
            left,
            left_rows,
            right_rows,
            &self.left_fill,
            &self.right_fill,
            self.required.as_deref(),
        )?;
        let block = if let Some(predicate) = &self.residual {
            let mut ctx = crate::ops::parallel::WorkerCtx::new(0)
                .with_session(&self.session)
                .with_now_ns(self.now_ns)
                .with_resources(self.memory.clone(), self.deadline, self.process.clone());
            let filtered = crate::ops::block::filtered(&block, predicate, &mut ctx)?;
            if filtered.is_empty() {
                return Ok(true);
            }
            filtered
        } else {
            block
        };
        let block = reorder_output(block, self.left_width, self.swap_output)?;
        let mut held = Reservation::new(&self.memory);
        held.grow(block.allocated_bytes())?;
        let block = block.with_reservation(held);
        Ok(sender.send(Ok(block)).is_ok())
    }

    fn probe(
        &self,
        left: Block,
        filter: bool,
        sender: mpsc::SyncSender<Result<Block>>,
    ) -> Result<()> {
        let _thread = self.process.as_ref().map(QueryStatus::enter_thread);
        let capacity = left.rows().min(65_536);
        let mut left_rows = Vec::with_capacity(capacity);
        let mut right_rows = Vec::with_capacity(capacity);
        let direct = self
            .packed
            .is_none()
            .then(|| left.column(self.left_register))
            .transpose()?;
        let mut scratch = Vec::new();
        let mut key_memory = Reservation::new(&self.memory);
        let packed_keys = if let Some((_, inputs)) = &self.packed {
            let mut ctx = crate::ops::parallel::WorkerCtx::new(0)
                .with_session(&self.session)
                .with_now_ns(self.now_ns)
                .with_resources(self.memory.clone(), self.deadline, self.process.clone());
            let mut columns = Vec::with_capacity(inputs.len());
            for (expr, ty) in inputs.iter() {
                let key = eval_block(expr, ty, &left, &mut ctx)?;
                if !matches!(expr, EvalExpr::Column(_)) {
                    key_memory.grow(key.allocated_bytes())?;
                }
                columns.push(key);
            }
            Some(columns)
        } else {
            None
        };
        let dense_pair = packed_keys.as_deref().and_then(|keys| {
            let pair = self.packed.as_ref()?.0.pair.as_ref()?;
            let [key, value] = keys else { return None };
            let (k, kp) = key.buffer()?;
            let (v, vp) = value.buffer()?;
            let (k, v) = (k.view(), v.view());
            if k.nulls.is_some() || v.nulls.is_some() {
                return None;
            }
            let (ColumnView::UInt64(k), ColumnView::Float64(v)) = (k.values, v.values) else {
                return None;
            };
            Some((pair, kp.contiguous(k)?, vp.contiguous(v)?))
        });

        let unsigned_keys =
            direct
                .and_then(|column| column.buffer())
                .and_then(|(buffer, positions)| {
                    let view = buffer.view();
                    if let ColumnView::UInt64(values) = view.values
                        && view.nulls.is_none()
                    {
                        Some((values, positions))
                    } else {
                        None
                    }
                });
        // A unique integer key maps to at most one build row. A filtered probe
        // block can read its selected keys directly without following duplicate links.
        if matches!(self.join_type, JoinType::Inner)
            && self.numeric_residual.is_none()
            && self.matched_right.is_none()
            && let Some((keys, positions)) = unsigned_keys
            && let IntegerIndex::Dense {
                base,
                heads,
                unique: true,
            } = self.table.as_ref()
        {
            for row in 0..left.rows() {
                if row % 256 == 0 {
                    self.check()?;
                }
                let key = keys[positions.source_row(row)];
                let head = IntegerIndex::dense_head(*base, heads, key);
                if head == usize::MAX {
                    continue;
                }
                left_rows.push(row as u32);
                right_rows.push(Some(self.all_right_rows[head]));
                if left_rows.len() == 65_536 {
                    if !self.emit(&sender, &left, &left_rows, &right_rows)? {
                        return Ok(());
                    }
                    left_rows.clear();
                    right_rows.clear();
                }
            }
            if !left_rows.is_empty() {
                self.emit(&sender, &left, &left_rows, &right_rows)?;
            }
            return Ok(());
        }
        let dense_keys = unsigned_keys.and_then(|(values, positions)| positions.contiguous(values));
        let dense_index = match self.table.as_ref() {
            IntegerIndex::Dense { base, heads, .. } => Some((*base, heads.as_slice())),
            _ => None,
        };
        let residual = self
            .numeric_residual
            .map(|(p, b, op, rev)| -> Result<_> {
                Ok((
                    FloatOperand::new(left.column(p)?),
                    self.right_blocks
                        .iter()
                        .map(|block| block.column(b).map(FloatOperand::new))
                        .collect::<Result<Vec<_>>>()?,
                    op,
                    rev,
                ))
            })
            .transpose()?;
        for row in 0..left.rows() {
            if row % 256 == 0 {
                self.check()?;
            }
            let mut current = if let Some((pair, keys, values)) = dense_pair {
                pair.first(keys[row], values[row].to_bits())
            } else if let (Some((base, heads)), Some((keys, positions))) =
                (dense_index, unsigned_keys)
            {
                IntegerIndex::dense_head(base, heads, keys[positions.source_row(row)])
            } else if let Some(keys) = dense_keys {
                self.table.first(keys[row])
            } else if let Some(keys) = direct {
                match integer_value(keys, row)? {
                    Some(key)
                        if self
                            .runtime_range
                            .is_none_or(|(min, max)| key >= min && key <= max) =>
                    {
                        self.table.first(key)
                    }
                    _ => usize::MAX,
                }
            } else {
                let (table, _) = self.packed.as_ref().ok_or_else(|| {
                    coordinator_types::Error::internal("packed join table missing")
                })?;
                let keys = packed_keys.as_ref().ok_or_else(|| {
                    coordinator_types::Error::internal("packed join keys missing")
                })?;
                table.probe(keys.iter(), row, &mut scratch, filter)?
            };
            let unmatched = current == usize::MAX;
            if !unmatched && matches!(self.join_type, JoinType::Anti) {
                continue;
            }
            let probe_value = residual.as_ref().map(|(probe, ..)| probe.at(row));
            while current != usize::MAX {
                if let Some(matched) = &self.matched_right
                    && !matched[current].load(Ordering::Relaxed)
                {
                    matched[current].store(true, Ordering::Relaxed);
                }
                if let (Some(mut a), Some((_, build, op, reverse))) = (probe_value, &residual) {
                    let (b, r) = self.all_right_rows[current];
                    let mut b = build[b as usize].at(r as usize);
                    if *reverse {
                        std::mem::swap(&mut a, &mut b);
                    }
                    use coordinator_types::ComparisonOp::*;
                    let keep = match op {
                        Equals => a == b,
                        NotEquals => a != b,
                        Less => a < b,
                        Greater => a > b,
                        LessOrEquals => a <= b,
                        GreaterOrEquals => a >= b,
                    };
                    if !keep {
                        current = self.next_rows[current];
                        continue;
                    }
                }
                left_rows.push(row as u32);
                right_rows.push(Some(self.all_right_rows[current]));
                current = if matches!(self.join_type, JoinType::Semi) {
                    usize::MAX
                } else {
                    self.next_rows[current]
                };
                if left_rows.len() == 65_536 {
                    if !self.emit(&sender, &left, &left_rows, &right_rows)? {
                        return Ok(());
                    }
                    left_rows.clear();
                    right_rows.clear();
                    self.check()?;
                }
            }
            if unmatched
                && matches!(
                    self.join_type,
                    JoinType::Left | JoinType::Full | JoinType::Anti
                )
            {
                left_rows.push(row as u32);
                right_rows.push(None);
                if left_rows.len() == 65_536 {
                    if !self.emit(&sender, &left, &left_rows, &right_rows)? {
                        return Ok(());
                    }
                    left_rows.clear();
                    right_rows.clear();
                    self.check()?;
                }
            }
        }
        if !left_rows.is_empty() {
            self.emit(&sender, &left, &left_rows, &right_rows)?;
        }
        Ok(())
    }
}

impl BlockHashJoin<'_> {
    fn output_schema(&self) -> Option<Arc<BlockSchema>> {
        let left = self.left_template.as_ref()?;
        let right = self.right_schema.as_ref()?;
        let mut types = Vec::with_capacity(self.left_width + self.right_width);
        for register in 0..self.left_width {
            let ty = &left.schema().types()[register];
            types.push(if self.left_fill.is_empty() {
                ty.clone()
            } else {
                ty.make_nullable()
            });
        }
        for register in 0..self.right_width {
            let ty = &right.types()[register];
            types.push(if self.right_fill.is_empty() {
                ty.clone()
            } else {
                ty.make_nullable()
            });
        }
        if self.swap_output {
            let mut original = types[self.left_width..].to_vec();
            original.extend_from_slice(&types[..self.left_width]);
            types = original;
        }
        Some(Arc::new(BlockSchema::new(types)))
    }
}

impl BlockCursor for BlockHashJoin<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        self.output_schema()
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if self.done {
            if matches!(self.join_type, JoinType::Right | JoinType::Full) {
                return self.right_unmatched(rt);
            }
            return Ok(None);
        }
        if !self.built {
            self.build(rt)?;
        }
        if self.parallel_probe.is_some() {
            if let Some(block) = self.next_parallel(rt)? {
                return Ok(Some(block));
            }
            if matches!(self.join_type, JoinType::Right | JoinType::Full)
                && !self.right_unmatched_done
            {
                return self.right_unmatched(rt);
            }
            return Ok(None);
        }
        let capacity = if self.residual.is_some() { 0 } else { 65_536 };
        let mut left_rows = Vec::with_capacity(capacity);
        let mut right_rows = Vec::with_capacity(capacity);
        loop {
            if self.probe.is_none() {
                let next = match self.prefetched_probe.take() {
                    Some(block) => Some(block),
                    None => self.left.next_block(rt)?,
                };
                let Some(block) = next else {
                    self.done = true;
                    if matches!(self.join_type, JoinType::Right | JoinType::Full)
                        && !self.right_unmatched_done
                    {
                        return self.right_unmatched(rt);
                    }
                    return Ok(None);
                };
                if self.left_template.is_none() {
                    self.left_template = Some(block.slice(0..0)?);
                }
                self.sample_packed_filter(&block, rt)?;
                let keys = if self.direct.is_none() {
                    eval_join_columns(rt, self.env, self.left_keys, self.key_types, &block)?
                } else {
                    Vec::new()
                };
                self.probe = Some(BlockProbe {
                    block,
                    keys,
                    next_row: 0,
                    next_match: usize::MAX,
                });
            }
            if let Some(predicate) = self.residual {
                rt.check_deadline()?;
                if let Some(block) = self.residual_batch(predicate, rt)? {
                    return Ok(Some(block));
                }
                continue;
            }
            let probe = self.probe.as_mut().expect("probe initialized");
            if probe.next_match == usize::MAX && probe.next_row >= probe.block.rows() {
                self.probe = None;
                continue;
            }
            if probe.next_match == usize::MAX {
                let row = probe.next_row;
                if row.is_multiple_of(256) {
                    rt.check_deadline()?;
                }
                probe.next_row += 1;
                probe.next_match = if let Some((left_register, _)) = self.direct {
                    match integer_value(probe.block.column(left_register)?, row)? {
                        Some(key)
                            if self
                                .runtime_range
                                .is_none_or(|(min, max)| key >= min && key <= max) =>
                        {
                            self.direct_table.first(key)
                        }
                        _ => usize::MAX,
                    }
                } else if let Some(table) = &self.packed_table {
                    table.probe(
                        probe.keys.iter(),
                        row,
                        &mut self.packed_key,
                        self.packed_filter,
                    )?
                } else if block_join_key(&probe.keys, row, self.key_collations, &mut self.probe_key)
                {
                    self.table
                        .get(self.probe_key.as_slice())
                        .map_or(usize::MAX, |(first, _)| *first)
                } else {
                    usize::MAX
                };
                if probe.next_match == usize::MAX {
                    if matches!(
                        self.join_type,
                        JoinType::Left | JoinType::Full | JoinType::Anti
                    ) {
                        left_rows.push((probe.next_row - 1) as u32);
                        right_rows.push(None);
                        if left_rows.len() == 65_536 || probe.next_row >= probe.block.rows() {
                            let left = probe.block.clone();
                            return self.output(&left, &left_rows, &right_rows).map(Some);
                        }
                    }
                    if !left_rows.is_empty() && probe.next_row >= probe.block.rows() {
                        let left = probe.block.clone();
                        return self.output(&left, &left_rows, &right_rows).map(Some);
                    }
                    continue;
                }
            }
            if matches!(self.join_type, JoinType::Anti) {
                probe.next_match = usize::MAX;
                if !left_rows.is_empty() && probe.next_row >= probe.block.rows() {
                    let left = probe.block.clone();
                    return self.output(&left, &left_rows, &right_rows).map(Some);
                }
                continue;
            }
            while probe.next_match != usize::MAX && left_rows.len() < 65_536 {
                left_rows.push((probe.next_row - 1) as u32);
                let right_index = probe.next_match;
                right_rows.push(Some(self.all_right_rows[right_index]));
                self.matched_right[right_index] = true;
                probe.next_match = if matches!(self.join_type, JoinType::Semi) {
                    usize::MAX
                } else {
                    self.next_rows[right_index]
                };
            }
            if left_rows.len() == 65_536
                || (probe.next_row >= probe.block.rows() && probe.next_match == usize::MAX)
            {
                let left = probe.block.clone();
                return self.output(&left, &left_rows, &right_rows).map(Some);
            }
        }
    }
}

impl Drop for BlockHashJoin<'_> {
    fn drop(&mut self) {
        if !self.tasks.is_empty() {
            self.cancel_tasks();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::block_join;
    use super::*;
    use coordinator_catalog::CatalogSnapshot;
    use coordinator_plan::Plan;
    use coordinator_storage::StorageSet;
    use coordinator_types::DatabaseId;

    struct OneShotEmptyLeft {
        schema: Arc<BlockSchema>,
        eof_returned: bool,
    }

    impl BlockCursor for OneShotEmptyLeft {
        fn schema(&self) -> Option<Arc<BlockSchema>> {
            Some(Arc::clone(&self.schema))
        }

        fn next_block(&mut self, _rt: &mut Runtime) -> Result<Option<Block>> {
            assert!(
                !self.eof_returned,
                "BlockHashJoin must not re-poll left after EOF while draining unmatched right rows"
            );
            self.eof_returned = true;
            Ok(None)
        }
    }

    struct MultiBatchRight {
        schema: Arc<BlockSchema>,
        remaining: usize,
    }

    impl BlockCursor for MultiBatchRight {
        fn schema(&self) -> Option<Arc<BlockSchema>> {
            Some(Arc::clone(&self.schema))
        }

        fn next_block(&mut self, _rt: &mut Runtime) -> Result<Option<Block>> {
            if self.remaining == 0 {
                return Ok(None);
            }
            let count = self.remaining.min(4096);
            self.remaining -= count;
            let mut col = ColumnBuffer::new(&DataType::Int64);
            for i in 0..count {
                col.push(Value::Int64(i as i64))?;
            }
            Ok(Some(Block::new(
                Arc::clone(&self.schema),
                vec![Some(Column::new(Arc::new(col)))],
                count,
            )?))
        }
    }

    fn test_plan() -> Plan {
        Plan {
            root: PlanNode::SingleRow,
            result_columns: Vec::new(),
            result_types: Vec::new(),
            ctes: Vec::new(),
            subqueries: Vec::new(),
            mutates: false,
            generated: Vec::new(),
            triggers: Vec::new(),
        }
    }

    #[test]
    fn outer_and_anti_block_join_decline_schemaless_children() {
        let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![]);
        let session = coordinator_storage::StorageSession::new(
            Arc::new(coordinator_storage::EngineRegistry::new()),
            Arc::new(coordinator_files::MemFiles::new()),
        );
        let plan = test_plan();
        let env = Env::new(&catalog, StorageSet { session: &session }.view(), &plan);
        let with_schema = PlanNode::Project {
            input: Box::new(PlanNode::SingleRow),
            exprs: vec![EvalExpr::Literal(Value::Int64(1))],
            types: vec![DataType::Int64],
        };
        let schemaless = PlanNode::RecursiveScan { column_count: 1 };

        for join_type in [
            JoinType::Left,
            JoinType::Right,
            JoinType::Full,
            JoinType::Anti,
        ] {
            for (left, right) in [
                (schemaless.clone(), with_schema.clone()),
                (with_schema.clone(), schemaless.clone()),
            ] {
                let join = Join {
                    join_type: join_type.clone(),
                    left: Box::new(left),
                    right: Box::new(right),
                    on: None,
                    strategy: JoinStrategy::Hash {
                        left_keys: vec![EvalExpr::Column(0)],
                        right_keys: vec![EvalExpr::Column(0)],
                        key_types: vec![DataType::Int64],
                        key_collations: vec![Collation::Binary],
                    },
                    left_width: 1,
                    right_width: 1,
                    left_fill: vec![Value::Null],
                    right_fill: vec![Value::Null],
                    runtime_filters: Vec::new(),
                };
                assert!(
                    block_join(&join, env).expect("build ok").is_none(),
                    "{join_type:?} must fall back when a child has no upfront schema"
                );
            }
        }
    }

    #[test]
    fn serial_right_join_does_not_repoll_left_after_eof() {
        let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![]);
        let session = coordinator_storage::StorageSession::new(
            Arc::new(coordinator_storage::EngineRegistry::new()),
            Arc::new(coordinator_files::MemFiles::new()),
        );
        let plan = test_plan();
        let env = Env::new(&catalog, StorageSet { session: &session }.view(), &plan);
        let schema = Arc::new(BlockSchema::new(vec![DataType::Int64]));
        let left_keys = [EvalExpr::Column(0)];
        let right_keys = [EvalExpr::Column(0)];
        let key_types = [DataType::Int64];
        let key_collations = [Collation::Binary];
        let left_fill = [Value::Null];
        let right_fill: [Value; 0] = [];
        let mut cursor = BlockHashJoin {
            env,
            left: Box::new(OneShotEmptyLeft {
                schema: Arc::clone(&schema),
                eof_returned: false,
            }),
            right: Some(Box::new(MultiBatchRight {
                schema: Arc::clone(&schema),
                remaining: 9000,
            })),
            left_keys: &left_keys,
            right_keys: &right_keys,
            key_types: &key_types,
            key_collations: &key_collations,
            join_type: JoinType::Right,
            left_fill: &left_fill,
            right_fill: &right_fill,
            left_width: 1,
            right_width: 1,
            direct: Some((0, 0)),
            required: None,
            residual: None,
            residual_columns: None,
            residual_matched: false,
            swap_output: false,
            build_rows: None,
            direct_table: IntegerIndex::default(),
            parallel_probe: None,
            parallel_input: false,
            probe_breaker: false,
            prefetched_probe: None,
            runtime_range: None,
            right_blocks: Vec::new(),
            right_schema: Some(Arc::clone(&schema)),
            left_template: Some(Block::new(Arc::clone(&schema), vec![None], 0).unwrap()),
            all_right_rows: Vec::new(),
            matched_right: Vec::new(),
            right_unmatched_done: false,
            unmatched_position: 0,
            table: JoinIndex::default(),
            packed_table: None,
            packed_key: Vec::new(),
            packed_sampled: 0,
            packed_sample_blocks: 0,
            packed_rejected: 0,
            packed_filter: false,
            next_rows: Vec::new(),
            probe_key: Vec::new(),
            probe: None,
            tasks: VecDeque::new(),
            cancel: Arc::new(AtomicBool::new(false)),
            built: false,
            done: false,
            held: None,
            runtime_filters: &[],
        };
        let mut rt = Runtime::new();
        let mut settings = rt.query_settings().clone();
        settings.max_workers = 1;
        rt.set_query_settings(settings);
        let mut total = 0;
        while let Some(block) = cursor.next_block(&mut rt).expect("next_block ok") {
            total += block.rows();
        }
        assert_eq!(total, 9000);
    }
}
