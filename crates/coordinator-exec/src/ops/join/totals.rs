/*!
 * Combine exact integer sums and counts across composite `(String, UInt64)` inner joins
 * without expanding duplicate matches, probing the left input in parallel across scan workers.
 */
use super::runtime_filter::JoinRuntimeFilters;
use super::*;

#[derive(Clone, Copy)]
enum Total {
    Count,
    Left,
    Right,
}

#[derive(Clone, Copy, Default)]
struct Group {
    count: u64,
    sum: u64,
}

struct Side<'a> {
    input: Box<dyn BlockCursor + 'a>,
    text: usize,
    number: usize,
    value: Option<usize>,
}

struct TotalsTable {
    short_labels: HashMap<u128, u32>,
    long_labels: HashMap<Box<[u8]>, u32>,
    /** Packed `(label_id << 48) | num` table when `labels < 65536` and `num < 2^48`. */
    packed: HashMap<u64, Group>,
    /** Fallback `(label_id, num)` table for wider label or integer ranges. */
    wide: HashMap<(u32, u64), Group>,
    use_packed: bool,
    left_text: usize,
    left_number: usize,
    left_value: Option<usize>,
}

impl TotalsTable {
    #[inline]
    fn lookup_label(&self, bytes: &[u8]) -> u32 {
        if let Some(k) = direct_short_string_key(bytes) {
            self.short_labels.get(&k).copied().unwrap_or(u32::MAX)
        } else {
            self.long_labels.get(bytes).copied().unwrap_or(u32::MAX)
        }
    }

    #[inline]
    fn lookup_group(&self, label_id: u32, num: u64) -> Option<Group> {
        if self.use_packed {
            if num >= (1u64 << 48) {
                return None;
            }
            self.packed
                .get(&((u64::from(label_id) << 48) | num))
                .copied()
        } else {
            self.wide.get(&(label_id, num)).copied()
        }
    }
}

pub(super) fn build<'a>(
    a: &'a coordinator_plan::Aggregate,
    join: &'a Join,
    env: Env<'a>,
) -> Result<Option<Box<dyn BlockCursor + 'a>>> {
    if a.phase != coordinator_plan::AggregatePhase::Single
        || !matches!(join.join_type, JoinType::Inner)
        || join.on.is_some()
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
    } = &join.strategy
    else {
        return Ok(None);
    };
    let text = match key_types.as_slice() {
        [DataType::String, DataType::UInt64] => 0,
        [DataType::UInt64, DataType::String] => 1,
        _ => return Ok(None),
    };
    if key_collations.iter().any(|&c| c != Collation::Binary) {
        return Ok(None);
    }
    let (EvalExpr::Column(lt), EvalExpr::Column(ln), EvalExpr::Column(rt), EvalExpr::Column(rn)) = (
        &left_keys[text],
        &left_keys[1 - text],
        &right_keys[text],
        &right_keys[1 - text],
    ) else {
        return Ok(None);
    };
    let mut left_value = None;
    let mut right_value = None;
    let mut totals = Vec::new();
    for call in &a.aggregates {
        if call.distinct
            || call.filter.is_some()
            || !call.params.is_empty()
            || !call.order_by.is_empty()
        {
            return Ok(None);
        }
        if call.func.is_row_count() && call.args.is_empty() {
            totals.push(Total::Count);
            continue;
        }
        let [EvalExpr::Column(r)] = call.args.as_slice() else {
            return Ok(None);
        };
        if !call.bound.kernel.is_unsigned_sum()
            || call.arg_types != [DataType::UInt64]
            || call.bound.return_type != DataType::UInt64
        {
            return Ok(None);
        }
        let (slot, index, source) = if *r < join.left_width {
            (&mut left_value, *r, Total::Left)
        } else {
            (&mut right_value, *r - join.left_width, Total::Right)
        };
        if slot.replace(index).is_some_and(|old| old != index) {
            return Ok(None);
        }
        totals.push(source);
    }
    let Some(left) = super::super::block::build(&join.left, env, &[])? else {
        return Ok(None);
    };
    let Some(right) = super::super::block::build(&join.right, env, &[])? else {
        return Ok(None);
    };
    let schema = Arc::new(BlockSchema::new(vec![DataType::UInt64; totals.len()]));
    Ok(Some(Box::new(JoinTotals {
        left_node: &join.left,
        env,
        left: Side {
            input: left,
            text: *lt,
            number: *ln,
            value: left_value,
        },
        right: Side {
            input: right,
            text: *rt,
            number: *rn,
            value: right_value,
        },
        text_key_index: text,
        runtime_filters: &join.runtime_filters,
        totals,
        schema,
        done: false,
    })))
}

fn probe_totals_block(
    table: &TotalsTable,
    block: &Block,
    state: &mut (u64, u64, u64),
) -> Result<()> {
    let n = block.rows();
    if n == 0 {
        return Ok(());
    }
    let text = block.column(table.left_text)?;
    let nums = block.column(table.left_number)?;
    let value = table.left_value.map(|r| block.column(r)).transpose()?;
    let labels = text.map_string_cycles(|_, label| Ok(table.lookup_label(label)))?;
    let text_nullable = text.data_type().holds_null();
    let num_native = nums.buffer().and_then(|(b, s)| {
        let v = b.view();
        match v.values {
            ColumnView::UInt64(vals) if v.nulls.is_none() => Some((vals, s)),
            _ => None,
        }
    });
    let val_native = value.and_then(|col| {
        let (b, s) = col.buffer()?;
        let v = b.view();
        match v.values {
            ColumnView::UInt64(vals) if v.nulls.is_none() => Some((vals, s)),
            _ => None,
        }
    });
    let (mut count, mut left, mut right) = *state;
    if let (Some(labels), Some((num_vals, num_sel))) = (&labels, num_native)
        && let Some(num_contig) = num_sel.contiguous(num_vals)
    {
        if let Some((v_vals, v_sel)) = val_native
            && let Some(v_contig) = v_sel.contiguous(v_vals)
        {
            if table.use_packed {
                for row in 0..n {
                    let lid = labels[row];
                    if lid == u32::MAX {
                        continue;
                    }
                    let num = num_contig[row];
                    if num >= (1u64 << 48) {
                        continue;
                    }
                    if let Some(&slot) = table.packed.get(&((u64::from(lid) << 48) | num)) {
                        count = count.wrapping_add(slot.count);
                        left = left.wrapping_add(v_contig[row].wrapping_mul(slot.count));
                        right = right.wrapping_add(slot.sum);
                    }
                }
                *state = (count, left, right);
                return Ok(());
            }
        } else if value.is_none() && table.use_packed {
            for row in 0..n {
                let lid = labels[row];
                if lid == u32::MAX {
                    continue;
                }
                let num = num_contig[row];
                if num >= (1u64 << 48) {
                    continue;
                }
                if let Some(&slot) = table.packed.get(&((u64::from(lid) << 48) | num)) {
                    count = count.wrapping_add(slot.count);
                    right = right.wrapping_add(slot.sum);
                }
            }
            *state = (count, left, right);
            return Ok(());
        }
    }
    let read_text = labels.is_none().then(|| text.string_reader());
    for row in 0..n {
        let lid = if let Some(ids) = &labels {
            ids[row]
        } else {
            if text_nullable && text.is_null(row) {
                continue;
            }
            let Some(read) = read_text.as_ref() else {
                continue;
            };
            let Some(bytes) = read(row) else {
                continue;
            };
            table.lookup_label(bytes)
        };
        if lid == u32::MAX {
            continue;
        }
        let num = match num_native {
            Some((vals, sel)) => vals[sel.source_row(row)],
            None => {
                if nums.is_null(row) {
                    continue;
                }
                let Some(n) = nums.as_u64(row) else {
                    continue;
                };
                n
            }
        };
        let Some(slot) = table.lookup_group(lid, num) else {
            continue;
        };
        count = count.wrapping_add(slot.count);
        if let Some(v) = value {
            let lv = match val_native {
                Some((vals, sel)) => vals[sel.source_row(row)],
                None => v.as_u64(row).expect("unsigned sum input"),
            };
            left = left.wrapping_add(lv.wrapping_mul(slot.count));
        }
        right = right.wrapping_add(slot.sum);
    }
    *state = (count, left, right);
    Ok(())
}

struct JoinTotals<'a> {
    left_node: &'a PlanNode,
    env: Env<'a>,
    left: Side<'a>,
    right: Side<'a>,
    text_key_index: usize,
    runtime_filters: &'a [coordinator_plan::RuntimeFilterProducer],
    totals: Vec<Total>,
    schema: Arc<BlockSchema>,
    done: bool,
}

impl BlockCursor for JoinTotals<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(self.schema.clone())
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        if self.done {
            return Ok(None);
        }
        self.done = true;
        let mut short_labels: HashMap<u128, u32> = HashMap::new();
        let mut long_labels: HashMap<Box<[u8]>, u32> = HashMap::new();
        let mut next_label: u32 = 0;
        let mut raw_groups: HashMap<(u32, u64), Group> = HashMap::new();
        let mut max_num: u64 = 0;
        let mut held = Reservation::batched(rt.memory());
        let mut rf_builders = JoinRuntimeFilters::start(self.runtime_filters, rt, false, None);

        while let Some(block) = self.right.input.next_block(rt)? {
            rt.check_deadline()?;
            let text = block.column(self.right.text)?;
            let nums = block.column(self.right.number)?;
            if rf_builders.is_active() {
                rf_builders.insert_single_column(self.text_key_index, text, false);
                rf_builders.insert_single_column(1 - self.text_key_index, nums, false);
            }
            let value = self.right.value.map(|r| block.column(r)).transpose()?;
            let read_text = text.string_reader();
            let nullable = text.data_type().holds_null() || nums.data_type().holds_null();
            for row in 0..block.rows() {
                if nullable && (text.is_null(row) || nums.is_null(row)) {
                    continue;
                }
                let Some(label) = read_text(row) else {
                    continue;
                };
                let Some(num) = nums.as_u64(row) else {
                    continue;
                };
                let lid = if let Some(k) = direct_short_string_key(label) {
                    if let Some(&id) = short_labels.get(&k) {
                        id
                    } else {
                        let id = next_label;
                        next_label += 1;
                        held.grow((size_of::<(u128, u32)>() + 1) as u64)?;
                        short_labels.insert(k, id);
                        id
                    }
                } else if let Some(&id) = long_labels.get(label) {
                    id
                } else {
                    let id = next_label;
                    next_label += 1;
                    held.grow((label.len() + size_of::<(Box<[u8]>, u32)>() + 1) as u64)?;
                    long_labels.insert(Box::from(label), id);
                    id
                };
                max_num = max_num.max(num);
                let slot = match raw_groups.entry((lid, num)) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => {
                        held.grow((size_of::<((u32, u64), Group)>() + 1) as u64)?;
                        entry.insert(Group::default())
                    }
                };
                slot.count += 1;
                if let Some(v) = value {
                    slot.sum = slot
                        .sum
                        .wrapping_add(v.as_u64(row).expect("unsigned sum input"));
                }
            }
        }

        let use_packed = next_label <= u16::MAX as u32 && max_num < (1u64 << 48);
        let (packed, wide) = if use_packed {
            let mut map = HashMap::with_capacity(raw_groups.len());
            for ((lid, num), group) in raw_groups {
                map.insert((u64::from(lid) << 48) | num, group);
            }
            (map, HashMap::new())
        } else {
            (HashMap::new(), raw_groups)
        };
        let table = Arc::new(TotalsTable {
            short_labels,
            long_labels,
            packed,
            wide,
            use_packed,
            left_text: self.left.text,
            left_number: self.left.number,
            left_value: self.left.value,
        });
        rf_builders.publish();

        let (mut count, mut left, mut right) = (0u64, 0u64, 0u64);
        if let Some(states) = super::super::parallel::run_scan_workers(
            self.left_node,
            self.env,
            rt,
            || Ok((0u64, 0u64, 0u64)),
            {
                let table = Arc::clone(&table);
                move |state, block, _, _| probe_totals_block(&table, &block, state)
            },
        )? {
            for (c, l, r) in states {
                count = count.wrapping_add(c);
                left = left.wrapping_add(l);
                right = right.wrapping_add(r);
            }
        } else {
            let mut state = (0u64, 0u64, 0u64);
            while let Some(block) = self.left.input.next_block(rt)? {
                rt.check_deadline()?;
                probe_totals_block(&table, &block, &mut state)?;
            }
            (count, left, right) = state;
        }

        let columns = self
            .totals
            .iter()
            .map(|total| {
                let value = match total {
                    Total::Count => count,
                    Total::Left => left,
                    Total::Right => right,
                };
                Some(Column::constant(DataType::UInt64, Value::UInt64(value), 1))
            })
            .collect();
        Block::new(self.schema.clone(), columns, 1).map(Some)
    }
}
