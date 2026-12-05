/*! Combine exact integer sums and counts without expanding duplicate matches. */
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

pub(super) fn build<'a>(
    a: &'a coordinator_plan::Aggregate,
    join: &'a Join,
    env: Env<'a>,
) -> Result<Option<Box<dyn BlockCursor + 'a>>> {
    if !matches!(join.join_type, JoinType::Inner)
        || join.on.is_some()
        || !a.group_by.is_empty()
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
        if call.distinct || call.filter.is_some() || !call.params.is_empty() {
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
        totals,
        schema,
        done: false,
    })))
}

struct JoinTotals<'a> {
    left: Side<'a>,
    right: Side<'a>,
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
        let mut groups = HashMap::<Box<[u8]>, HashMap<u64, Group>>::new();
        let mut held = Reservation::batched(rt.memory());
        while let Some(block) = self.right.input.next_block(rt)? {
            rt.check_deadline()?;
            let text = block.column(self.right.text)?;
            let nums = block.column(self.right.number)?;
            let value = self.right.value.map(|r| block.column(r)).transpose()?;
            let nullable = text.data_type().holds_null() || nums.data_type().holds_null();
            for row in 0..block.rows() {
                if nullable && (text.is_null(row) || nums.is_null(row)) {
                    continue;
                }
                let Some(label) = text.as_bytes(row) else {
                    continue;
                };
                let Some(num) = nums.as_u64(row) else {
                    continue;
                };
                let group = if let Some(group) = groups.get_mut(label) {
                    group
                } else {
                    held.grow(
                        (label.len() + size_of::<(Box<[u8]>, HashMap<u64, Group>)>() + 1) as u64,
                    )?;
                    groups.entry(label.into()).or_default()
                };
                let slot = match group.entry(num) {
                    Entry::Occupied(slot) => slot.into_mut(),
                    Entry::Vacant(slot) => {
                        held.grow((size_of::<(u64, Group)>() + 1) as u64)?;
                        slot.insert(Group::default())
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
        let (mut count, mut left, mut right) = (0u64, 0u64, 0u64);
        while let Some(block) = self.left.input.next_block(rt)? {
            rt.check_deadline()?;
            let text = block.column(self.left.text)?;
            let nums = block.column(self.left.number)?;
            let value = self.left.value.map(|r| block.column(r)).transpose()?;
            let labels = text.map_string_cycles(|_, label| Ok(groups.get(label)))?;
            let scratch = labels.as_ref().map_or(0, |v| {
                (v.capacity() * size_of::<Option<&HashMap<u64, Group>>>()) as u64
            });
            held.grow(scratch)?;
            let nullable = text.data_type().holds_null() || nums.data_type().holds_null();
            for row in 0..block.rows() {
                if nullable && (text.is_null(row) || nums.is_null(row)) {
                    continue;
                }
                let group = match &labels {
                    Some(labels) => labels[row],
                    None => text.as_bytes(row).and_then(|b| groups.get(b)),
                };
                let Some(slot) = group.and_then(|g| nums.as_u64(row).and_then(|n| g.get(&n)))
                else {
                    continue;
                };
                count = count.wrapping_add(slot.count);
                if let Some(v) = value {
                    left = left.wrapping_add(
                        v.as_u64(row)
                            .expect("unsigned sum input")
                            .wrapping_mul(slot.count),
                    );
                }
                right = right.wrapping_add(slot.sum);
            }
            held.shrink(scratch);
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
