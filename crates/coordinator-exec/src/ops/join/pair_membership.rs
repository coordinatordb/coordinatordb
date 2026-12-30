/*!
 * Parallel bitset `SEMI`/`ANTI` join aggregation over distinct `(Unsigned, String)` pairs.
 *
 * Computes `SELECT [text_col,] count() FROM (SELECT DISTINCT id, label FROM ...) LEFT SEMI/ANTI
 * JOIN (...) ON id = id AND label = label [GROUP BY text_col]` by materializing both sides into
 * compact [`TextIntRowSet`] bitmasks in parallel via `run_scan_workers` and evaluating the set
 * intersection/difference directly in bitmask space without hashing or emitting joined blocks.
 */
use super::*;
use crate::runtime::TextIntRowSet;

struct PairSide<'a> {
    node: &'a PlanNode,
    cursor: Option<Box<dyn BlockCursor + 'a>>,
    int_col: usize,
    text_col: usize,
}

pub(super) fn build<'a>(
    a: &'a coordinator_plan::Aggregate,
    join: &'a Join,
    env: Env<'a>,
) -> Result<Option<Box<dyn BlockCursor + 'a>>> {
    if !matches!(join.join_type, JoinType::Semi | JoinType::Anti)
        || join.on.is_some()
        || !a.grouping_sets.is_empty()
        || a.having.is_some()
        || a.phase != coordinator_plan::AggregatePhase::Single
    {
        return Ok(None);
    }
    let [call] = a.aggregates.as_slice() else {
        return Ok(None);
    };
    if !call.func.is_row_count()
        || !call.args.is_empty()
        || call.distinct
        || call.filter.is_some()
        || !call.order_by.is_empty()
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
    if key_types.len() != 2 || key_collations.as_slice() != [Collation::Binary, Collation::Binary] {
        return Ok(None);
    }
    let is_unsigned = |ty: &DataType| {
        matches!(
            ty,
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        )
    };
    let (int_idx, text_idx) = if is_unsigned(&key_types[0]) && key_types[1] == DataType::String {
        (0, 1)
    } else if key_types[0] == DataType::String && is_unsigned(&key_types[1]) {
        (1, 0)
    } else {
        return Ok(None);
    };
    let (
        EvalExpr::Column(left_int),
        EvalExpr::Column(left_text),
        EvalExpr::Column(right_int),
        EvalExpr::Column(right_text),
    ) = (
        &left_keys[int_idx],
        &left_keys[text_idx],
        &right_keys[int_idx],
        &right_keys[text_idx],
    )
    else {
        return Ok(None);
    };

    // Grouping must either be empty (`count()`) or solely the left text key column.
    let group_by_text = match a.group_by.as_slice() {
        [] => false,
        [EvalExpr::Column(c)]
            if *c == *left_text
                && a.group_types == [DataType::String]
                && a.group_collations == [Collation::Binary] =>
        {
            true
        }
        _ => return Ok(None),
    };

    // Unwrap `Distinct` on the left side: distinct `(left_int, left_text)` pairs are exact
    // when `Distinct` deduplicates only those two columns (and no extra non-key columns).
    let left_inner = match join.left.as_ref() {
        PlanNode::Parallel { input } => input.as_ref(),
        node => node,
    };
    let PlanNode::Distinct {
        input: distinct_input,
        column_types,
        column_collations,
    } = left_inner
    else {
        return Ok(None);
    };
    if column_types.len() != 2
        || column_collations != &[Collation::Binary, Collation::Binary]
        || (*left_int).max(*left_text) >= 2
        || left_int == left_text
        // `TextIntRowSet::insert_block` skips NULL keys; in a LEFT ANTI JOIN, left rows
        // with NULL join keys never match the right side and must be preserved.
        || (matches!(join.join_type, JoinType::Anti)
            && (column_types[*left_int].holds_null() || column_types[*left_text].holds_null()))
    {
        return Ok(None);
    }
    // `TextIntRowSet::insert_block` skips rows with a NULL key component. That is sound for
    // `SEMI` (a NULL key can never match the right side), but for `ANTI` unmatched NULL-keyed
    // left rows must survive and be counted.
    if matches!(join.join_type, JoinType::Anti)
        && (column_types[*left_int].holds_null() || column_types[*left_text].holds_null())
    {
        return Ok(None);
    }

    let right_inner = match join.right.as_ref() {
        PlanNode::Parallel { input } => input.as_ref(),
        node => node,
    };
    // Optional `Distinct` on the right side is a no-op for SEMI/ANTI membership.
    let right_scan_node = match right_inner {
        PlanNode::Distinct { input, .. } => input.as_ref(),
        node => node,
    };

    let Some(left_cursor) = super::super::block::build(distinct_input, env, &[])? else {
        return Ok(None);
    };
    let Some(right_cursor) = super::super::block::build(right_scan_node, env, &[])? else {
        return Ok(None);
    };

    let schema = Arc::new(BlockSchema::new(if group_by_text {
        vec![DataType::String, call.bound.return_type.clone()]
    } else {
        vec![call.bound.return_type.clone()]
    }));
    Ok(Some(Box::new(PairMembershipAggregate {
        left: PairSide {
            node: distinct_input,
            cursor: Some(left_cursor),
            int_col: *left_int,
            text_col: *left_text,
        },
        right: PairSide {
            node: right_scan_node,
            cursor: Some(right_cursor),
            int_col: *right_int,
            text_col: *right_text,
        },
        env,
        anti: matches!(join.join_type, JoinType::Anti),
        group_by_text,
        schema,
        done: false,
    })))
}

fn build_side_set(
    side: &mut PairSide<'_>,
    env: Env<'_>,
    rt: &mut Runtime,
    held: &mut Reservation,
) -> Result<TextIntRowSet> {
    let int_col = side.int_col;
    let text_col = side.text_col;
    let memory = rt.memory().clone();
    if let Some(partials) = super::super::parallel::run_scan_workers(
        side.node,
        env,
        rt,
        move || Ok((TextIntRowSet::default(), Reservation::batched(&memory))),
        move |(set, local_held), block, _, _| {
            if block.rows() == 0 {
                return Ok(());
            }
            let nums = block.column(int_col)?;
            let strs = block.column(text_col)?;
            set.insert_block(strs, nums, local_held)
        },
    )? {
        let mut iter = partials.into_iter();
        let Some((mut merged, _merged_held)) = iter.next() else {
            return Ok(TextIntRowSet::default());
        };
        for (other, _other_held) in iter {
            rt.check_deadline()?;
            merged.merge_from(other, held)?;
        }
        return Ok(merged);
    }

    let mut cursor = side.cursor.take().expect("pair membership cursor present");
    let mut set = TextIntRowSet::default();
    while let Some(block) = cursor.next_block(rt)? {
        rt.check_deadline()?;
        if block.rows() == 0 {
            continue;
        }
        let nums = block.column(int_col)?;
        let strs = block.column(text_col)?;
        set.insert_block(strs, nums, held)?;
    }
    Ok(set)
}

struct PairMembershipAggregate<'a> {
    left: PairSide<'a>,
    right: PairSide<'a>,
    env: Env<'a>,
    anti: bool,
    group_by_text: bool,
    schema: Arc<BlockSchema>,
    done: bool,
}

impl BlockCursor for PairMembershipAggregate<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.schema))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        if self.done {
            return Ok(None);
        }
        self.done = true;
        let mut held = Reservation::batched(rt.memory());
        let right_set = build_side_set(&mut self.right, self.env, rt, &mut held)?;
        let left_set = build_side_set(&mut self.left, self.env, rt, &mut held)?;
        if self.group_by_text {
            let rows = left_set.count_set_op_by_label(&right_set, self.anti);
            if rows.is_empty() {
                return Ok(None);
            }
            let mut labels = ColumnBuffer::new(&DataType::String);
            labels.reserve(rows.len());
            let mut counts = Vec::with_capacity(rows.len());
            for (label, count) in rows {
                labels.push_bytes(&label)?;
                counts.push(count);
            }
            let n = counts.len();
            let columns = vec![
                Some(Column::new(Arc::new(labels))),
                Some(Column::new(Arc::new(ColumnBuffer::from_u64(counts)))),
            ];
            Block::new(Arc::clone(&self.schema), columns, n).map(Some)
        } else {
            let total = left_set.count_set_op(&right_set, self.anti);
            let columns = vec![Some(Column::constant(
                DataType::UInt64,
                Value::UInt64(total),
                1,
            ))];
            Block::new(Arc::clone(&self.schema), columns, 1).map(Some)
        }
    }
}
