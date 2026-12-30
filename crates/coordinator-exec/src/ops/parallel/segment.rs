/*! Parallel pipeline segment decomposition, expression rewriting, and block execution. */

use std::collections::HashSet;
use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema};
use coordinator_expr::{EvalExpr, SortKey, SubqueryId, eval_block, scalar_subquery_refs};
use coordinator_plan::{Aggregate, PlanNode};
use coordinator_types::{Collation, DataType, Result, Value};

use crate::context::PreparedSubquery;

use super::ctx::WorkerCtx;

/** The part the threads run, owned so that they can hold it. */
#[derive(Clone)]
pub(super) struct Segment {
    /** The `Filter` and `Project` steps over the scan's rows, in the order they run. */
    pub(super) steps: Vec<Step>,
    /** What the threads do with each row out of the steps. */
    pub(super) top: Top,
}

/** One step of a [`Segment`]'s chain. */
#[derive(Clone)]
pub(super) enum Step {
    /** Keep the rows the predicate is true for. */
    Filter(EvalExpr),
    Expand(EvalExpr, DataType),
    /** Replace each row by these expressions over it. */
    Project {
        exprs: Vec<EvalExpr>,
        types: Vec<DataType>,
    },
    /** Each tuple has a distinct literal group key. Its fields can be projected
     * as one column batch without allocating a tuple for each expanded row. */
    TupleGroups {
        arms: Vec<Vec<EvalExpr>>,
        schema: Arc<BlockSchema>,
    },
    /** Order-insensitive expansion of a literal array (optionally wrapped in a
     * self-contained `array_filter`) whose only projected column is the expanded element.
     * Each arm streams in bounded chunks without copying into an interleaved buffer. */
    ArrayArms {
        arms: Vec<EvalExpr>,
        filter: Option<EvalExpr>,
        schema: Arc<BlockSchema>,
    },
}

/** The top of a [`Segment`]. */
#[derive(Clone)]
pub(super) enum Top {
    /** Hand the rows over in order. */
    Rows,
    /** Remove duplicates inside each morsel before the global ordered filter. */
    Distinct {
        types: Vec<DataType>,
        collations: Vec<Collation>,
    },
    Aggregate(Box<Aggregate>),
    /** Sort the rows by `keys`, keeping the first `retain` when a `LIMIT` bounds them. */
    Sort {
        keys: Vec<SortKey>,
        types: Vec<DataType>,
        retain: Option<usize>,
    },
}

impl Segment {
    pub(super) fn split(input: &PlanNode) -> Option<(Segment, &PlanNode)> {
        let (top, mut node) = match input {
            PlanNode::Aggregate(a)
                if a.phase == coordinator_plan::AggregatePhase::Single
                    && a.grouping_sets.is_empty() =>
            {
                let calls = Aggregate {
                    phase: coordinator_plan::AggregatePhase::Single,
                    key_limit: a.key_limit,
                    input: Box::new(PlanNode::SingleRow),
                    group_by: a.group_by.clone(),
                    group_types: a.group_types.clone(),
                    group_collations: a.group_collations.clone(),
                    grouping_sets: Vec::new(),
                    totals_set_id: None,
                    aggregates: a.aggregates.clone(),
                    having: None,
                };
                (Top::Aggregate(Box::new(calls)), &*a.input)
            }
            PlanNode::Sort {
                input,
                keys,
                limit,
                input_types,
            } => {
                let retain = limit
                    .as_ref()
                    .filter(|l| !l.with_ties)
                    .and_then(|l| usize::try_from(l.retain).ok());
                (
                    Top::Sort {
                        keys: keys.clone(),
                        types: input_types.clone(),
                        retain,
                    },
                    &**input,
                )
            }
            PlanNode::Distinct {
                input,
                column_types,
                column_collations,
            } => (
                Top::Distinct {
                    types: column_types.clone(),
                    collations: column_collations.clone(),
                },
                &**input,
            ),
            other => (Top::Rows, other),
        };
        let mut steps = Vec::new();
        loop {
            match node {
                PlanNode::Filter { input, predicate } => {
                    steps.push(Step::Filter(predicate.clone()));
                    node = input;
                }
                PlanNode::Expand {
                    input,
                    exprs,
                    array_types,
                    left,
                } if !left && exprs.len() == 1 => {
                    steps.push(Step::Expand(exprs[0].clone(), array_types[0].clone()));
                    node = input;
                }
                PlanNode::Project {
                    input,
                    exprs,
                    types,
                } if types.len() == exprs.len() => {
                    steps.push(Step::Project {
                        exprs: exprs.clone(),
                        types: types.clone(),
                    });
                    node = input;
                }
                PlanNode::SeqScan(_)
                | PlanNode::SortingKeyScan(_)
                | PlanNode::TableFunctionScan(_) => break,
                _ => return None,
            }
        }
        steps.reverse();
        let mut segment = Segment { steps, top };
        if segment.project_tuple_groups(node).is_none() {
            segment.project_array_arms(node);
        }
        Some((segment, node))
    }

    fn project_tuple_groups(&mut self, scan: &PlanNode) -> Option<()> {
        let Top::Aggregate(aggregate) = &mut self.top else {
            return None;
        };
        let width = match scan {
            PlanNode::SeqScan(scan) => scan.column_count,
            PlanNode::SortingKeyScan(scan) => scan.column_count,
            _ => return None,
        };
        // Handle both `[Expand, Project([Column(width)])]` and `[Expand]` when
        // `fold_project_into_aggregate` already folded the single-column projection
        // into the aggregate.
        let (items, tuple, tuple_reg) = match self.steps.as_slice() {
            [
                Step::Expand(EvalExpr::Array(items), DataType::Array(element)),
                Step::Project { exprs, .. },
            ] if matches!(exprs.as_slice(), [EvalExpr::Column(r)] if *r == width) => {
                let DataType::Tuple(tuple) = element.as_ref() else {
                    return None;
                };
                (items, tuple, 0usize)
            }
            [Step::Expand(EvalExpr::Array(items), DataType::Array(element))] => {
                let DataType::Tuple(tuple) = element.as_ref() else {
                    return None;
                };
                (items, tuple, width)
            }
            _ => return None,
        };
        if aggregate.key_limit.is_some()
            || !aggregate.grouping_sets.is_empty()
            || aggregate.group_collations.iter().any(|c| !c.is_binary())
            || aggregate
                .aggregates
                .iter()
                .any(|a| a.filter.is_some() || !a.order_by.is_empty())
        {
            return None;
        }
        let field = |expr: &EvalExpr| -> Option<usize> {
            let EvalExpr::Func { kernel, args, .. } = expr else {
                return None;
            };
            let [
                EvalExpr::Column(reg),
                EvalExpr::Literal(Value::UInt64(position)),
            ] = args.as_slice()
            else {
                return None;
            };
            if *reg != tuple_reg {
                return None;
            }
            let index = usize::try_from(*position).ok()?.checked_sub(1)?;
            (kernel.signature()?.0 == "tuple_element" && index < tuple.elements.len())
                .then_some(index)
        };
        let [key] = aggregate.group_by.as_slice() else {
            return None;
        };
        let key = field(key)?;
        if !matches!(
            tuple.elements[key],
            DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::String
        ) {
            return None;
        }
        #[derive(PartialEq, Eq, Hash)]
        enum ArmKey {
            U(u64),
            I(i64),
            S(Box<[u8]>),
        }
        fn const_literal(expr: &EvalExpr) -> Option<Value> {
            match expr {
                EvalExpr::Literal(v) => Some(v.clone()),
                EvalExpr::Cast { operand, caster } => caster.cast(const_literal(operand)?).ok(),
                EvalExpr::Unary { call, operand, .. } => call.apply(&const_literal(operand)?).ok(),
                _ => None,
            }
        }
        let mut labels = HashSet::new();
        let mut arms = Vec::with_capacity(items.len());
        for item in items {
            let (fields, src_elements) = match item {
                EvalExpr::Tuple(fields) => (fields, None),
                EvalExpr::Cast { operand, caster }
                    if matches!(caster.mode(), coordinator_types::CastMode::Cast) =>
                {
                    let EvalExpr::Tuple(fields) = operand.as_ref() else {
                        return None;
                    };
                    let DataType::Tuple(src_tuple) = caster.from_type() else {
                        return None;
                    };
                    if src_tuple.elements.len() != tuple.elements.len() {
                        return None;
                    }
                    (fields, Some(&src_tuple.elements))
                }
                _ => return None,
            };
            if fields.len() != tuple.elements.len() {
                return None;
            }
            let mut normalized = Vec::with_capacity(fields.len());
            for (idx, field_expr) in fields.iter().enumerate() {
                let target_ty = &tuple.elements[idx];
                let src_ty = src_elements.map(|els| &els[idx]);
                if let EvalExpr::Column(_) = field_expr {
                    if src_ty.is_some_and(|st| st != target_ty) {
                        return None;
                    }
                    normalized.push(field_expr.clone());
                } else {
                    let mut lit = const_literal(field_expr)?;
                    if let Some(st) = src_ty
                        && st != target_ty
                    {
                        let caster = coordinator_types::Caster::new(
                            st,
                            target_ty,
                            coordinator_types::CastMode::Cast,
                        )
                        .ok()?;
                        lit = caster.cast(lit).ok()?;
                    }
                    normalized.push(EvalExpr::Literal(lit));
                }
            }
            let arm_key = match &normalized[key] {
                EvalExpr::Literal(Value::UInt64(v)) => ArmKey::U(*v),
                EvalExpr::Literal(Value::Int64(v)) => ArmKey::I(*v),
                EvalExpr::Literal(Value::String(s)) => ArmKey::S(s.as_ref().into()),
                _ => return None,
            };
            if !labels.insert(arm_key) {
                return None;
            }
            arms.push(normalized);
        }
        // The first input row introduces groups in arm order. Each group then
        // consumes its rows in scan order, just as in row-major expansion.
        let arguments = aggregate
            .aggregates
            .iter()
            .map(|call| {
                call.args
                    .iter()
                    .map(|arg| field(arg).map(EvalExpr::Column))
                    .collect::<Option<Vec<_>>>()
            })
            .collect::<Option<Vec<_>>>()?;
        aggregate.group_by[0] = EvalExpr::Column(key);
        for (call, args) in aggregate.aggregates.iter_mut().zip(arguments) {
            call.args = args;
        }
        self.steps = vec![Step::TupleGroups {
            arms,
            schema: Arc::new(BlockSchema::new(tuple.elements.clone())),
        }];
        Some(())
    }

    /**
     * Rewrite `[Step::Expand(Array(items) | array_filter(x -> pred(x), Array(items))), Step::Project([Column(width)])]`
     * feeding an order-insensitive `Top::Aggregate` into `Step::ArrayArms`, eliminating row-major
     * interleaving copies, `RowSelection` indirection on discarded input columns, and 65K-row
     * temporary allocations on computed arms.
     */
    fn project_array_arms(&mut self, scan: &PlanNode) -> Option<()> {
        let Top::Aggregate(aggregate) = &self.top else {
            return None;
        };
        if aggregate.key_limit.is_some()
            || !aggregate.grouping_sets.is_empty()
            || aggregate.aggregates.iter().any(|call| {
                let collation = call
                    .arg_collations
                    .first()
                    .copied()
                    .unwrap_or(Collation::Binary);
                !call.order_by.is_empty()
                    || !call.func.merges_in_any_order_with_params(
                        &call.params,
                        &call.arg_types,
                        collation,
                    )
            })
        {
            return None;
        }
        let mut width = match scan {
            PlanNode::SeqScan(scan) => scan.column_count,
            PlanNode::SortingKeyScan(scan) => scan.column_count,
            _ => return None,
        };
        let mut expand_idx = None;
        for (idx, step) in self.steps.iter().enumerate() {
            match step {
                Step::Filter(_) => {}
                Step::Project { types, .. } => width = types.len(),
                Step::Expand(_, _) => {
                    expand_idx = Some((idx, width));
                    break;
                }
                Step::TupleGroups { .. } | Step::ArrayArms { .. } => return None,
            }
        }
        let (idx, input_width) = expand_idx?;
        let has_trailing_project = match self.steps.get(idx + 1) {
            Some(Step::Project { exprs, .. }) if matches!(exprs.as_slice(), [EvalExpr::Column(r)] if *r == input_width) => {
                true
            }
            None => {
                // When `fold_project_into_aggregate` already folded `Project([Column(input_width)])`
                // into the `Aggregate`, rewrite `Step::Expand` directly as long as the aggregate
                // only references the expanded output register (`input_width`).
                let only_expanded = |expr: &EvalExpr| {
                    coordinator_expr::column_refs(expr)
                        .into_iter()
                        .all(|col| col == input_width)
                };
                if !aggregate.group_by.iter().all(only_expanded)
                    || !aggregate.aggregates.iter().all(|call| {
                        call.args.iter().all(only_expanded)
                            && call.filter.as_ref().is_none_or(only_expanded)
                    })
                {
                    return None;
                }
                false
            }
            _ => return None,
        };
        let Step::Expand(expr, DataType::Array(element)) = &self.steps[idx] else {
            return None;
        };
        let (arms, filter) = match expr {
            EvalExpr::Array(items) if !items.is_empty() => (items.clone(), None),
            EvalExpr::HigherOrderFunc {
                kernel,
                args,
                lambdas,
                ..
            } if kernel
                .signature()
                .is_some_and(|(name, _, _)| name == "array_filter")
                && let [EvalExpr::Array(items)] = args.as_slice()
                && !items.is_empty()
                && let [lambda] = lambdas.as_slice()
                && lambda.parameters == 1
                && lambda.deterministic
                && matches!(lambda.return_type, DataType::Bool | DataType::UInt8)
                && coordinator_expr::column_refs(&lambda.body)
                    .into_iter()
                    .all(|col| col == lambda.parameter_base) =>
            {
                let mut predicate = lambda.body.clone();
                coordinator_expr::replace_columns(&mut predicate, &mut |r| {
                    (r == lambda.parameter_base).then_some(EvalExpr::Column(0))
                });
                (items.clone(), Some(predicate))
            }
            _ => return None,
        };
        let replacement = Step::ArrayArms {
            arms,
            filter,
            schema: Arc::new(BlockSchema::new(vec![element.as_ref().clone()])),
        };
        if has_trailing_project {
            self.steps
                .splice(idx..=idx + 1, std::iter::once(replacement));
        } else {
            self.steps[idx] = replacement;
            if let Top::Aggregate(aggregate) = &mut self.top {
                let mut remap = |col: usize| (col == input_width).then_some(EvalExpr::Column(0));
                for expr in &mut aggregate.group_by {
                    coordinator_expr::replace_columns(expr, &mut remap);
                }
                for call in &mut aggregate.aggregates {
                    for arg in &mut call.args {
                        coordinator_expr::replace_columns(arg, &mut remap);
                    }
                    if let Some(filter) = &mut call.filter {
                        coordinator_expr::replace_columns(filter, &mut remap);
                    }
                }
            }
        }
        Some(())
    }

    /** First `Step::Filter` predicate directly above the scan leaf, if any. */
    pub(super) fn leaf_filter_hint(&self) -> Option<&EvalExpr> {
        match self.steps.first() {
            Some(Step::Filter(predicate)) => Some(predicate),
            _ => None,
        }
    }

    /** Scalar subplans whose values this segment's workers need. */
    pub(super) fn scalar_subqueries(&self) -> Vec<SubqueryId> {
        let mut ids = Vec::new();
        for step in &self.steps {
            match step {
                Step::Filter(EvalExpr::InSubquery { subject, id, .. }) => {
                    ids.push(*id);
                    ids.extend(scalar_subquery_refs(subject));
                }
                Step::Filter(EvalExpr::InSubqueryRow { subjects, id, .. }) => {
                    ids.push(*id);
                    for subject in subjects {
                        ids.extend(scalar_subquery_refs(subject));
                    }
                }
                Step::TupleGroups { .. } => {}
                Step::ArrayArms { arms, filter, .. } => {
                    for arm in arms {
                        ids.extend(scalar_subquery_refs(arm));
                    }
                    if let Some(predicate) = filter {
                        ids.extend(scalar_subquery_refs(predicate));
                    }
                }
                Step::Filter(predicate) | Step::Expand(predicate, _) => {
                    ids.extend(scalar_subquery_refs(predicate))
                }
                Step::Project { exprs, .. } => {
                    for expr in exprs {
                        ids.extend(scalar_subquery_refs(expr));
                    }
                }
            }
        }
        match &self.top {
            Top::Aggregate(a) => {
                for expr in &a.group_by {
                    ids.extend(scalar_subquery_refs(expr));
                }
                for call in &a.aggregates {
                    for expr in &call.args {
                        ids.extend(scalar_subquery_refs(expr));
                    }
                    if let Some(filter) = &call.filter {
                        ids.extend(scalar_subquery_refs(filter));
                    }
                }
            }
            Top::Sort { keys, .. } => {
                for key in keys {
                    ids.extend(scalar_subquery_refs(&key.expr));
                }
            }
            Top::Rows | Top::Distinct { .. } => {}
        }
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    pub(super) fn apply_block(
        steps: &[Step],
        mut block: Block,
        ctx: &mut WorkerCtx,
        each: &mut impl FnMut(&mut WorkerCtx, Block) -> Result<bool>,
    ) -> Result<bool> {
        for (i, step) in steps.iter().enumerate() {
            match step {
                Step::Filter(predicate) => {
                    block = crate::ops::block::filtered(&block, predicate, ctx)?;
                    if block.rows() == 0 {
                        return Ok(true);
                    }
                }
                Step::TupleGroups { arms, schema } => {
                    for fields in arms {
                        let columns = fields
                            .iter()
                            .zip(schema.types())
                            .map(|(expr, ty)| eval_block(expr, ty, &block, ctx).map(Some))
                            .collect::<Result<Vec<_>>>()?;
                        let arm = block.project(schema.clone(), columns)?;
                        if !Self::apply_block(&steps[i + 1..], arm, ctx, each)? {
                            return Ok(false);
                        }
                    }
                    return Ok(true);
                }
                Step::ArrayArms {
                    arms,
                    filter,
                    schema,
                } => {
                    let element = &schema.types()[0];
                    for arm in arms {
                        let chunk_rows = if matches!(arm, EvalExpr::Column(_)) && filter.is_none() {
                            block.rows().max(1)
                        } else {
                            8192
                        };
                        let mut start = 0;
                        while start < block.rows() {
                            let end = (start + chunk_rows).min(block.rows());
                            let slice = if start == 0 && end == block.rows() {
                                block.clone()
                            } else {
                                block.slice(start..end)?
                            };
                            let col = eval_block(arm, element, &slice, ctx)?;
                            let mut arm_block = slice.project(schema.clone(), vec![Some(col)])?;
                            if let Some(predicate) = filter {
                                arm_block =
                                    crate::ops::block::filtered(&arm_block, predicate, ctx)?;
                                if arm_block.rows() == 0 {
                                    start = end;
                                    continue;
                                }
                            }
                            coordinator_functions::TableFunctionContext::check_deadline(ctx)?;
                            if !Self::apply_block(&steps[i + 1..], arm_block, ctx, each)? {
                                return Ok(false);
                            }
                            start = end;
                        }
                    }
                    return Ok(true);
                }
                Step::Expand(expr, ty) => {
                    let memory = ctx.memory().clone();
                    let mut expansion =
                        crate::ops::expand::Expansion::new(block, expr, ty, ctx, &memory)?;
                    while let Some(block) = expansion.next(&memory)? {
                        coordinator_functions::TableFunctionContext::check_deadline(ctx)?;
                        if !Self::apply_block(&steps[i + 1..], block, ctx, each)? {
                            return Ok(false);
                        }
                    }
                    return Ok(true);
                }
                Step::Project { exprs, types } => {
                    let mut columns = Vec::with_capacity(exprs.len());
                    for (expr, ty) in exprs.iter().zip(types) {
                        if let EvalExpr::Column(src) = expr
                            && block.columns().get(*src).is_some_and(Option::is_none)
                        {
                            columns.push(None);
                        } else {
                            columns.push(Some(eval_block(expr, ty, &block, ctx)?));
                        }
                    }
                    block = block.project(Arc::new(BlockSchema::new(types.clone())), columns)?;
                }
            }
        }
        each(ctx, block)
    }
}

/**
 * Substitute already-evaluated uncorrelated scalar subqueries into a parallel segment's
 * expressions as `EvalExpr::Literal`, folding trivial identity casts so SIMD literal
 * filters and inline candidate pushdown fire without per-block subquery evaluation.
 */
pub(super) fn inline_prepared_scalars(
    segment: &mut Segment,
    prepared: &[Option<PreparedSubquery>],
) {
    for step in &mut segment.steps {
        match step {
            Step::Filter(expr) | Step::Expand(expr, _) => inline_scalar_expr(expr, prepared),
            Step::Project { exprs, .. } => {
                for expr in exprs {
                    inline_scalar_expr(expr, prepared);
                }
            }
            Step::TupleGroups { arms, .. } => {
                for arm in arms {
                    for expr in arm {
                        inline_scalar_expr(expr, prepared);
                    }
                }
            }
            Step::ArrayArms { arms, filter, .. } => {
                for arm in arms {
                    inline_scalar_expr(arm, prepared);
                }
                if let Some(predicate) = filter {
                    inline_scalar_expr(predicate, prepared);
                }
            }
        }
    }
    match &mut segment.top {
        Top::Aggregate(a) => {
            for expr in &mut a.group_by {
                inline_scalar_expr(expr, prepared);
            }
            for call in &mut a.aggregates {
                for expr in &mut call.args {
                    inline_scalar_expr(expr, prepared);
                }
                if let Some(filter) = &mut call.filter {
                    inline_scalar_expr(filter, prepared);
                }
            }
        }
        Top::Sort { keys, .. } => {
            for key in keys {
                inline_scalar_expr(&mut key.expr, prepared);
            }
        }
        Top::Rows | Top::Distinct { .. } => {}
    }
}

fn inline_scalar_expr(expr: &mut EvalExpr, prepared: &[Option<PreparedSubquery>]) {
    coordinator_expr::replace_expr(expr, &mut |node| match node {
        EvalExpr::ScalarSubquery(id) => match prepared.get(*id) {
            Some(Some(PreparedSubquery::Row {
                scalar: Ok(value), ..
            })) => Some(EvalExpr::Literal(value.clone())),
            _ => None,
        },
        EvalExpr::Cast { operand, caster } => {
            if let EvalExpr::ScalarSubquery(id) = operand.as_ref()
                && let Some(Some(PreparedSubquery::Row {
                    scalar: Ok(value), ..
                })) = prepared.get(*id)
                && let Ok(casted) = caster.cast(value.clone())
            {
                Some(EvalExpr::Literal(casted))
            } else {
                None
            }
        }
        _ => None,
    });
}

pub(super) fn flatten_and_conjuncts(expr: &EvalExpr, out: &mut Vec<EvalExpr>) {
    if let EvalExpr::And(left, right) = expr {
        flatten_and_conjuncts(left, out);
        flatten_and_conjuncts(right, out);
    } else {
        out.push(expr.clone());
    }
}

pub(super) fn conjoin_exprs(exprs: Vec<EvalExpr>) -> Option<EvalExpr> {
    let mut it = exprs.into_iter();
    let mut acc = it.next()?;
    for expr in it {
        acc = EvalExpr::And(Box::new(acc), Box::new(expr));
    }
    Some(acc)
}

/** Return a direct `Filter` predicate immediately wrapping a scan leaf as a pushdown hint. */
pub(super) fn leaf_filter_hint(mut node: &PlanNode) -> Option<&EvalExpr> {
    loop {
        match node {
            PlanNode::Filter { input, predicate } => {
                if matches!(
                    input.as_ref(),
                    PlanNode::SeqScan(_) | PlanNode::SortingKeyScan(_)
                ) {
                    return Some(predicate);
                }
                node = input;
            }
            PlanNode::Project { input, .. }
            | PlanNode::Limit { input, .. }
            | PlanNode::Sort { input, .. }
            | PlanNode::Distinct { input, .. }
            | PlanNode::Parallel { input } => node = input,
            PlanNode::Aggregate(a) => node = &a.input,
            PlanNode::DistinctOn(d) => node = &d.input,
            PlanNode::LimitBy(lb) => node = &lb.input,
            _ => return None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;
    use std::sync::Arc;

    use coordinator_catalog::{
        BindPurpose, CatalogSnapshot, StorageBinder, required_capabilities, table_def_from_ast,
    };
    use coordinator_plan::{Aggregate, PlanNode, Planner, QueryPlanner};
    use coordinator_sql::{Statement, parse};
    use coordinator_storage::EngineRegistry;
    use coordinator_storage_memorystore::MemoryStoreEngine;
    use coordinator_types::{Collation, DatabaseId, new_uuid};

    use super::{Segment, Step};

    fn find_aggregate_node(node: &PlanNode) -> &PlanNode {
        match node {
            PlanNode::Aggregate(_) => node,
            PlanNode::Parallel { input }
            | PlanNode::Project { input, .. }
            | PlanNode::Sort { input, .. } => find_aggregate_node(input),
            other => panic!("unexpected plan shape: {other:?}"),
        }
    }

    fn plan_tuple_expand_agg(sql: &str) -> PlanNode {
        let memory = Arc::new(MemoryStoreEngine::new());
        let mut registry = EngineRegistry::new();
        registry.register(memory).unwrap();
        registry.set_default("MemoryStore").unwrap();
        let create = parse("CREATE TABLE t(a Int64, b Int64)")
            .unwrap()
            .statements
            .remove(0);
        let Statement::CreateTable(create) = create else {
            unreachable!()
        };
        let planner = QueryPlanner::new();
        let inference = planner.column_type_inference();
        let mut table = table_def_from_ast(&create, Some(&*inference)).unwrap();
        table.storage = registry
            .bind(
                &table,
                create.storage.as_ref(),
                BindPurpose::Create {
                    needs: required_capabilities(&create),
                },
            )
            .unwrap();
        table.storage.table_id = new_uuid().unwrap();
        let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![table]);
        let stmt = parse(sql).unwrap().statements.pop().unwrap();
        let plan = planner.plan(&stmt, &catalog).unwrap();
        find_aggregate_node(&plan.root).clone()
    }

    #[test]
    fn project_tuple_groups_rejects_non_binary_group_collation() {
        let agg_node = plan_tuple_expand_agg(
            "SELECT tuple_element(x, 1), sum(tuple_element(x, 2)) \
             FROM (SELECT array_expand_rows([('a', a), ('A', b)]) AS x FROM t) \
             GROUP BY tuple_element(x, 1)",
        );

        let (binary_segment, _) = Segment::split(&agg_node).expect("binary segment splits");
        assert!(
            matches!(binary_segment.steps.as_slice(), [Step::TupleGroups { .. }]),
            "binary collation with distinct arm keys should use Step::TupleGroups"
        );

        let mut locale_node = agg_node;
        let PlanNode::Aggregate(Aggregate {
            group_collations, ..
        }) = &mut locale_node
        else {
            unreachable!()
        };
        *group_collations = vec![Collation::Locale(NonZeroU32::new(1).unwrap())];

        let (locale_segment, _) = Segment::split(&locale_node).expect("locale segment splits");
        assert!(
            !locale_segment
                .steps
                .iter()
                .any(|step| matches!(step, Step::TupleGroups { .. })),
            "non-binary collation must not rewrite into Step::TupleGroups because arms can collapse into one group out of row-major order"
        );
    }
}
