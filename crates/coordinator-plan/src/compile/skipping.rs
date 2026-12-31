/*! Bind durable index expressions and derive necessary conditions for a block to match. */

use std::cell::Cell;
use std::collections::BTreeMap;

use coordinator_catalog::{SkippingIndex, SkippingIndexKind, TableDef};
use coordinator_expr::{EvalExpr, replace_columns, same_expression};
use coordinator_sql::Expr;
use coordinator_storage::{IndexFilter, LiteralKeyRange, SkipPredicate};
use coordinator_types::{
    CastMode, Caster, Collation, CompareCollation, CompareSource, ComparisonOp, DataType,
    DatabaseId, Dispatch, Error, ErrorCode, NullOrder, Result, SupertypeMode, Value,
    compare_values, least_supertype,
};

use crate::access_path::{
    MAX_KEY_RANGES, exact_key, expand_betweens, flip, key_terms, literal_key_ranges,
    plain_scan_outputs, safe_to_defer, stored_inputs,
};
use crate::bind::operators::convert_written;
use crate::bind::{Bound, Scope, Source, bind_typed};
use crate::compile::generated::collect_column_refs;
use crate::plan_ctx::PlanCtx;

/** Logical inputs of a bound expression, excluding registers private to lambda calls. */
pub(crate) fn index_inputs(expr: &EvalExpr, table: &TableDef) -> Vec<usize> {
    let mut reads = Vec::new();
    collect_column_refs(expr, &mut reads);
    reads.retain(|&i| i < table.columns.len());
    reads.sort_unstable();
    reads.dedup();
    reads
}

/** Expand virtual inputs for writers that have only the physical table row. */
pub(crate) fn bind_index_key(ctx: &mut PlanCtx, table: &TableDef, expr: &Expr) -> Result<Bound> {
    Ok(bind_index_with_aliases(ctx, table, expr)?.0)
}

/** Return every virtual column whose current definition contributes to this expression. */
pub(crate) fn bind_index_with_aliases(
    ctx: &mut PlanCtx,
    table: &TableDef,
    expr: &Expr,
) -> Result<(Bound, Vec<usize>)> {
    let sources = [Source::base_table(
        table.name.clone(),
        table,
        DatabaseId::DEFAULT,
        0,
    )];
    let nondeterministic = Cell::new(false);
    let scope = Scope {
        nondeterministic: Some(&nondeterministic),
        ..Scope::new(&sources)
    };
    let before = ctx.subqueries.len();
    let mut bound = bind_typed(&scope, ctx, expr)?;
    let mut aliases = BTreeMap::new();
    let mut visiting = vec![false; table.columns.len()];
    for input in index_inputs(&bound.expr, table) {
        expand_alias(ctx, &scope, table, input, &mut aliases, &mut visiting)?;
    }
    if !aliases.is_empty() {
        replace_columns(&mut bound.expr, &mut |input| aliases.get(&input).cloned());
    }
    if ctx.subqueries.len() != before || nondeterministic.get() {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "A data skipping index expression must be deterministic and cannot contain subqueries",
        ));
    }
    Ok((bound, aliases.into_keys().collect()))
}

fn expand_alias(
    ctx: &mut PlanCtx,
    scope: &Scope,
    table: &TableDef,
    input: usize,
    aliases: &mut BTreeMap<usize, EvalExpr>,
    visiting: &mut [bool],
) -> Result<()> {
    if table.stores_column(input) || aliases.contains_key(&input) {
        return Ok(());
    }
    if visiting[input] {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "Cycle in index column dependencies",
        ));
    }
    visiting[input] = true;
    let col = &table.columns[input];
    let generated = col
        .generated
        .as_ref()
        .expect("virtual column has an expression");
    let bound = bind_typed(scope, ctx, &generated.expr)?;
    let mut expr = convert_written(ctx.registry, bound, &col.data_type)?.expr;
    for dependency in index_inputs(&expr, table) {
        expand_alias(ctx, scope, table, dependency, aliases, visiting)?;
    }
    replace_columns(&mut expr, &mut |i| aliases.get(&i).cloned());
    aliases.insert(input, expr);
    visiting[input] = false;
    Ok(())
}

/** Bind in an isolated table scope so an index never increases the query's projected columns. */
pub(crate) fn filters<'a>(
    ctx: &mut PlanCtx,
    table: &TableDef,
    base: usize,
    conjuncts: impl IntoIterator<Item = &'a EvalExpr, IntoIter: Clone>,
) -> Result<Vec<IndexFilter>> {
    if table.skipping_indexes().is_empty()
        && table.storage.sorting_key.is_none()
        && table.projections().is_empty()
    {
        return Ok(Vec::new());
    }
    let mut terms = conjuncts.into_iter().peekable();
    if terms.peek().is_none() {
        return Ok(Vec::new());
    }
    fn has_union(term: &EvalExpr) -> bool {
        match term {
            EvalExpr::Or(..) => true,
            EvalExpr::And(left, right) => has_union(left) || has_union(right),
            _ => false,
        }
    }
    let allow_union = terms.clone().any(has_union)
        && terms
            .clone()
            .all(|term| safe_to_defer(term) && stored_inputs(table, term, base));
    if table.skipping_indexes().is_empty() && !allow_union {
        return Ok(Vec::new());
    }
    let sources = [Source::base_table(
        table.name.clone(),
        table,
        DatabaseId::DEFAULT,
        base,
    )];
    let scope = Scope::new(&sources);
    let keys = table
        .skipping_indexes()
        .iter()
        .map(|index| Ok((index, bind_typed(&scope, ctx, &index.expr)?.expr)))
        .collect::<Result<Vec<_>>>()?;
    let mut filters = Vec::new();
    for term in terms {
        collect_filters(&keys, table, base, term, allow_union, &mut filters);
    }
    // Apply independent probes in catalog order, before unions that need two candidate sets.
    filters.sort_by_key(|filter| match filter {
        IndexFilter::Probe { id, .. } => keys
            .iter()
            .position(|(index, _)| index.id == *id)
            .unwrap_or(keys.len()),
        IndexFilter::Ordered { .. } | IndexFilter::Union { .. } => keys.len(),
    });
    Ok(filters)
}

/** Keep each usable conjunct, but require evidence for both sides of a disjunction. */
fn collect_filters(
    keys: &[(&SkippingIndex, EvalExpr)],
    table: &TableDef,
    base: usize,
    term: &EvalExpr,
    allow_union: bool,
    out: &mut Vec<IndexFilter>,
) {
    match term {
        EvalExpr::And(left, right) => {
            collect_filters(keys, table, base, left, allow_union, out);
            collect_filters(keys, table, base, right, allow_union, out);
        }
        EvalExpr::Or(left, right) if allow_union && bounded_disjunction(term) => {
            let mut lhs = Vec::new();
            let mut rhs = Vec::new();
            collect_filters(keys, table, base, left, true, &mut lhs);
            if lhs.is_empty() {
                lhs.extend(ordered_witness(table, base, left));
            }
            if lhs.is_empty() {
                return;
            }
            collect_filters(keys, table, base, right, true, &mut rhs);
            if rhs.is_empty() {
                rhs.extend(ordered_witness(table, base, right));
            }
            if rhs.is_empty()
                || ordered_range_count(&lhs) + ordered_range_count(&rhs) > MAX_KEY_RANGES
            {
                return;
            }
            // A single index can evaluate both predicates from one decoded block.
            if lhs.len() == 1
                && rhs.len() == 1
                && let (Some(a), Some(b)) = (lhs.pop(), rhs.pop())
            {
                match (a, b) {
                    (
                        IndexFilter::Probe { id, predicate: a },
                        IndexFilter::Probe {
                            id: other,
                            predicate: b,
                        },
                    ) if id == other => {
                        add_probe(out, id, SkipPredicate::Or(Box::new(a), Box::new(b)));
                        return;
                    }
                    (a, b) => {
                        lhs.push(a);
                        rhs.push(b);
                    }
                }
            }
            out.push(IndexFilter::Union {
                left: lhs,
                right: rhs,
            });
        }
        _ => {
            for &(index, ref key) in keys {
                if let Some(predicate) = (Probe { index, key }).extract(term) {
                    add_probe(out, index.id, predicate);
                }
            }
        }
    }
}

fn ordered_range_count(filters: &[IndexFilter]) -> usize {
    filters
        .iter()
        .map(|filter| match filter {
            IndexFilter::Ordered { ranges, .. } => ranges.len(),
            IndexFilter::Probe { .. } => 1,
            IndexFilter::Union { left, right } => {
                ordered_range_count(left) + ordered_range_count(right)
            }
        })
        .sum()
}

/** Prefer the primary key when an arm has no independently usable data skipping index. */
fn ordered_witness(table: &TableDef, base: usize, term: &EvalExpr) -> Option<IndexFilter> {
    if !plain_scan_outputs(table) || !stored_inputs(table, term, base) {
        return None;
    }
    let mut conjuncts = Vec::new();
    crate::access_path::conjuncts_of(term, &mut conjuncts);
    let conjuncts = expand_betweens(conjuncts.into_iter().cloned().collect());
    let primary = table
        .storage
        .sorting_key
        .as_ref()
        .map(|key| (None, &key.columns[..key.primary_len]));
    primary
        .into_iter()
        .chain(
            table
                .projections()
                .iter()
                .filter(|projection| projection.aggregates.is_empty())
                .map(|projection| (Some(projection.id), projection.keys.as_slice())),
        )
        .find_map(|(projection, positions)| {
            let terms = key_terms(table, positions, &conjuncts, base);
            if terms.is_empty() {
                return None;
            }
            let ranges = literal_key_ranges(&terms)?
                .into_iter()
                .map(|(low, high)| LiteralKeyRange { low, high })
                .collect();
            Some(IndexFilter::Ordered { projection, ranges })
        })
}

/** The ordered scan already applies a union whose arms all use the same layout. */
pub(crate) fn redundant_ordered_union(filter: &IndexFilter, scan: &crate::SortingKeyScan) -> bool {
    fn uses(filter: &IndexFilter, id: Option<u128>) -> bool {
        match filter {
            IndexFilter::Ordered { projection, .. } => *projection == id,
            IndexFilter::Union { left, right } => left.iter().chain(right).all(|arm| uses(arm, id)),
            IndexFilter::Probe { .. } => false,
        }
    }
    let union = |terms: &[crate::KeyTerm]| matches!(terms, [crate::KeyTerm::Union(_)]);
    union(&scan.key) && uses(filter, None)
}

fn bounded_disjunction(term: &EvalExpr) -> bool {
    let mut pending = vec![term];
    let mut alternatives = 1usize;
    while let Some(term) = pending.pop() {
        match term {
            EvalExpr::Or(left, right) | EvalExpr::And(left, right) => {
                alternatives += usize::from(matches!(term, EvalExpr::Or(..)));
                if alternatives > MAX_KEY_RANGES {
                    return false;
                }
                pending.extend([left.as_ref(), right.as_ref()]);
            }
            _ => {}
        }
    }
    true
}

fn add_probe(filters: &mut Vec<IndexFilter>, id: u128, predicate: SkipPredicate) {
    let predicate = if let Some(at) = filters
        .iter()
        .position(|item| matches!(item, IndexFilter::Probe { id: previous, .. } if *previous == id))
    {
        let IndexFilter::Probe {
            predicate: previous,
            ..
        } = filters.remove(at)
        else {
            unreachable!()
        };
        and(previous, predicate)
    } else {
        predicate
    };
    filters.push(IndexFilter::Probe { id, predicate });
}

fn and(a: SkipPredicate, b: SkipPredicate) -> SkipPredicate {
    SkipPredicate::And(Box::new(a), Box::new(b))
}

struct Probe<'a> {
    index: &'a SkippingIndex,
    key: &'a EvalExpr,
}

impl Probe<'_> {
    /** Extract one atomic condition over this key. */
    fn extract(&self, term: &EvalExpr) -> Option<SkipPredicate> {
        match term {
            EvalExpr::Compare {
                op,
                null_safe: false,
                call,
                left,
                right,
            } => self
                .comparison(*op, call, left, right, 1)
                .or_else(|| self.comparison(flip(*op), call, right, left, 0)),
            EvalExpr::Between {
                negated: false,
                subject,
                low,
                high,
                ge,
                le,
            } => Some(and(
                self.comparison(ComparisonOp::GreaterOrEquals, ge, subject, low, 1)?,
                self.comparison(ComparisonOp::LessOrEquals, le, subject, high, 1)?,
            )),
            EvalExpr::InList {
                negated: false,
                subject,
                set,
                items,
                ..
            } if items.is_empty() && set.collation == Collation::Binary => {
                let (component, ty) = self.target(subject)?;
                if ty.base() != set.ty.base() || !self.supports_equality(ty) {
                    return None;
                }
                Some(SkipPredicate::In {
                    component,
                    values: set.values.to_vec(),
                })
            }
            EvalExpr::Like {
                call,
                subject,
                pattern,
                escape,
                ..
            } if !call.source().negated => {
                let EvalExpr::Literal(Value::String(pattern)) = pattern.as_ref() else {
                    return None;
                };
                let escape = match escape.as_deref() {
                    None => '\\',
                    Some(EvalExpr::Literal(Value::String(bytes))) => {
                        let mut chars = std::str::from_utf8(bytes).ok()?.chars();
                        let ch = chars.next()?;
                        if chars.next().is_some() {
                            return None;
                        }
                        ch
                    }
                    _ => return None,
                };
                let prefix =
                    coordinator_expr::like_prefix(std::str::from_utf8(pattern).ok()?, escape)?;
                self.prefix(subject, prefix.as_bytes())
            }
            EvalExpr::Func { kernel, args, .. } => {
                let (name, types, collation) = kernel.signature()?;
                let [subject, EvalExpr::Literal(value)] = args.as_slice() else {
                    return None;
                };
                if collation != Collation::Binary {
                    return None;
                }
                if name.eq_ignore_ascii_case("starts_with") {
                    self.prefix(subject, value.as_bytes()?)
                } else if matches!(self.index.kind, SkippingIndexKind::BloomFilter(_)) {
                    self.membership(name, types, subject, value)
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    /** Binary strings with this prefix occupy [prefix, successor). An all-0xff prefix has no upper bound. */
    fn prefix(&self, subject: &EvalExpr, prefix: &[u8]) -> Option<SkipPredicate> {
        if prefix.is_empty() || !matches!(self.index.kind, SkippingIndexKind::MinMax) {
            return None;
        }
        let (component, ty) = self.target(subject)?;
        if !ty.base().is_string_or_fixed_string() {
            return None;
        }
        let bound = |op, bytes: &[u8]| SkipPredicate::Compare {
            component,
            op,
            value: Value::string(bytes),
        };
        let low = bound(ComparisonOp::GreaterOrEquals, prefix);
        let Some(last) = prefix.iter().rposition(|&b| b != u8::MAX) else {
            return Some(low);
        };
        let mut end = prefix[..=last].to_vec();
        end[last] += 1;
        Some(and(low, bound(ComparisonOp::Less, &end)))
    }

    fn target(&self, expr: &EvalExpr) -> Option<(Option<usize>, &DataType)> {
        if same_expression(self.key, expr) {
            return Some((None, &self.index.data_type));
        }
        if !matches!(self.index.kind, SkippingIndexKind::MinMax) {
            return None;
        }
        let DataType::Tuple(ty) = self.index.data_type.base() else {
            return None;
        };
        let elements = match self.key {
            EvalExpr::Tuple(elements) => elements,
            EvalExpr::Func { kernel, args, .. }
                if kernel.signature()?.0.eq_ignore_ascii_case("tuple") =>
            {
                args
            }
            _ => return None,
        };
        let i = elements.iter().position(|e| same_expression(e, expr))?;
        Some((Some(i), ty.elements.get(i)?))
    }

    fn supports_equality(&self, ty: &DataType) -> bool {
        // A Bloom filter on an array describes its elements. Even two empty arrays compare equal.
        !matches!(
            (self.index.kind, ty.base()),
            (SkippingIndexKind::BloomFilter(_), DataType::Array(_))
        )
    }

    fn comparison(
        &self,
        op: ComparisonOp,
        call: &Dispatch<CompareSource>,
        subject: &EvalExpr,
        val: &EvalExpr,
        side: usize,
    ) -> Option<SkipPredicate> {
        let EvalExpr::Literal(value) = val else {
            return None;
        };
        if value.is_null() || call.source().collation != CompareCollation::from(Collation::Binary) {
            return None;
        }
        if let Some(probe) = self.map_lookup(op, call, subject, value, side) {
            return Some(probe);
        }
        let (component, ty) = self.target(subject)?;
        if !self.supports_equality(ty)
            || (op != ComparisonOp::Equals && !matches!(self.index.kind, SkippingIndexKind::MinMax))
        {
            return None;
        }
        // Composite SQL inequality can differ from key ordering (for example nested NaNs).
        let base = ty.base();
        if op == ComparisonOp::NotEquals
            && !(base.is_number()
                || base.is_decimal()
                || base.is_string_or_fixed_string()
                || base.is_date_or_date_time()
                || base.is_enum()
                || matches!(
                    base,
                    DataType::Bool | DataType::Uuid | DataType::IPv4 | DataType::IPv6
                ))
        {
            return None;
        }
        let from = &call.arg_types()[side];
        let (op, value) = comparison_bound(op, value, from, ty)?;
        Some(SkipPredicate::Compare {
            component,
            op,
            value,
        })
    }

    fn membership(
        &self,
        name: &str,
        types: &[DataType],
        subject: &EvalExpr,
        value: &Value,
    ) -> Option<SkipPredicate> {
        let [_, needle_type] = types else { return None };
        let DataType::Array(element) = self.index.data_type.base() else {
            return None;
        };
        let matches_key = same_expression(self.key, subject);
        let is_has = name.eq_ignore_ascii_case("array_contains") && matches_key;
        let is_key = name.eq_ignore_ascii_case("map_contains_key")
            && self.map_projection("map_keys", subject);
        if is_key && needle_type.base() != element.base() {
            return None;
        }
        if is_has || is_key {
            let converted = Caster::new(needle_type, element, CastMode::Cast)
                .ok()?
                .cast(value.clone())
                .ok()?;
            if converted.is_null() && !element.is_nullable_or_lc_nullable() {
                return None;
            }
            return Some(SkipPredicate::HasAny(vec![converted]));
        }
        let any = name.eq_ignore_ascii_case("array_contains_any");
        if !matches_key || !(any || name.eq_ignore_ascii_case("array_contains_all")) {
            return None;
        }
        let (DataType::Array(source), Value::Array(values)) = (needle_type.base(), value) else {
            return None;
        };
        let common = least_supertype(
            &[source.as_ref().clone(), element.as_ref().clone()],
            SupertypeMode::Strict,
        )
        .ok()?;
        // Widening native integers or floats preserves distinct indexed values; an
        // integer array converted to Float64 may merge adjacent large integer values.
        if common.base() != element.base()
            && !(common.base().is_integer() && element.base().is_integer())
            && !(common.base().is_float() && element.base().is_float())
        {
            return None;
        }
        let cast = Caster::new(source, &common, CastMode::Cast).ok()?;
        let values = values
            .iter()
            .map(|v| {
                let value = cast.cast(v.clone()).ok()?;
                if value.is_null() && element.is_nullable_or_lc_nullable() {
                    return Some(value);
                }
                comparison_value(&value, &common, element)
            })
            .collect::<Option<Vec<_>>>()?;
        Some(if any {
            SkipPredicate::HasAny(values)
        } else {
            SkipPredicate::HasAll(values)
        })
    }

    fn map_projection(&self, name: &str, map: &EvalExpr) -> bool {
        matches!(self.key,EvalExpr::Func {kernel,args,..} if kernel.signature().is_some_and(|s| s.0.eq_ignore_ascii_case(name))
                 && matches!(args.as_slice(),[arg] if same_expression(arg,map)))
    }

    /** Missing map keys return the value type's default. Only a different needle proves key presence. */
    fn map_lookup(
        &self,
        op: ComparisonOp,
        call: &Dispatch<CompareSource>,
        subject: &EvalExpr,
        value: &Value,
        side: usize,
    ) -> Option<SkipPredicate> {
        if op != ComparisonOp::Equals
            || !matches!(self.index.kind, SkippingIndexKind::BloomFilter(_))
        {
            return None;
        }
        let EvalExpr::Func { kernel, args, .. } = subject else {
            return None;
        };
        let (name, types, collation) = kernel.signature()?;
        if !name.eq_ignore_ascii_case("array_element") || collation != Collation::Binary {
            return None;
        }
        let [map, key] = args.as_slice() else {
            return None;
        };
        let [map_ty, key_ty] = types else { return None };
        let DataType::Map(def) = map_ty.base() else {
            return None;
        };
        let (map_key, map_value) = (&def.key, &def.value);
        let needle = comparison_value(value, &call.arg_types()[side], map_value)?;
        if compare_values(
            map_value,
            &needle,
            &map_value.default_value(),
            NullOrder::Greatest,
            Collation::Binary,
        )
        .is_eq()
        {
            return None;
        }
        if self.map_projection("map_values", map) {
            return Some(SkipPredicate::HasAny(vec![needle]));
        }
        let EvalExpr::Literal(key) = key else {
            return None;
        };
        if !self.map_projection("map_keys", map) || key_ty.base() != map_key.base() || key.is_null()
        {
            return None;
        }
        Some(SkipPredicate::HasAny(vec![key.clone()]))
    }
}

/** Cross-type SQL comparisons can have different orderings. Exact native numeric conversions preserve them. */
fn comparison_value(value: &Value, from: &DataType, to: &DataType) -> Option<Value> {
    if value.is_null() || matches!(value, Value::Float64(n) if n.is_nan()) {
        return None;
    }
    let (from, to) = (from.base(), to.base());
    if let (DataType::Tuple(a), DataType::Tuple(b), Value::Tuple(items)) = (from, to, value) {
        if a.elements.len() != b.elements.len() || items.len() != a.elements.len() {
            return None;
        }
        let values = items
            .iter()
            .zip(a.elements.iter().zip(b.elements.iter()))
            .map(|(v, (a, b))| comparison_value(v, a, b))
            .collect::<Option<_>>()?;
        return Some(Value::Tuple(values));
    }
    if from != to && !(from.is_number() && to.is_number()) {
        return None;
    }
    exact_key(value, from, to)
}

/** When the literal lies between two representable keys, use an inclusive bound.
 * The SQL comparison remains the residual predicate on every selected row. */
fn comparison_bound(
    op: ComparisonOp,
    value: &Value,
    from: &DataType,
    to: &DataType,
) -> Option<(ComparisonOp, Value)> {
    if let Some(exact) = comparison_value(value, from, to) {
        return Some((op, exact));
    }
    let Value::Float64(number) = value else {
        return None;
    };
    if !number.is_finite() || !to.base().is_number() {
        return None;
    }
    let (inclusive, rounded) = match op {
        ComparisonOp::Greater | ComparisonOp::GreaterOrEquals => {
            (ComparisonOp::GreaterOrEquals, number.ceil())
        }
        ComparisonOp::Less | ComparisonOp::LessOrEquals => {
            (ComparisonOp::LessOrEquals, number.floor())
        }
        _ => return None,
    };
    if to.base().is_integer() {
        let bound = exact_key(&Value::Float64(rounded), &DataType::Float64, to.base())?;
        return Some((inclusive, bound));
    }
    let bound = Caster::new(from.base(), to.base(), CastMode::Cast)
        .ok()?
        .cast(value.clone())
        .ok()?;
    Some((inclusive, bound))
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_catalog::{CatalogSnapshot, table_def_from_ast};
    use coordinator_functions::FunctionRegistry;
    use coordinator_sql::{SelectBody, SelectCore, Statement, parse};

    fn probes(ddl: &str, condition: &str) -> Vec<IndexFilter> {
        let Statement::CreateTable(create) = parse(ddl).unwrap().statements.remove(0) else {
            panic!("expected table definition");
        };
        let planner = crate::QueryPlanner::new();
        let inference = planner.column_type_inference();
        let table = table_def_from_ast(&create, Some(inference.as_ref())).unwrap();
        let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, Vec::new());
        let registry = FunctionRegistry::builtins();
        let mut ctx = PlanCtx::new(&registry, &catalog);
        let Statement::Select(query) = parse(&format!("SELECT 1 FROM t WHERE {condition}"))
            .unwrap()
            .statements
            .remove(0)
        else {
            panic!("expected query");
        };
        let SelectBody::Select(SelectCore::Query {
            where_clause: Some(expr),
            ..
        }) = &query.body
        else {
            panic!("expected WHERE");
        };
        let sources = [Source::base_table(
            "t".into(),
            &table,
            DatabaseId::DEFAULT,
            0,
        )];
        let pred = bind_typed(&Scope::new(&sources), &mut ctx, expr).unwrap();
        filters(&mut ctx, &table, 0, [&pred.expr]).unwrap()
    }

    #[test]
    fn disjunction_needs_evidence_for_each_branch_and_handles_fractional_integer_bounds() {
        let ddl = "CREATE TABLE t(x Int32, s String, INDEX xy (x, lower(s)) TYPE minmax)";
        let filters = probes(ddl, "x > 2.5 OR lower(s) = 'a'");
        let IndexFilter::Probe {
            predicate: SkipPredicate::Or(left, right),
            ..
        } = &filters[0]
        else {
            panic!("expected OR");
        };
        assert!(matches!(
            **left,
            SkipPredicate::Compare {
                component: Some(0),
                op: ComparisonOp::GreaterOrEquals,
                value: Value::Int64(3)
            }
        ));
        assert!(matches!(
            **right,
            SkipPredicate::Compare {
                component: Some(1),
                op: ComparisonOp::Equals,
                ..
            }
        ));
        assert!(probes(ddl, "x > 2.5 OR length(s) = 5").is_empty());
    }

    #[test]
    fn missing_map_key_and_lossy_numeric_comparisons_keep_candidate_blocks() {
        let ddl =
            "CREATE TABLE t(m Map(String, Float64), INDEX keys map_keys(m) TYPE bloom_filter)";
        assert!(probes(ddl, "m['key'] = to_float64(-0.0)").is_empty());
        assert!(
            matches!(&probes(ddl,"m['key'] = to_float64(2)")[0], IndexFilter::Probe { predicate: SkipPredicate::HasAny(v), .. } if v == &[Value::string("key")])
        );
        let decimal = DataType::decimal(20, 0).unwrap();
        assert!(
            comparison_bound(
                ComparisonOp::Equals,
                &Value::Float64(9_007_199_254_740_992.),
                &DataType::Float64,
                &decimal
            )
            .is_none()
        );
    }
}
