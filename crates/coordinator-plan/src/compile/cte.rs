use std::cell::{Cell, RefCell};

use coordinator_sql::{CompoundOp, Cte, Select, SelectBody, With};
use coordinator_types::{
    CastMode, DataType, Error, ErrorCode, Result, SupertypeMode, least_supertype,
};

use crate::bind::Scope;
use crate::bind::scope::SynthCol;
use crate::compile::compound::op_name;
use crate::compile::from::derived_schema_with;
use crate::compile::select::{
    Relation, compile_body, compile_operand, compile_select, convert_columns,
};
use crate::plan::{CtePlan, Plan, PlanNode};
use crate::plan_ctx::PlanCtx;

// ---------------------------------------------------------------------------
// The CTE scope stack (see the module docs for why this is a thread-local).
// ---------------------------------------------------------------------------

/** How a reference to a CTE lowers to an access leaf. */
#[derive(Clone, Copy)]
pub(crate) enum CteLeaf {
    /**
     * A materialized / recursive CTE at `Plan::ctes[id]`: a reference is a
     * [`PlanNode::CteScan`]`{ id }`.
     */
    Scan(usize),
    /**
     * The recursive CTE currently being compiled, referenced from its OWN recursive
     * step: a reference is a [`PlanNode::RecursiveScan`] reading the working table (the
     * previous iteration's rows), never a `CteScan` (which would re-enter the fixpoint).
     */
    Recursive,
    /**
     * A `WITH RECURSIVE` CTE whose body joins its selects with the set operator held
     * here rather than `UNION ALL`, while that body compiles: a reference to it is the
     * error [`recursive_operator_error`].
     */
    Forbidden(CompoundOp),
    /**
     * A Phase-1, schema-only registration (via [`push_cte_schemas`]) used by
     * [`derived_schema`] to resolve a WITH-bearing FROM subquery's own CTE names when the
     * enclosing query computes the subquery's schema — Phase 1 runs before the Phase-2
     * `compile_with` that registers the real [`CtePlan`]s. Only the entry's columns are
     * ever read (by `resolve_table`); the leaf carries no id because none is assigned yet.
     * It is popped before Phase 2, so it must never reach the leaf builder — the Phase-2
     * [`build_source_leaf`](crate::compile::from) treats it as an internal error.
     */
    SchemaOnly,
}

/**
 * What [`lookup_cte`] returns to the FROM compiler: the synthetic columns Phase 1 needs
 * to build the [`Source`](crate::bind::Source), and the leaf kind Phase 2 needs.
 */
pub(crate) struct CteLookup {
    /** The CTE's output columns (names, affinity, collation, type), in order. */
    pub(crate) columns: Vec<SynthCol>,
    /** How a reference to this CTE lowers to an access leaf. */
    pub(crate) leaf: CteLeaf,
}

/** One CTE visible in the current compilation scope. */
struct CteEntry {
    /** The CTE name as declared; matched ASCII case-insensitively. */
    name: String,
    /** The CTE's output columns, after any explicit `WITH t(a,b)` rename. */
    columns: Vec<SynthCol>,
    /** How a reference to this entry lowers to an access leaf. */
    leaf: CteLeaf,
    /** Set when [`lookup_cte`] resolves a name to this entry. */
    used: Cell<bool>,
}

impl CteEntry {
    /** An entry no name has resolved to yet. */
    fn new(name: String, columns: Vec<SynthCol>, leaf: CteLeaf) -> Self {
        CteEntry {
            name,
            columns,
            leaf,
            used: Cell::new(false),
        }
    }
}

thread_local! {
    // No ` * ` gutter: `thread_local!` re-emits this doc as a plain `#[doc]` attribute,
    // and rustdoc strips the gutter only from a block doc comment written on the item
    // itself, so a starred block would render as a bullet list.
    /**
    The stack of CTEs in scope, innermost (most recently pushed) last. Empty except
    while a `WITH`-bearing SELECT (or one enclosing it) is being compiled.
    */
    static CTE_SCOPE: RefCell<Vec<CteEntry>> = const { RefCell::new(Vec::new()) };
}

/**
 * Resolve a CTE by name (ASCII case-insensitive), searching innermost-scope-first so an
 * inner `WITH` shadows an outer CTE of the same name, and mark the entry used. Returns
 * `None` when the name is not a visible CTE (the FROM compiler then falls back to the
 * catalog).
 */
pub(crate) fn lookup_cte(name: &str) -> Option<CteLookup> {
    CTE_SCOPE.with(|scope| {
        scope
            .borrow()
            .iter()
            .rev()
            .find(|e| e.name.eq_ignore_ascii_case(name))
            .map(|e| {
                e.used.set(true);
                CteLookup {
                    columns: e.columns.clone(),
                    leaf: e.leaf,
                }
            })
    })
}

/** Whether a name resolved to the entry at depth `index` of [`CTE_SCOPE`]. */
fn entry_used(index: usize) -> bool {
    CTE_SCOPE.with(|scope| scope.borrow().get(index).is_some_and(|e| e.used.get()))
}

/**
 * The error for a reference to the `WITH RECURSIVE` CTE `name` from its own body, which
 * joins its selects with `op` rather than `UNION ALL` ([`CteLeaf::Forbidden`]).
 *
 * # Returns
 *
 * An `UNSUPPORTED_FEATURE` error: the engine recurses only over `UNION ALL`.
 */
pub(crate) fn recursive_operator_error(name: &str, op: CompoundOp) -> Error {
    Error::new(
        ErrorCode::UnsupportedFeature,
        format!(
            "the recursive common table expression \"{name}\" joins its selects with {}; \
             only UNION ALL and UNION DISTINCT are supported",
            op_name(op)
        ),
    )
}

/** The current depth of [`CTE_SCOPE`]; a guard records it to restore it later. */
fn cte_scope_len() -> usize {
    CTE_SCOPE.with(|scope| scope.borrow().len())
}

/** Push `entry` as the innermost visible CTE, shadowing any outer CTE of the same name. */
fn push_cte_entry(entry: CteEntry) {
    CTE_SCOPE.with(|scope| scope.borrow_mut().push(entry));
}

/** Pop [`CTE_SCOPE`] back to depth `len`; a `len` at or above the depth is a no-op. */
fn truncate_cte_scope(len: usize) {
    CTE_SCOPE.with(|scope| scope.borrow_mut().truncate(len));
}

/**
 * Restores the CTE scope stack to its length at construction, on drop. Constructed at
 * the top of [`compile_with`] (and by [`push_cte_schemas`]) so an early `?` return from
 * body/schema compilation cannot leak a `WITH`'s CTEs into an enclosing or sibling scope.
 */
pub(crate) struct CteScopeGuard {
    /** The stack depth at construction; drop truncates back to it. */
    restore_len: usize,
}

impl CteScopeGuard {
    /** Record the current stack depth; entries pushed after this are popped on drop. */
    fn new() -> Self {
        CteScopeGuard {
            restore_len: cte_scope_len(),
        }
    }
}

impl Drop for CteScopeGuard {
    fn drop(&mut self) {
        truncate_cte_scope(self.restore_len);
    }
}

pub(crate) struct IsolatedCteScope {
    /** The caller's whole CTE stack, put back verbatim on drop. */
    saved: Vec<CteEntry>,
}

impl IsolatedCteScope {
    /** Take the current CTE scope aside, leaving an empty stack until the guard drops. */
    pub(crate) fn enter() -> Self {
        let saved = CTE_SCOPE.with(|scope| std::mem::take(&mut *scope.borrow_mut()));
        IsolatedCteScope { saved }
    }
}

impl Drop for IsolatedCteScope {
    fn drop(&mut self) {
        // Restore exactly what we set aside, discarding whatever is on the stack now. This
        // is a WHOLESALE replace, not a truncate, so it rests on a load-bearing invariant:
        // any [`CteScopeGuard`] the view's OWN `WITH` pushed must be STRICTLY NESTED inside
        // this guard — created AND dropped within the `compile_view`/`view_schema` call that
        // holds this isolation — so the stack is empty again by the time we drop. It holds
        // because `compile_select` creates+drops that guard within its own call. A
        // `CteScopeGuard` that outlived this isolation would have its still-live `WITH`
        // entries silently discarded by the `mem::take` here, so the nesting must stay strict.
        CTE_SCOPE.with(|scope| {
            let mut stack = scope.borrow_mut();
            // The strict-nesting invariant above means every entry pushed during this
            // isolation was already popped by its own (inner, earlier-dropped) guard, so the
            // stack is empty here. Assert it so a refactor that broke the nesting fails LOUD
            // instead of silently discarding live `WITH` entries via the take below.
            debug_assert!(
                stack.is_empty(),
                "IsolatedCteScope::drop expects a balanced (empty) stack; a CteScopeGuard \
                 outlived the isolation, so its WITH entries would be silently discarded",
            );
            *stack = std::mem::take(&mut self.saved);
        });
    }
}

/**
 * Register the *schemas* of a `WITH` clause's CTEs into the scope for the lifetime of the
 * returned guard, WITHOUT compiling their bodies (Phase 1, catalog-only).
 *
 * Used by [`derived_schema`] so a WITH-bearing FROM subquery
 * (`FROM (WITH c AS … SELECT … FROM c)`) can resolve its own CTE names when the enclosing
 * query computes the subquery's schema. Phase 1 runs before the Phase-2 `compile_with`
 * (reached via `compile_derived` → `compile_select`) that registers the real
 * [`CtePlan`]s, so at Phase 1 the inner CTEs are not yet visible; this closes that gap.
 *
 * Each entry carries [`CteLeaf::SchemaOnly`]: only its columns are read (by
 * `resolve_table`), and the whole set is popped when the guard drops — before Phase 2 —
 * so no schema-only entry ever reaches the Phase-2 leaf builder. CTEs are registered in
 * order (a later CTE sees the earlier ones, matching `compile_with`). A recursive CTE's
 * schema comes from its initial-select (the compound's leftmost arm, which cannot
 * self-reference), so no recursion handling is needed here.
 *
 * # Errors
 *
 * * `COLUMN_COUNT_MISMATCH` `table <name> has N values for M columns` - an explicit
 *   column list's length differs from its body's width.
 * * Any error deriving a CTE body's schema (an unknown table or column, …) propagates
 *   unchanged. The guard is dropped on the way out, so a partial registration is popped.
 */
pub(crate) fn push_cte_schemas(
    catalog: &dyn coordinator_catalog::Catalog,
    with: &With,
    resources: &std::sync::Arc<coordinator_functions::TableFunctionBindResources>,
) -> Result<CteScopeGuard> {
    let guard = CteScopeGuard::new();
    for cte in &with.ctes {
        let columns = cte_schema(catalog, cte, resources)?;
        push_cte_entry(CteEntry::new(
            cte.name.clone(),
            columns,
            CteLeaf::SchemaOnly,
        ));
    }
    Ok(guard)
}

// ---------------------------------------------------------------------------
// The entrypoint.
// ---------------------------------------------------------------------------

pub fn compile_with(
    ctx: &mut PlanCtx,
    sel: &Select,
    parent: Option<&Scope>,
    base_offset: usize,
    correlated_out: Option<&Cell<bool>>,
    correlated_cols_out: Option<&RefCell<Vec<usize>>>,
    nondet_out: Option<&Cell<bool>>,
) -> Result<Relation> {
    let with = sel
        .with
        .as_ref()
        .expect("compile_with requires a leading WITH clause");

    // Registered CTEs are visible until this guard drops (end of body compilation, i.e. after
    // the tail `compile_body` returns). Shares the ONE registration path with the DML compilers
    // so the two cannot drift: `register_with` is exactly this `CteScopeGuard` + per-CTE
    // `register_cte` loop, returning the live guard.
    let _guard = register_with(ctx, with)?;

    // Compile the body — the SELECT minus its leading `WITH`. `compile_body` asserts the
    // WITH was already consumed, so hand it a copy with `with: None`; the CTEs stay
    // visible via the scope stack. `parent` + `base_offset` + the collectors are threaded
    // verbatim so a correlated WITH subquery binds its own sources after the outer row and
    // reports its outer references exactly like a non-WITH one; each core's ORDER BY /
    // LIMIT rides along in the core.
    let body = Select {
        with: None,
        body: sel.body.clone(),
        settings: Vec::new(),
    };
    compile_body(
        ctx,
        &body,
        parent,
        base_offset,
        correlated_out,
        correlated_cols_out,
        nondet_out,
        None,
    )
}

pub(crate) fn register_with(ctx: &mut PlanCtx, with: &With) -> Result<CteScopeGuard> {
    let guard = CteScopeGuard::new();
    for cte in &with.ctes {
        register_cte(ctx, cte, with.recursive)?;
    }
    Ok(guard)
}

// ---------------------------------------------------------------------------
// Registering one CTE.
// ---------------------------------------------------------------------------

/**
 * Register one CTE into `ctx.ctes` and the CTE scope: compute its output schema
 * (honoring an explicit `WITH t(a,b) AS …` column list), compile its body, and record
 * a scope entry mapping its name to the registered plan.
 *
 * a CTE sees its own name only under `WITH RECURSIVE` (`recursive`),
 * and is recursive when its body is a `UNION ALL` some recursive part of which
 * references it ([`register_recursive`]). A recursive CTE compiles to a
 * [`CtePlan::Recursive`]; every other CTE to a [`CtePlan::Materialized`]. Without
 * `RECURSIVE`, the CTE's name in its own body names a table, or another CTE in scope.
 *
 * # Errors
 *
 * * `COLUMN_COUNT_MISMATCH` - an operand's width differs from the CTE's width, or an
 *   explicit column list has the wrong length (see [`cte_schema`]).
 * * `UNSUPPORTED_FEATURE` - under `WITH RECURSIVE`, the body references the CTE but
 *   joins its selects with a set operator other than `UNION ALL`.
 * * `NO_COMMON_TYPE` / `CANNOT_CONVERT_TYPE` - see [`register_recursive`].
 * * `INTERNAL_ERROR` - an ordinary CTE's compiled width disagrees with its derived
 *   schema.
 * * Any error compiling a CTE body propagates unchanged.
 */
fn register_cte(ctx: &mut PlanCtx, cte: &Cte, recursive: bool) -> Result<()> {
    let columns = cte_schema(ctx.catalog, cte, &ctx.input_resources)?;
    let column_count = columns.len();

    // While an ordinary body compiles under `WITH RECURSIVE`, a body whose root operator
    // is not `UNION ALL` keeps the CTE's name visible as an error, as the engine refuses
    // such a recursion rather than reading a table of that name.
    let mut forbidden = None;
    if recursive {
        match recursion_shape(&cte.select) {
            RecursionShape::Union { distinct, operands } => {
                if register_recursive(ctx, cte, &columns, &operands, distinct)? {
                    return Ok(());
                }
            }
            RecursionShape::Other(op) => forbidden = Some(op),
            RecursionShape::Single => {}
        }
    }

    // An ordinary CTE: compile the full body (its own ORDER BY / LIMIT and any nested
    // `WITH` included). `compile_select` re-enters the WITH dispatch for a nested `WITH`,
    // extending the scope stack for the inner body only.
    let restore = cte_scope_len();
    if let Some(op) = forbidden {
        push_cte_entry(CteEntry::new(
            cte.name.clone(),
            columns.clone(),
            CteLeaf::Forbidden(op),
        ));
    }
    let rel = compile_select(ctx, &cte.select);
    truncate_cte_scope(restore);
    let rel = rel?;
    // Phase-1 schema width (`derived_schema`) must equal the compiled body width; any
    // explicit column-list arity mismatch was already caught by `cte_schema`, so a
    // disagreement here is an internal derived-vs-compiled bug, not user error.
    if rel.names.len() != column_count {
        return Err(Error::internal(format!(
            "common table expression \"{}\" schema has {} columns but its body compiled to {}",
            cte.name,
            column_count,
            rel.names.len()
        )));
    }
    let columns = with_types(columns, rel.types);
    let id = ctx.ctes.len();
    ctx.ctes.push(CtePlan::Materialized {
        name: cte.name.clone(),
        column_count,
        body: rel.node,
    });
    push_cte_entry(CteEntry::new(cte.name.clone(), columns, CteLeaf::Scan(id)));
    Ok(())
}

/**
 * Inline an ordinary CTE referenced exactly once, before parallel planning. Multiple
 * references retain one materialized evaluation; recursive plans are never rewritten.
 */
pub(crate) fn inline_single_use(plan: &mut Plan) {
    let mut references = vec![0usize; plan.ctes.len()];
    count_references(&plan.root, &mut references);
    for cte in &plan.ctes {
        match cte {
            CtePlan::Materialized { body, .. } => count_references(body, &mut references),
            CtePlan::Recursive { seed, step, .. } => {
                count_references(seed, &mut references);
                // `step` runs once per recursion round; count its CTE references twice so
                // any CTE it reads stays materialized rather than re-running each round.
                count_references(step, &mut references);
                count_references(step, &mut references);
            }
        }
    }
    for subquery in &plan.subqueries {
        count_references(&subquery.plan, &mut references);
    }
    // Triggers may execute multiple times across rows; mark any CTE referenced inside a
    // trigger twice so it stays materialized rather than being single-use inlined.
    for trig in &plan.triggers {
        crate::compile::trigger::visit_trigger_actions(&trig.body, &mut |node| {
            count_references(node, &mut references);
            count_references(node, &mut references);
        });
    }
    let bodies = plan
        .ctes
        .iter()
        .zip(references)
        .map(|(cte, count)| match cte {
            CtePlan::Materialized { body, .. } if count == 1 => Some(body.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    if bodies.iter().all(Option::is_none) {
        return;
    }
    inline_references(&mut plan.root, &bodies);
    for cte in &mut plan.ctes {
        match cte {
            CtePlan::Materialized { body, .. } => inline_references(body, &bodies),
            CtePlan::Recursive { seed, .. } => {
                inline_references(seed, &bodies);
            }
        }
    }
    for subquery in &mut plan.subqueries {
        if !subquery.correlated {
            inline_references(&mut subquery.plan, &bodies);
        }
    }
}

fn count_references(node: &PlanNode, references: &mut [usize]) {
    match node {
        PlanNode::CteScan { id, .. } => {
            if let Some(count) = references.get_mut(*id) {
                *count = count.saturating_add(1);
            }
        }
        PlanNode::Filter { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => count_references(input, references),
        PlanNode::DistinctOn(d) => count_references(&d.input, references),
        PlanNode::LimitBy(lb) => count_references(&lb.input, references),
        PlanNode::Fill(fill) => count_references(&fill.input, references),
        PlanNode::Unpivot(u) => count_references(&u.input, references),
        PlanNode::Aggregate(aggregate) => count_references(&aggregate.input, references),
        PlanNode::Window(window) => count_references(&window.input, references),
        PlanNode::Join(join) => {
            count_references(&join.left, references);
            count_references(&join.right, references);
        }
        PlanNode::LateralJoin(lj) => {
            count_references(&lj.left, references);
            if let crate::LateralRight::Subquery(sub) = &lj.right {
                // `LateralRight::Subquery` runs per left row with a non-empty outer
                // prefix; count its CTE references twice so single-use inlining keeps
                // `CteScan` (which caches the materialized body and prepends `outer`).
                count_references(sub, references);
                count_references(sub, references);
            }
        }
        PlanNode::SetOp(set) => {
            count_references(&set.left, references);
            count_references(&set.right, references);
        }
        PlanNode::Insert(insert) => {
            count_references(&insert.source, references);
            for mv in &insert.mv_plans {
                count_insert_references(&mv.insert, references);
            }
        }
        PlanNode::InsertFunction(insert) => count_references(&insert.source, references),
        PlanNode::Update(update) => count_references(&update.input, references),
        PlanNode::Delete(delete) => count_references(&delete.input, references),
        PlanNode::Merge(merge) => {
            count_references(&merge.input, references);
            for mv in &merge.mv_plans {
                count_insert_references(&mv.insert, references);
            }
        }
        PlanNode::Explain { probes, .. } => {
            for probe in probes {
                count_references(probe, references);
            }
        }
        PlanNode::ExplainAnalyze(ea) => count_references(&ea.inner, references),
        PlanNode::SeqScan(_)
        | PlanNode::SortingKeyScan(_)
        | PlanNode::SystemTableScan(_)
        | PlanNode::TableFunctionScan(_)
        | PlanNode::Input { .. }
        | PlanNode::InsertedBatch { .. }
        | PlanNode::ExchangeScan { .. }
        | PlanNode::Values { .. }
        | PlanNode::SingleRow
        | PlanNode::RecursiveScan { .. } => {}
    }
}

fn count_insert_references(insert: &crate::plan::Insert, references: &mut [usize]) {
    count_references(&insert.source, references);
    for mv in &insert.mv_plans {
        count_insert_references(&mv.insert, references);
    }
}

fn inline_references(node: &mut PlanNode, bodies: &[Option<PlanNode>]) {
    let mut hops = 0usize;
    while let PlanNode::CteScan { id, .. } = node
        && hops < bodies.len()
        && let Some(Some(body)) = bodies.get(*id)
    {
        *node = body.clone();
        hops += 1;
    }
    match node {
        PlanNode::Filter { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => inline_references(input, bodies),
        PlanNode::DistinctOn(d) => inline_references(&mut d.input, bodies),
        PlanNode::LimitBy(lb) => inline_references(&mut lb.input, bodies),
        PlanNode::Fill(fill) => inline_references(&mut fill.input, bodies),
        PlanNode::Unpivot(u) => inline_references(&mut u.input, bodies),
        PlanNode::Aggregate(aggregate) => inline_references(&mut aggregate.input, bodies),
        PlanNode::Window(window) => inline_references(&mut window.input, bodies),
        PlanNode::Join(join) => {
            inline_references(&mut join.left, bodies);
            inline_references(&mut join.right, bodies);
        }
        PlanNode::LateralJoin(lj) => {
            inline_references(&mut lj.left, bodies);
            // Do not inline base-0 CTE bodies into `LateralRight::Subquery`: it runs
            // with an outer prefix, so `CteScan` must stay intact to prepend `outer`.
        }
        PlanNode::SetOp(set) => {
            inline_references(&mut set.left, bodies);
            inline_references(&mut set.right, bodies);
        }
        PlanNode::Insert(insert) => {
            inline_references(&mut insert.source, bodies);
            for mv in &mut insert.mv_plans {
                inline_insert_references(&mut mv.insert, bodies);
            }
        }
        PlanNode::InsertFunction(insert) => inline_references(&mut insert.source, bodies),
        PlanNode::Update(update) => inline_references(&mut update.input, bodies),
        PlanNode::Delete(delete) => inline_references(&mut delete.input, bodies),
        PlanNode::Merge(merge) => {
            inline_references(&mut merge.input, bodies);
            for mv in &mut merge.mv_plans {
                inline_insert_references(&mut mv.insert, bodies);
            }
        }
        PlanNode::Explain { probes, .. } => {
            for probe in probes {
                inline_references(probe, bodies);
            }
        }
        PlanNode::ExplainAnalyze(ea) => inline_references(&mut ea.inner, bodies),
        PlanNode::SeqScan(_)
        | PlanNode::SortingKeyScan(_)
        | PlanNode::SystemTableScan(_)
        | PlanNode::TableFunctionScan(_)
        | PlanNode::Input { .. }
        | PlanNode::InsertedBatch { .. }
        | PlanNode::ExchangeScan { .. }
        | PlanNode::Values { .. }
        | PlanNode::SingleRow
        | PlanNode::CteScan { .. }
        | PlanNode::RecursiveScan { .. } => {}
    }
}

fn inline_insert_references(insert: &mut crate::plan::Insert, bodies: &[Option<PlanNode>]) {
    inline_references(&mut insert.source, bodies);
    for mv in &mut insert.mv_plans {
        inline_insert_references(&mut mv.insert, bodies);
    }
}

/**
 * Register the `WITH RECURSIVE` CTE `cte`, whose body is the `UNION ALL` of `operands`,
 * as a recursive CTE when its recursive part references it.
 *
 * the first operand is the initial part, which does not see the CTE's
 * name, and the `UNION ALL` of all the others is the recursive part, run once a round
 * over the rows of the previous round (the CTE's working table). A recursive part may
 * reference the working table any number of times, in its FROM, its subqueries, or a
 * nested `WITH`.
 *
 * Each select of a recursive CTE has its own ORDER BY / LIMIT: the
 * initial part's apply to its rows once, and a recursive part's to the rows it produces
 * in each round, so `SELECT x + 1 FROM t ORDER BY x DESC LIMIT 1` takes one row a round
 * and does not end the recursion. A query bounds the recursion from outside
 * (`SELECT x FROM t LIMIT 10`): the fixpoint is produced lazily, so the outer `LIMIT`
 * stops it.
 *
 * The CTE's column types are a fixpoint: start from the initial part's
 * types, compile the recursive part over them, take the strict least supertype of the
 * two, and repeat until it stops changing (`SELECT 1 UNION ALL SELECT x + 1 FROM t`
 * widens `UInt8` to `UInt64`). Both parts' columns are converted to those types, so the
 * working table holds values of them.
 *
 * # Returns
 *
 * `true` when the CTE is registered as recursive; `false`, with `ctx` and the CTE scope
 * as they were, when no recursive part references it, so the caller registers it as an
 * ordinary CTE.
 *
 * # Errors
 *
 * * `COLUMN_COUNT_MISMATCH` - a part's width differs from the CTE's width.
 * * `NO_COMMON_TYPE` - a column's types in the two parts have no common type.
 * * `CANNOT_CONVERT_TYPE` - a part's column has no conversion to the CTE's type.
 * * Every error compiling a part, or the body's own `WITH`.
 */
fn register_recursive(
    ctx: &mut PlanCtx,
    cte: &Cte,
    columns: &[SynthCol],
    operands: &[&SelectBody],
    distinct: bool,
) -> Result<bool> {
    let sp = ctx.savepoint();
    // The body's own `WITH` (`WITH RECURSIVE r AS (WITH c AS (…) SELECT … UNION ALL …)`)
    // is visible to both parts.
    let inner_with = match &cte.select.with {
        Some(with) => Some(register_with(ctx, with)?),
        None => None,
    };
    let seed = compile_part(ctx, operands[0])?;
    check_arm_width(&cte.name, seed.names.len(), columns.len())?;
    let step_body = union_all(&operands[1..]);
    let Some((step, types)) =
        compile_recursive_step(ctx, cte, &step_body, columns, seed.types.clone())?
    else {
        drop(inner_with);
        ctx.restore(sp);
        return Ok(false);
    };
    drop(inner_with);
    let seed = convert_columns(seed.node, &seed.types, &types, CastMode::Cast)?;
    let id = ctx.ctes.len();
    ctx.ctes.push(CtePlan::Recursive {
        name: cte.name.clone(),
        column_count: columns.len(),
        seed,
        step,
        distinct,
    });
    push_cte_entry(CteEntry::new(
        cte.name.clone(),
        with_types(columns.to_vec(), types),
        CteLeaf::Scan(id),
    ));
    Ok(true)
}

fn cte_schema(
    catalog: &dyn coordinator_catalog::Catalog,
    cte: &Cte,
    resources: &std::sync::Arc<coordinator_functions::TableFunctionBindResources>,
) -> Result<Vec<SynthCol>> {
    let base = derived_schema_with(catalog, &cte.select, false, 0, resources)?;
    match &cte.columns {
        None => Ok(base),
        Some(list) => {
            if list.len() != base.len() {
                return Err(Error::new(
                    ErrorCode::ColumnCountMismatch,
                    format!(
                        "table {} has {} values for {} columns",
                        cte.name,
                        base.len(),
                        list.len()
                    ),
                ));
            }
            Ok(list
                .iter()
                .zip(base)
                .map(|(name, col)| SynthCol {
                    name: name.clone(),
                    ..col
                })
                .collect())
        }
    }
}

/** The most recursive-select compiles the type fixpoint of a recursive CTE runs. */
const MAX_RECURSIVE_TYPE_ROUNDS: usize = 16;

/**
 * Compile a recursive CTE's recursive part `step_body` and find the CTE's column types
 * by the fixpoint described at [`register_recursive`]: each round makes the CTE visible
 * as its own working table with the current types (a self-reference lowers to
 * `RecursiveScan`), compiles the step, and widens the types to the strict least
 * supertype of the current and the step's. A round that changes the types rolls its
 * compile back ([`PlanCtx::savepoint`]) and runs again; the round that changes nothing
 * is kept, its columns converted to the types. Each round only widens, and without a
 * `Variant` a column widens only a few times, so the types settle within a few rounds.
 *
 * # Returns
 *
 * The kept compile of the step and the CTE's column types, or `None`, with the step's
 * compile rolled back, when the step does not reference the CTE.
 *
 * # Errors
 *
 * * `COLUMN_COUNT_MISMATCH` - the step's width differs from the CTE's.
 * * `NO_COMMON_TYPE` - a column's current and step types have no common type.
 * * `CANNOT_CONVERT_TYPE` - a step column has no conversion to the CTE's type.
 * * `INTERNAL_ERROR` - the types still change after [`MAX_RECURSIVE_TYPE_ROUNDS`]
 *   rounds, which the widening rules do not allow.
 * * Every error compiling the step.
 */
fn compile_recursive_step(
    ctx: &mut PlanCtx,
    cte: &Cte,
    step_body: &SelectBody,
    columns: &[SynthCol],
    seed_types: Vec<DataType>,
) -> Result<Option<(PlanNode, Vec<DataType>)>> {
    let mut types = seed_types;
    for _ in 0..MAX_RECURSIVE_TYPE_ROUNDS {
        let sp = ctx.savepoint();
        let restore = cte_scope_len();
        push_cte_entry(CteEntry::new(
            cte.name.clone(),
            with_types(columns.to_vec(), types.clone()),
            CteLeaf::Recursive,
        ));
        let step_result = compile_part(ctx, step_body);
        let referenced = entry_used(restore);
        truncate_cte_scope(restore);
        let step = step_result?;
        if !referenced {
            ctx.restore(sp);
            return Ok(None);
        }
        check_arm_width(&cte.name, step.names.len(), columns.len())?;
        let widened = types
            .iter()
            .zip(&step.types)
            .map(|(t, s)| least_supertype(&[t.clone(), s.clone()], SupertypeMode::Strict))
            .collect::<Result<Vec<_>>>()?;
        if widened == types {
            let node = convert_columns(step.node, &step.types, &types, CastMode::Cast)?;
            return Ok(Some((node, types)));
        }
        ctx.restore(sp);
        types = widened;
    }
    Err(Error::internal(format!(
        "the column types of the recursive common table expression \"{}\" did not settle",
        cte.name
    )))
}

/** `columns` with their types replaced by `types`, column by column. */
fn with_types(columns: Vec<SynthCol>, types: Vec<DataType>) -> Vec<SynthCol> {
    columns
        .into_iter()
        .zip(types)
        .map(|(col, data_type)| SynthCol { data_type, ..col })
        .collect()
}

/**
 * Compile one part (the initial or the recursive part) of a recursive CTE as a
 * standalone body: no enclosing scope (a CTE body never correlates to the outer query)
 * and register base 0. Each of its selects keeps its own ORDER BY / LIMIT, which a
 * recursive part applies in every round.
 *
 * # Errors
 *
 * Every error compiling the part propagates unchanged.
 */
fn compile_part(ctx: &mut PlanCtx, body: &SelectBody) -> Result<Relation> {
    compile_operand(ctx, body, None, 0, None, None, None, None)
}

/**
 * A recursive CTE part's compiled width must equal the CTE's declared width: the
 * initial and the recursive part have the same number of result columns.
 *
 * # Errors
 *
 * `COLUMN_COUNT_MISMATCH` when `got != want`.
 */
fn check_arm_width(name: &str, got: usize, want: usize) -> Result<()> {
    if got != want {
        return Err(Error::new(
            ErrorCode::ColumnCountMismatch,
            format!(
                "SELECTs to the left and right of a compound in the CTE \"{name}\" \
             do not have the same number of result columns"
            ),
        ));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Recursion detection: split a `UNION ALL` body into its operands.
// ---------------------------------------------------------------------------

/** How a `WITH RECURSIVE` CTE's body is built, as [`recursion_shape`] finds it. */
enum RecursionShape<'a> {
    /** One select, with no set operator: it cannot reference itself. */
    Single,
    /** A compound whose root operator is neither `UNION ALL` nor `UNION DISTINCT`. */
    Other(CompoundOp),
    /** The operands of the root `UNION ALL` or `UNION DISTINCT` chain, in source order. */
    Union {
        distinct: bool,
        operands: Vec<&'a SelectBody>,
    },
}

/**
 * The shape of `select`'s body for recursion. A `UNION ALL` or `UNION DISTINCT` chain is
 * flattened through parentheses: `(a UNION ALL b) UNION ALL c` and
 * `a UNION ALL (b UNION ALL c)` both have the operands `a`, `b`, `c`. A parenthesized
 * query with its own `WITH` stays one operand, as its CTEs scope over it alone.
 */
fn recursion_shape(select: &Select) -> RecursionShape<'_> {
    match unparenthesize(&select.body) {
        root @ SelectBody::Compound {
            op: root_op @ (CompoundOp::UnionAll | CompoundOp::UnionDistinct),
            ..
        } => {
            let distinct = *root_op == CompoundOp::UnionDistinct;
            let mut operands = Vec::new();
            // Depth-first, left operand first, so the operands come in source order.
            let mut pending = vec![root];
            while let Some(node) = pending.pop() {
                match unparenthesize(node) {
                    SelectBody::Compound { op, left, right } if op == root_op => {
                        pending.push(right);
                        pending.push(left);
                    }
                    operand => operands.push(operand),
                }
            }
            RecursionShape::Union { distinct, operands }
        }
        SelectBody::Compound { op, .. } => RecursionShape::Other(*op),
        _ => RecursionShape::Single,
    }
}

/** `body` with the parentheses of a query without its own `WITH` taken off. */
fn unparenthesize(mut body: &SelectBody) -> &SelectBody {
    while let SelectBody::Paren(inner) = body {
        if inner.with.is_some() {
            break;
        }
        body = &inner.body;
    }
    body
}

/** The `UNION ALL` of `operands` (at least one), left-associative, cloned. */
fn union_all(operands: &[&SelectBody]) -> SelectBody {
    let mut body = operands[0].clone();
    for operand in &operands[1..] {
        body = SelectBody::Compound {
            op: CompoundOp::UnionAll,
            left: Box::new(body),
            right: Box::new((*operand).clone()),
        };
    }
    body
}
