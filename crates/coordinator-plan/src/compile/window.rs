/*!
 * Window-function binding and the `Window` operator insertion.
 *
 * A window call `f(args) [FILTER (WHERE …)] OVER (PARTITION BY … ORDER BY … frame)`
 * runs AFTER the row source (FROM + WHERE) and BEFORE the projection, appending one
 * column per call to the input row. The pipeline the SELECT orchestrator assembles is:
 *
 * ```text
 * input (FROM + WHERE) → [Window if any window calls] → Project → Distinct → Sort → Limit
 * ```
 *
 * [`bind_window_function`] is the binder hook (called from [`crate::bind::expr`] when a
 * function call carries an `OVER`): it maps the call to a [`WindowFuncKind`], binds its
 * arguments / `PARTITION BY` / `ORDER BY` / frame against the PRE-window input row,
 * collects a [`WindowFunc`] into the scope's [`Windowing`] context, and hands back a
 * provisional `Column(RESULT_BASE + k)`. Output assembly moves it to the register the
 * operator appends for the k-th collected function (mirroring how an aggregate call
 * resolves to its post-aggregate result register). [`wrap_window_if_any`] then drops the
 * [`PlanNode::Window`] node in between, once every projection and ORDER BY window call
 * has been collected.
 *
 * # Coverage
 *
 * All documented window functions bind here: the fold-based aggregates
 * (`sum`/`count`/…), the ranking functions (`row_number`/`rank`/`dense_rank`/
 * `percent_rank`/`cume_dist`), `ntile`, the offset functions (`lag`/`lead` and their
 * frame-relative `lagInFrame`/`leadInFrame` forms), and the value functions
 * (`first_value`/`last_value`/`nth_value`), `nonNegativeDerivative`, plus explicit
 * `ROWS`/`RANGE`/`GROUPS` frames, named windows, and window chaining
 * (`OVER (base …)`). The plan this emits is the sole contract with the executor's
 * window operator (`coordinator-exec`), which computes each kind/frame; the binder only
 * describes them.
 */

use coordinator_expr::EvalExpr;
use coordinator_sql::{
    Expr, FrameBound as AstFrameBound, FrameExclude as AstFrameExclude,
    FrameUnits as AstFrameUnits, FunctionArgs, Literal, NullTreatment, OverClause,
    WindowFrame as AstWindowFrame, WindowSpec,
};
use coordinator_types::{
    DataType, Error, ErrorCode, Result, SupertypeMode, Value, least_supertype,
};

use crate::bind::expr::{aggregate_call, bind_sort_key, validate_aggregate_arguments};
use crate::bind::operators::convert;
use crate::bind::{Bound, Scope, Windowing, bind_expr, bind_typed};
use crate::compile::aggregate::resolve_output_aliases;
use crate::plan::{PlanNode, Window, WindowFunc};
use crate::plan_ctx::PlanCtx;
use crate::window::{FrameBound, FrameExclude, FrameUnits, WindowFrame, WindowFuncKind};

/**
 * Bind a window-function call (`f(...) OVER (...)`), collecting a [`WindowFunc`] and
 * returning the register of the column the [`PlanNode::Window`] operator appends for
 * it. The binder routes here from `bind_function` whenever a function call has an
 * `OVER` clause.
 *
 * # Arguments
 *
 * * `scope` - The binding scope; must carry a windowing context (the SELECT list or
 *   ORDER BY), which collects the [`WindowFunc`] and names the window-clause windows.
 * * `name` - The function name as written; used for lookup and in error messages.
 * * `distinct` / `args` / `filter` - The call's `DISTINCT` flag, argument
 *   list, and `FILTER (WHERE …)`.
 * * `over` - The `OVER` target: an inline spec or a window name.
 *
 * # Returns
 *
 * A provisional `Column(RESULT_BASE + k)`, relocated to `Column(input_width + k)` by
 * output assembly, where `k` is this call's position among the collected functions. Its
 * type is `UInt64` for `row_number`,
 * `rank`, `dense_rank`, and `ntile`; `Float64` for `percent_rank`, `cume_dist`, and
 * `nonNegativeDerivative`; the
 * first argument's type for `lag`, `lead`, `first_value`, `last_value`, and `nth_value`
 * (a row outside the frame reads that type's default under the engine's rules); and an
 * aggregate's own result type for an aggregate over a window.
 *
 * # Errors
 *
 * * `FUNCTION_MISUSE` - the scope has no windowing context (`misuse of window function
 *   <name>()`), or the call has `DISTINCT`.
 * * `UNKNOWN_WINDOW`, `CIRCULAR_REFERENCE`, or `INVALID_DEFINITION` - an unknown window
 *   name, a circular base chain, or a chaining-rule violation (see `resolve_chain`).
 * * The errors of `bind_window_kind` for an invalid call.
 * * `INVALID_DEFINITION` - a frame breaks the boundary rules (see `validate_frame`).
 * * Every binder error from an argument, partition key, ordering term, or frame offset
 *   propagates unchanged.
 */
#[allow(clippy::too_many_arguments)]
pub fn bind_window_function(
    scope: &Scope,
    ctx: &mut PlanCtx,
    name: &str,
    params: &[Literal],
    distinct: bool,
    args: &FunctionArgs,
    null_treatment: Option<NullTreatment>,
    filter: &Option<Box<Expr>>,
    over: &OverClause,
) -> Result<Bound> {
    // A window function is only valid in a windowing context: the SELECT list or ORDER
    // BY of a query, OR the post-GROUP-BY projection of an aggregated query (which binds
    // the window over the aggregate's output row — see `compile::aggregate`). In
    // WHERE / GROUP BY / HAVING / ON — including an aggregated query's GROUP BY keys and
    // HAVING, which bind through a windowing-stripped scope — the scope carries no
    // windowing context, so this is a loud error, never a mis-bind.
    let windowing = scope.windowing.ok_or_else(|| {
        Error::new(
            ErrorCode::FunctionMisuse,
            format!("misuse of window function {name}()"),
        )
    })?;

    // Resolve the OVER target to a concrete, base-resolved window spec (a named
    // window, an inline spec, or a chain extending a base window).
    let mut spec = effective_spec(over, windowing)?;

    // Arguments / in-argument ORDER BY / FILTER / PARTITION BY / window ORDER BY / frame all
    // read the PRE-window input row and must not collect a nested window function, so bind
    // through a windowing-stripped scope. SELECT-list aliases are expanded first, with real
    // input columns taking precedence. Bind in SOURCE order so subquery ids follow the text.
    let inner = scope.without_windowing();
    let (args, filter) = resolve_window_aliases(&inner, windowing, args, filter, &mut spec)?;
    let (kind, ty) = bind_window_kind(
        &inner,
        ctx,
        name,
        params,
        distinct,
        &args,
        null_treatment,
        &filter,
    )?;

    let mut partition_by = Vec::with_capacity(spec.partition_by.len());
    let mut partition_collations = Vec::with_capacity(spec.partition_by.len());
    let mut partition_types = Vec::with_capacity(spec.partition_by.len());
    for p in &spec.partition_by {
        // Partition keys inherit column collation just like GROUP BY keys.
        partition_collations.push(crate::bind::scope::expr_collation(&inner, p)?);
        let key = bind_typed(&inner, ctx, p)?;
        partition_by.push(key.expr);
        partition_types.push(key.ty);
    }
    let mut order_by = Vec::with_capacity(spec.order_by.len());
    for term in &spec.order_by {
        order_by.push(bind_sort_key(&inner, ctx, term)?);
    }
    let frame = bind_frame(&inner, ctx, spec.frame.as_ref())?;
    // Validate every frame before planning, including functions that do not inspect it.
    validate_frame(&frame, order_by.len())?;

    let wf = WindowFunc {
        kind,
        return_type: ty.clone(),
        partition_by,
        partition_collations,
        partition_types,
        order_by,
        frame,
    };
    let mut funcs = windowing.functions.borrow_mut();
    let idx = funcs.len();
    funcs.push(wf);
    // Keep provisional results disjoint from expansion registers. `compile::select`
    // relocates them into the physical row after every expansion has been collected.
    let register = Windowing::RESULT_BASE + idx;
    windowing.result_columns.borrow_mut().push(register);
    Ok(Bound::new(EvalExpr::Column(register), ty))
}

/**
 * Wrap `input` in a [`PlanNode::Window`] iff the scope's windowing context collected
 * any window functions. Called once, after the projection and ORDER BY are bound and
 * their result references have been relocated behind expansion columns. A query with
 * no window calls (or no windowing context) is returned unchanged.
 */
pub fn wrap_window_if_any(scope: &Scope, input: PlanNode) -> PlanNode {
    if let Some(w) = scope.windowing {
        let funcs = std::mem::take(&mut *w.functions.borrow_mut());
        if !funcs.is_empty() {
            return PlanNode::Window(Window {
                input: Box::new(input),
                functions: funcs,
            });
        }
    }
    input
}

/** Expand SELECT-list aliases throughout a window call before binding its input expressions. */
fn resolve_window_aliases(
    inner: &Scope,
    windowing: &Windowing,
    args: &FunctionArgs,
    filter: &Option<Box<Expr>>,
    spec: &mut WindowSpec,
) -> Result<(FunctionArgs, Option<Box<Expr>>)> {
    let resolve = |expr: &Expr| {
        resolve_output_aliases(expr, inner, windowing.output_names, windowing.output_asts)
    };
    let args = match args {
        FunctionArgs::List(items) => {
            FunctionArgs::List(items.iter().map(&resolve).collect::<Result<Vec<_>>>()?)
        }
        _ => args.clone(),
    };
    let filter = filter
        .as_ref()
        .map(|expr| resolve(expr).map(Box::new))
        .transpose()?;
    for expr in &mut spec.partition_by {
        *expr = resolve(expr)?;
    }
    for term in &mut spec.order_by {
        term.expr = resolve(&term.expr)?;
    }
    if let Some(frame) = &mut spec.frame {
        resolve_frame_aliases(&mut frame.start, &resolve)?;
        if let Some(end) = &mut frame.end {
            resolve_frame_aliases(end, &resolve)?;
        }
    }
    Ok((args, filter))
}

/** Expand aliases in the offset expression of one window frame boundary. */
fn resolve_frame_aliases(
    bound: &mut AstFrameBound,
    resolve: &impl Fn(&Expr) -> Result<Expr>,
) -> Result<()> {
    match bound {
        AstFrameBound::Preceding(expr) | AstFrameBound::Following(expr) => {
            **expr = resolve(expr)?;
        }
        _ => {}
    }
    Ok(())
}

/**
 * Map a window call to its implementation and result type. Arguments and FILTER
 * bind against the pre-window input. Dedicated ranking, offset, and value functions
 * resolve here; all other names resolve through the aggregate registry.
 *
 * # Errors
 *
 * `FUNCTION_MISUSE` for FILTER or DISTINCT on a dedicated window function, or a
 * scalar used as a window. Function lookup, argument type, and binding errors retain
 * their original codes.
 */
#[allow(clippy::too_many_arguments)]
fn bind_window_kind(
    inner: &Scope,
    ctx: &mut PlanCtx,
    name: &str,
    params: &[Literal],
    distinct: bool,
    args: &FunctionArgs,
    null_treatment: Option<NullTreatment>,
    filter: &Option<Box<Expr>>,
) -> Result<(WindowFuncKind, DataType)> {
    // `first_value(x) {IGNORE|RESPECT} NULLS OVER (...)` and `last_value(x) {IGNORE|RESPECT}
    // NULLS OVER (...)` route to dedicated value navigation kinds so RESPECT NULLS preserves
    // NULLs and IGNORE NULLS skips them explicitly. Without an explicit null-treatment clause
    // they keep using the aggregate path (preserving FILTER and historical default semantics).
    if let Some(nt) = null_treatment {
        let lower = name.to_ascii_lowercase();
        if matches!(lower.as_str(), "first_value" | "last_value") {
            if !params.is_empty() {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("window function {name} does not take aggregate parameters"),
                ));
            }
            if distinct {
                return Err(Error::new(
                    ErrorCode::FunctionMisuse,
                    "DISTINCT requires an aggregate function",
                ));
            }
            if filter.is_some() {
                return Err(Error::new(
                    ErrorCode::FunctionMisuse,
                    "FILTER clause may only be used with aggregate window functions",
                ));
            }
            let list: &[Expr] = match args {
                FunctionArgs::List(l) if l.len() == 1 => l.as_slice(),
                _ => return Err(wrong_args(name)),
            };
            let Bound { expr, ty, .. } = bind_typed(inner, ctx, &list[0])?;
            let default = ty.default_value();
            let ignore_nulls = matches!(nt, NullTreatment::IgnoreNulls);
            let kind = if lower == "first_value" {
                WindowFuncKind::FirstValue {
                    expr,
                    default,
                    ignore_nulls,
                }
            } else {
                WindowFuncKind::LastValue {
                    expr,
                    default,
                    ignore_nulls,
                }
            };
            return Ok((kind, ty));
        }
    }

    if let Some(spec) = crate::window_functions::resolve(name) {
        if !params.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("window function {name} does not take aggregate parameters"),
            ));
        }
        if distinct {
            return Err(Error::new(
                ErrorCode::FunctionMisuse,
                "DISTINCT requires an aggregate function",
            ));
        }
        // FILTER is only valid on aggregate window functions.
        if filter.is_some() {
            return Err(Error::new(
                ErrorCode::FunctionMisuse,
                "FILTER clause may only be used with aggregate window functions",
            ));
        }
        return bind_dedicated_window_kind(inner, ctx, &spec, name, args, null_treatment);
    }

    if null_treatment.is_some() {
        return Err(Error::new(
            ErrorCode::FunctionMisuse,
            format!(
                "IGNORE/RESPECT NULLS is only supported on first_value, last_value, nth_value, lag, and lead window functions, not {name}()"
            ),
        ));
    }

    // A known scalar used as a window is misuse; an unknown name retains its
    // lookup error instead of being reported as an existing window function.
    if !is_aggregate_window(ctx, name, args) {
        if ctx.registry.is_known(name) {
            return Err(Error::new(
                ErrorCode::FunctionMisuse,
                format!("{name}() may not be used as a window function"),
            ));
        }
        // Unknown to both namespaces: the aggregate resolver's verbatim "Unknown function"
        // (an unknown name never resolves, so the Ok arm is unreachable and defensively
        // maps to the same misuse error rather than panicking).
        return match ctx.registry.resolve_aggregate(name, arg_count(args)) {
            Err(e) => Err(e),
            Ok(_) => Err(Error::new(
                ErrorCode::FunctionMisuse,
                format!("{name}() may not be used as a window function"),
            )),
        };
    }
    let typed_args = bind_arg_list(inner, ctx, args)?;
    validate_aggregate_arguments(name, distinct, args)?;
    let bound_filter = match filter {
        Some(fe) => Some(bind_typed(inner, ctx, fe)?),
        None => None,
    };
    // DISTINCT window aggregates inherit column collations of their arguments.
    let arg_collations = match args {
        FunctionArgs::List(items) => items
            .iter()
            .map(|it| crate::bind::scope::expr_collation(inner, it))
            .collect::<Result<Vec<_>>>()?,
        _ => Vec::new(),
    };
    let (call, ty) = if let Some(udf) = ctx.catalog.user_function(name)?.cloned()
        && udf.is_aggregate()
    {
        crate::bind::user_function::bind_user_aggregate(
            ctx,
            &udf,
            params,
            distinct,
            typed_args,
            bound_filter,
            arg_collations,
            Vec::new(),
        )?
    } else {
        aggregate_call(
            ctx.registry,
            name,
            params,
            distinct,
            typed_args,
            bound_filter,
            arg_collations,
        )?
    };
    Ok((WindowFuncKind::Aggregate(call), ty))
}

/**
 * Build the plan kind and result type of a registered dedicated window function.
 * Arguments bind in source order; the spec owns arity and the computation family.
 *
 * # Errors
 *
 * `WRONG_ARGUMENT_COUNT` for `*` or a count outside the spec, and the ordinary argument
 * type/default errors of the selected computation family.
 */
fn bind_dedicated_window_kind(
    inner: &Scope,
    ctx: &mut PlanCtx,
    spec: &crate::window_functions::WindowFunctionSpec,
    orig: &str,
    args: &FunctionArgs,
    null_treatment: Option<NullTreatment>,
) -> Result<(WindowFuncKind, DataType)> {
    use crate::window_functions::{DedicatedKind, Ranking};

    if null_treatment.is_some()
        && !matches!(
            spec.kind,
            DedicatedKind::Offset { .. } | DedicatedKind::NthValue
        )
    {
        return Err(Error::new(
            ErrorCode::FunctionMisuse,
            format!(
                "IGNORE/RESPECT NULLS is only supported on first_value, last_value, nth_value, lag, and lead window functions, not {orig}()"
            ),
        ));
    }
    let ignore_nulls = matches!(null_treatment, Some(NullTreatment::IgnoreNulls));

    debug_assert_eq!(
        Some(spec.name),
        coordinator_functions::canonical_function_name(orig)
    );
    let list: &[Expr] = match args {
        FunctionArgs::List(l) => l.as_slice(),
        FunctionArgs::Empty => &[],
        FunctionArgs::Star => return Err(wrong_args(orig)),
    };
    if !spec.arity.accepts(list.len()) {
        if matches!(spec.kind, DedicatedKind::NonNegativeDerivative)
            && let [metric] = list
        {
            bind_typed(inner, ctx, metric)?;
        }
        return Err(wrong_args(orig));
    }
    Ok(match spec.kind {
        DedicatedKind::Ranking(ranking) => {
            let (kind, ty) = match ranking {
                Ranking::RowNumber => (WindowFuncKind::RowNumber, DataType::UInt64),
                Ranking::Rank => (WindowFuncKind::Rank, DataType::UInt64),
                Ranking::DenseRank => (WindowFuncKind::DenseRank, DataType::UInt64),
                Ranking::PercentRank => (WindowFuncKind::PercentRank, DataType::Float64),
                Ranking::CumeDist => (WindowFuncKind::CumeDist, DataType::Float64),
            };
            (kind, ty)
        }
        DedicatedKind::Ntile => (
            WindowFuncKind::Ntile(integer_arg(inner, ctx, &list[0], orig, "count")?),
            DataType::UInt64,
        ),
        DedicatedKind::NonNegativeDerivative => {
            let metric = bind_typed(inner, ctx, &list[0])?;
            if !metric.ty.is_number() && !metric.ty.is_decimal() {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!(
                        "Argument 0 of {orig} must be a number, '{}' given",
                        metric.ty
                    ),
                ));
            }
            let timestamp = bind_typed(inner, ctx, &list[1])?;
            let timestamp_scale = match &timestamp.ty {
                DataType::DateTime(_) => 0,
                DataType::DateTime64(scale, _) => *scale,
                _ => {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        format!(
                            "Argument 1 of {orig} must be DateTime or DateTime64, '{}' given",
                            timestamp.ty
                        ),
                    ));
                }
            };
            let (interval, interval_seconds) = match list.get(2) {
                None => (None, 1.0),
                Some(expr) => {
                    let interval = bind_typed(inner, ctx, expr)?;
                    let DataType::Interval(kind) = &interval.ty else {
                        return Err(Error::new(
                            ErrorCode::InvalidArgument,
                            format!(
                                "Argument 2 of {orig} must be an INTERVAL, '{}' given",
                                interval.ty
                            ),
                        ));
                    };
                    let Some(nanoseconds) = kind.fixed_nanoseconds() else {
                        return Err(Error::new(
                            ErrorCode::IllegalTypeOfArgument,
                            format!(
                                "The INTERVAL must be a week or shorter, 'Interval{}' given",
                                kind.name()
                            ),
                        ));
                    };
                    (Some(interval.expr), nanoseconds as f64 / 1_000_000_000.0)
                }
            };
            (
                WindowFuncKind::NonNegativeDerivative {
                    metric: metric.expr,
                    timestamp: timestamp.expr,
                    interval,
                    interval_seconds,
                    timestamp_scale,
                    metric_scale: match &metric.ty {
                        DataType::Decimal { scale, .. } => Some(*scale),
                        _ => None,
                    },
                },
                DataType::Float64,
            )
        }
        DedicatedKind::Offset { lead, in_frame } => {
            let Bound { expr, ty, .. } = bind_typed(inner, ctx, &list[0])?;
            let offset = match list.get(1) {
                Some(o) => integer_arg(inner, ctx, o, orig, "offset")?,
                None => EvalExpr::Literal(Value::UInt64(1)),
            };
            let default = match list.get(2) {
                Some(d) => lag_default(bind_typed(inner, ctx, d)?, &ty, orig)?,
                None => EvalExpr::Literal(ty.default_value()),
            };
            if lead {
                (
                    WindowFuncKind::Lead {
                        expr,
                        offset,
                        default,
                        in_frame,
                        ignore_nulls,
                    },
                    ty,
                )
            } else {
                (
                    WindowFuncKind::Lag {
                        expr,
                        offset,
                        default,
                        in_frame,
                        ignore_nulls,
                    },
                    ty,
                )
            }
        }
        DedicatedKind::NthValue => {
            let Bound { expr, ty, .. } = bind_typed(inner, ctx, &list[0])?;
            let nth = integer_arg(inner, ctx, &list[1], orig, "row number")?;
            let default = ty.default_value();
            (
                WindowFuncKind::NthValue {
                    expr,
                    n: nth,
                    default,
                    ignore_nulls,
                },
                ty,
            )
        }
    })
}

/**
 * Bind an aggregate window call's argument list into typed expressions. `count(*)` /
 * `f()` bind zero arguments.
 *
 * # Errors
 *
 * Every binder error from an argument propagates unchanged.
 */
fn bind_arg_list(inner: &Scope, ctx: &mut PlanCtx, args: &FunctionArgs) -> Result<Vec<Bound>> {
    match args {
        FunctionArgs::Star | FunctionArgs::Empty => Ok(Vec::new()),
        FunctionArgs::List(list) => list.iter().map(|it| bind_typed(inner, ctx, it)).collect(),
    }
}

/**
 * Bind the integer argument `e` of the window function `name` — its `what` (the `ntile`
 * count, an offset, the `nth_value` row number). The executor evaluates this argument
 * once per window with no input row, so it must be a statement-level constant.
 *
 * # Errors
 *
 * * `ILLEGAL_TYPE_OF_ARGUMENT` when `e`'s type is no integer (`lag(x, 1.5)`).
 * * `INVALID_ARGUMENT` when `e` references a column, correlated subquery, or
 *   non-deterministic function.
 * * Every binder error of `e`.
 */
fn integer_arg(
    inner: &Scope,
    ctx: &mut PlanCtx,
    e: &Expr,
    name: &str,
    what: &str,
) -> Result<EvalExpr> {
    let b = bind_typed(inner, ctx, e)?;
    if !b.ty.base().is_integer() && !b.ty.is_only_null() {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!("the {what} of {name}() must be an integer, {} given", b.ty),
        ));
    }
    if !super::select::limit_expr_is_constant(ctx, &b.expr) {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("the {what} of {name}() must be a constant expression"),
        ));
    }
    Ok(b.expr)
}

/**
 * The `default` of `lag`/`lead` (`name`) converted to the type `ty` of its value
 * argument, the engine's rule: the least supertype of the two must be `ty` itself, so
 * the default converts without widening the result.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` when the two types have no common type, or their common
 * type is not `ty` (`lag(to_uint8(x), 1, 1000)`, `lag(x, 1, NULL)` over a non-`Nullable`
 * `x`).
 */
fn lag_default(default: Bound, ty: &DataType, name: &str) -> Result<EvalExpr> {
    match least_supertype(&[ty.clone(), default.ty.clone()], SupertypeMode::Strict) {
        Ok(common) if common == *ty => Ok(convert(default, ty)?.expr),
        Ok(common) => Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!(
                "the supertype {common} of the argument type {ty} and the default value type {} of {name}() \
                 is not the argument type",
                default.ty
            ),
        )),
        Err(_) => Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!(
                "there is no supertype for the argument type {ty} and the default value type {} of {name}()",
                default.ty
            ),
        )),
    }
}

/** The argument count of a call for arity resolution (a `*` / empty list is zero). */
fn arg_count(args: &FunctionArgs) -> usize {
    match args {
        FunctionArgs::List(list) => list.len(),
        _ => 0,
    }
}

/** Argument-count error for a named function. */
fn wrong_args(name: &str) -> Error {
    Error::new(
        ErrorCode::WrongArgumentCount,
        format!("wrong number of arguments to function {name}()"),
    )
}

/**
 * Lower an AST frame-spec to the resolved plan [`WindowFrame`]. An omitted frame is
 * the default (`WindowFrame::default_frame`); an omitted `AND <end>` is `CURRENT ROW`.
 * Frame-bound offset expressions bind against the
 * pre-window input row (`inner`). The frame is not validated here (see
 * [`validate_frame`]).
 *
 * # Errors
 *
 * Every binder error from a frame offset expression propagates unchanged.
 */
fn bind_frame(
    inner: &Scope,
    ctx: &mut PlanCtx,
    frame: Option<&AstWindowFrame>,
) -> Result<WindowFrame> {
    let Some(f) = frame else {
        return Ok(WindowFrame::default_frame());
    };
    let units = match f.units {
        AstFrameUnits::Range => FrameUnits::Range,
        AstFrameUnits::Rows => FrameUnits::Rows,
        AstFrameUnits::Groups => FrameUnits::Groups,
    };
    let start = bind_frame_bound(inner, ctx, &f.start)?;
    let end = match &f.end {
        Some(b) => bind_frame_bound(inner, ctx, b)?,
        None => FrameBound::CurrentRow,
    };
    let exclude = match f.exclude {
        None | Some(AstFrameExclude::NoOthers) => FrameExclude::NoOthers,
        Some(AstFrameExclude::CurrentRow) => FrameExclude::CurrentRow,
        Some(AstFrameExclude::Group) => FrameExclude::Group,
        Some(AstFrameExclude::Ties) => FrameExclude::Ties,
    };
    Ok(WindowFrame {
        units,
        start,
        end,
        exclude,
    })
}

/**
 * Lower one AST frame bound, binding a `PRECEDING`/`FOLLOWING` offset expression.
 *
 * # Errors
 *
 * * `INVALID_ARGUMENT` when an offset expression references a column, correlated
 *   subquery, or non-deterministic function.
 * * Every binder error from the offset expression propagates unchanged.
 */
fn bind_frame_bound(inner: &Scope, ctx: &mut PlanCtx, b: &AstFrameBound) -> Result<FrameBound> {
    Ok(match b {
        AstFrameBound::UnboundedPreceding => FrameBound::UnboundedPreceding,
        AstFrameBound::Preceding(e) => FrameBound::Preceding(bind_frame_offset(inner, ctx, e)?),
        AstFrameBound::CurrentRow => FrameBound::CurrentRow,
        AstFrameBound::Following(e) => FrameBound::Following(bind_frame_offset(inner, ctx, e)?),
        AstFrameBound::UnboundedFollowing => FrameBound::UnboundedFollowing,
    })
}

/**
 * Bind one `PRECEDING`/`FOLLOWING` frame offset and verify that it is a statement-level
 * constant. The window executor evaluates frame bounds once before partitioning without
 * an input row, so column references or correlated subqueries would otherwise fail with
 * an internal out-of-range register error at runtime.
 *
 * # Errors
 *
 * * `INVALID_ARGUMENT` - `e` is not a statement-level constant.
 * * Every binder error of `e`.
 */
fn bind_frame_offset(inner: &Scope, ctx: &mut PlanCtx, e: &Expr) -> Result<EvalExpr> {
    let expr = bind_expr(inner, ctx, e)?;
    if !super::select::limit_expr_is_constant(ctx, &expr) {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "window frame offset must be a constant expression",
        ));
    }
    Ok(expr)
}

/**
 * Reject a frame that violates the boundary ordering rules at bind time
 * so the plan never carries a frame the executor's frame
 * engine only tolerates defensively. The four rules, all of which the DEFAULT frame
 * (`RANGE UNBOUNDED PRECEDING … CURRENT ROW`) satisfies, so validating unconditionally
 * is safe:
 *
 * 1. the START boundary may not be `UNBOUNDED FOLLOWING`;
 * 2. the END boundary may not be `UNBOUNDED PRECEDING`;
 * 3. the END boundary may not appear "higher" in the boundary ordering than the START
 *    (§2.2.2: order `UNBOUNDED PRECEDING` < `<expr> PRECEDING` < `CURRENT ROW` <
 *    `<expr> FOLLOWING` < `UNBOUNDED FOLLOWING`); so e.g. `BETWEEN CURRENT ROW AND
 *    <expr> PRECEDING` and the short form `<expr> FOLLOWING` (end defaults to
 *    `CURRENT ROW`) are rejected;
 * 4. a `RANGE` frame with an `<expr> PRECEDING`/`FOLLOWING` boundary requires EXACTLY
 *    one `ORDER BY` term (§2.2.1) — the band is a range around that single term's value.
 *    `RANGE` with only `UNBOUNDED`/`CURRENT ROW` boundaries (the default frame included)
 *    has no such requirement and works with any number of `ORDER BY` terms.
 *
 * # Errors
 *
 * `INVALID_DEFINITION` naming the broken rule, for the first of the four rules above that
 * the frame breaks.
 */
fn validate_frame(frame: &WindowFrame, num_order_by: usize) -> Result<()> {
    if matches!(frame.start, FrameBound::UnboundedFollowing) {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "a window frame may not start with UNBOUNDED FOLLOWING",
        ));
    }
    if matches!(frame.end, FrameBound::UnboundedPreceding) {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "a window frame may not end with UNBOUNDED PRECEDING",
        ));
    }
    if bound_rank(&frame.end) < bound_rank(&frame.start) {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "the window frame ending boundary may not precede the starting boundary",
        ));
    }
    if frame.units == FrameUnits::Range
        && (is_offset_bound(&frame.start) || is_offset_bound(&frame.end))
        && num_order_by != 1
    {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "RANGE with an offset PRECEDING/FOLLOWING boundary requires exactly one ORDER BY term",
        ));
    }
    Ok(())
}

/**
 * The position of a boundary in the §2.2.2 ordering (lower = earlier / "higher in the
 * list"): the START may not sit after the END, which is exactly `rank(end) >= rank(start)`.
 */
fn bound_rank(b: &FrameBound) -> u8 {
    match b {
        FrameBound::UnboundedPreceding => 1,
        FrameBound::Preceding(_) => 2,
        FrameBound::CurrentRow => 3,
        FrameBound::Following(_) => 4,
        FrameBound::UnboundedFollowing => 5,
    }
}

/**
 * Whether a boundary carries an `<expr>` offset (`<expr> PRECEDING`/`FOLLOWING`) — the
 * boundary form that makes a `RANGE` frame a numeric band and so needs a single
 * `ORDER BY` term.
 */
fn is_offset_bound(b: &FrameBound) -> bool {
    matches!(b, FrameBound::Preceding(_) | FrameBound::Following(_))
}

/**
 * Resolve an `OVER` target to the concrete window spec to apply: an inline spec, a
 * named window from the `WINDOW` clause, or either extending a base window
 * under the named-window chaining rules.
 *
 * # Errors
 *
 * * `UNKNOWN_WINDOW` `Unknown window <name>` - the named window is not in the `WINDOW`
 *   clause.
 * * Every [`resolve_chain`] error propagates unchanged.
 */
fn effective_spec(over: &OverClause, windowing: &Windowing) -> Result<WindowSpec> {
    match over {
        OverClause::Spec(spec) => resolve_chain(windowing, spec.clone(), &mut Vec::new()),
        OverClause::WindowName(name) => {
            let spec = windowing.lookup(name).cloned().ok_or_else(|| {
                Error::new(ErrorCode::UnknownWindow, format!("Unknown window {name}"))
            })?;
            resolve_chain(windowing, spec, &mut vec![name.to_ascii_lowercase()])
        }
    }
}

/**
 * Resolve a window spec that may reference a base window into a self-contained spec,
 * applying the chaining rules:
 *
 * * the referencing window may NOT specify `PARTITION BY` (it comes from the base);
 * * if the base has an `ORDER BY`, it is inherited and the referencing window may NOT
 *   specify its own; if the base has none, the referencing window may;
 * * the base window may NOT specify a frame — only the referencing window may.
 *
 * `visited` (lowercased names) guards against a circular base chain, which would
 * otherwise not terminate.
 *
 * # Errors
 *
 * `CIRCULAR_REFERENCE` for a circular chain (`circular reference: <name>`),
 * `UNKNOWN_WINDOW` for an unknown base window (`Unknown window <name>`), or
 * `INVALID_DEFINITION` for a breach of one of the three rules above.
 */
fn resolve_chain(
    windowing: &Windowing,
    spec: WindowSpec,
    visited: &mut Vec<String>,
) -> Result<WindowSpec> {
    let Some(base_name) = spec.base.clone() else {
        return Ok(spec);
    };
    let key = base_name.to_ascii_lowercase();
    if visited.contains(&key) {
        return Err(Error::new(
            ErrorCode::CircularReference,
            format!("circular reference: {base_name}"),
        ));
    }
    visited.push(key);
    let base_spec = windowing.lookup(&base_name).cloned().ok_or_else(|| {
        Error::new(
            ErrorCode::UnknownWindow,
            format!("Unknown window {base_name}"),
        )
    })?;
    let base = resolve_chain(windowing, base_spec, visited)?;

    if !spec.partition_by.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "PARTITION BY clause is not allowed in a window that references a base window",
        ));
    }
    if base.frame.is_some() {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "a base window definition may not specify a frame",
        ));
    }
    let order_by = if base.order_by.is_empty() {
        spec.order_by
    } else {
        if !spec.order_by.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                "ORDER BY clause is not allowed in a window that references a base window with ORDER BY",
            ));
        }
        base.order_by
    };
    Ok(WindowSpec {
        base: None,
        partition_by: base.partition_by,
        order_by,
        frame: spec.frame,
    })
}

/**
 * Whether a function call is an aggregate usable as a window function: `count(*)`
 * (also under the combinators, `countState(*)`) always, else any name the registry classifies as an aggregate. (Unlike
 * `function_is_aggregate`, there is no `OVER` guard — the caller already knows this is
 * a window call — and no min/max-by-argc split: a 2+-arg `min`/`max` window call falls
 * through to the aggregate resolver, which reports its wrong-arg-count verbatim.)
 */
fn is_aggregate_window(ctx: &PlanCtx, name: &str, args: &FunctionArgs) -> bool {
    match args {
        FunctionArgs::Star => {
            ctx.registry.is_aggregate(name)
                && coordinator_functions::aggregate_base(name).eq_ignore_ascii_case("count")
        }
        _ => {
            ctx.registry.is_aggregate(name)
                || crate::bind::user_function::is_user_aggregate(ctx.catalog, name)
        }
    }
}

#[cfg(test)]
mod tests {
    /*!
     * Window binding/compilation at the PLAN level: an `OVER (...)` call compiles to a
     * [`PlanNode::Window`] between the row source and the projection, each call maps to
     * the right [`WindowFuncKind`] with its arguments/partition/order/frame bound
     * against the pre-window input row, and the call resolves to the appended output
     * column `Column(input_width + k)`. These check the emitted plan (not execution),
     * so they hold regardless of what the executor's window operator supports yet.
     * Fixtures are local to this file so it never edits `tests.rs`.
     */

    use coordinator_catalog::{ColumnDef, StorageBinding, TableDef};
    use coordinator_expr::EvalExpr;
    use coordinator_sql::parse;
    use coordinator_types::ComparisonOp;
    use coordinator_types::{ErrorCode, Value};

    use crate::plan::{Plan, PlanNode, Window, WindowFunc};
    use crate::window::{FrameBound, FrameUnits, WindowFuncKind};
    use crate::{Planner, QueryPlanner};

    /** A static, read-only catalog over a fixed list of tables. */
    use coordinator_catalog::CatalogSnapshot as TestCatalog;

    /** The nullable 64-bit integer the tests use for an untyped-number column. */
    const INT: &str = "Nullable(Int64)";

    /** A column `name` of the type named `ty`, with no collation. */
    fn col(name: &str, ty: &str) -> ColumnDef {
        ColumnDef::new(name, coordinator_types::DataType::from_name(ty).unwrap())
    }

    /** A native table `name` over `columns`. */
    fn tdef(name: &str, columns: Vec<ColumnDef>) -> TableDef {
        TableDef {
            name: name.to_string(),
            columns,

            checks: Vec::new(),
            constraints: Default::default(),
            storage: StorageBinding::default(),
        }
    }

    /**
     * `t(id, grp, v)` all INTEGER: the scan row is `[id=0, grp=1, v=2]`, so
     * the FROM width is 3 and a window function's appended column lands at `Column(3)`.
     */
    fn cat() -> TestCatalog {
        TestCatalog::single(
            coordinator_types::DatabaseId::DEFAULT,
            vec![tdef(
                "t",
                vec![col("id", INT), col("grp", INT), col("v", INT)],
            )],
        )
    }

    /** Plan the first statement of `sql` against [`cat`], panicking on any error. */
    fn plan(sql: &str) -> Plan {
        let c = cat();
        let ast = parse(sql).expect("parse ok");
        let stmt = ast.statements.first().expect("one statement");
        QueryPlanner::new().plan(stmt, &c).expect("plan ok")
    }

    /**
     * Plan `sql` against [`cat`], assert it fails with `code`, and return the message.
     *
     * # Panics
     *
     * Panics if planning succeeds or fails with another code.
     */
    fn plan_err(sql: &str, code: ErrorCode) -> String {
        let c = cat();
        let ast = parse(sql).expect("parse ok");
        let stmt = ast.statements.first().expect("one statement");
        match QueryPlanner::new().plan(stmt, &c) {
            Ok(_) => panic!("expected a planning error for: {sql}"),
            Err(e) => {
                assert_eq!(e.error_code(), code, "{sql}: got {e:?}");
                e.message().to_string()
            }
        }
    }

    /**
     * The `(exprs, input)` of the projection at the plan root. The test queries carry
     * no trailing ORDER BY / DISTINCT / LIMIT, so the root is the projection directly.
     */
    fn root_project(p: &Plan) -> (&[EvalExpr], &PlanNode) {
        match &p.root {
            PlanNode::Project { exprs, input, .. } => (exprs, input),
            other => panic!("expected Project root, got {other:?}"),
        }
    }

    /** `n` as a [`Window`] node, panicking on any other node. */
    fn window_under(n: &PlanNode) -> &Window {
        match n {
            PlanNode::Window(w) => w,
            other => panic!("expected a Window node, got {other:?}"),
        }
    }

    /** The single window function of a `SELECT <one window call> FROM t` plan. */
    fn only_func(p: &Plan) -> &WindowFunc {
        let (_, input) = root_project(p);
        let w = window_under(input);
        assert_eq!(w.functions.len(), 1, "expected exactly one window function");
        &w.functions[0]
    }

    // -- aggregate windows (the shape the executor already computes) --------------

    #[test]
    fn agg_over_empty_window_is_a_window_over_the_scan() {
        let p = plan("SELECT id, sum(v) OVER () FROM t");
        let (exprs, input) = root_project(&p);
        // `id` stays Column(0); the window result is the appended column Column(3).
        assert!(matches!(exprs[0], EvalExpr::Column(0)));
        assert!(
            matches!(exprs[1], EvalExpr::Column(3)),
            "window col at input_width, got {:?}",
            exprs[1]
        );
        let f = &window_under(input).functions[0];
        assert!(f.partition_by.is_empty(), "OVER () has no PARTITION BY");
        assert!(f.order_by.is_empty(), "OVER () has no ORDER BY");
        match &f.kind {
            WindowFuncKind::Aggregate(call) => {
                assert_eq!(call.args.len(), 1);
                assert!(
                    matches!(call.args[0], EvalExpr::Column(2)),
                    "sum(v) reads v = Column(2)"
                );
            }
            other => panic!("expected an Aggregate kind, got {other:?}"),
        }
        // No explicit frame => the default frame.
        assert_default_frame(f);
    }

    #[test]
    fn count_star_over_empty_window_has_no_args() {
        let p = plan("SELECT count(*) OVER () FROM t");
        let f = only_func(&p);
        match &f.kind {
            WindowFuncKind::Aggregate(call) => {
                assert!(call.args.is_empty(), "count(*) binds zero args")
            }
            other => panic!("expected an Aggregate kind, got {other:?}"),
        }
    }

    #[test]
    fn aggregate_window_filter_is_carried_on_the_call() {
        let p = plan("SELECT sum(v) FILTER (WHERE v > 10) OVER () FROM t");
        match &only_func(&p).kind {
            // Assert the BOUND predicate, not just that a filter exists: a bug that carried
            // the wrong expression (e.g. the aggregate arg instead of the FILTER) would
            // otherwise pass. `v > 10` binds to `Column(2) > Literal(10)`.
            WindowFuncKind::Aggregate(call) => match &call.filter {
                Some(EvalExpr::Compare {
                    op: ComparisonOp::Greater,
                    left,
                    right,
                    ..
                }) => {
                    assert!(
                        matches!(**left, EvalExpr::Column(2)),
                        "FILTER reads v = Column(2)"
                    );
                    assert!(matches!(**right, EvalExpr::Literal(Value::UInt64(10))));
                }
                other => panic!("expected a bound `v > 10` filter, got {other:?}"),
            },
            other => panic!("expected Aggregate, got {other:?}"),
        }
    }

    #[test]
    fn partition_by_and_order_by_bind_against_the_input_row() {
        let p = plan("SELECT sum(v) OVER (PARTITION BY grp ORDER BY id) FROM t");
        let f = only_func(&p);
        // PARTITION BY grp = Column(1); ORDER BY id = Column(0), ascending.
        assert_eq!(f.partition_by.len(), 1);
        assert!(matches!(f.partition_by[0], EvalExpr::Column(1)));
        assert_eq!(f.order_by.len(), 1);
        assert!(matches!(f.order_by[0].expr, EvalExpr::Column(0)));
        assert!(!f.order_by[0].desc);
    }

    #[test]
    fn desc_window_order_by_sets_desc_on_the_sort_key() {
        let p = plan("SELECT sum(v) OVER (ORDER BY v DESC) FROM t");
        let f = only_func(&p);
        assert_eq!(f.order_by.len(), 1);
        assert!(matches!(f.order_by[0].expr, EvalExpr::Column(2)));
        assert!(f.order_by[0].desc, "ORDER BY v DESC must set desc=true");
    }

    #[test]
    fn window_order_by_nulls_first_and_last_thread_through() {
        let first = plan("SELECT sum(v) OVER (ORDER BY v NULLS FIRST) FROM t");
        assert_eq!(only_func(&first).order_by[0].nulls_first, Some(true));
        let last = plan("SELECT sum(v) OVER (ORDER BY v NULLS LAST) FROM t");
        assert_eq!(only_func(&last).order_by[0].nulls_first, Some(false));
    }

    #[test]
    fn multi_key_partition_and_multi_term_order_collect_every_term() {
        let p = plan("SELECT sum(v) OVER (PARTITION BY grp, id ORDER BY v, id) FROM t");
        let f = only_func(&p);
        assert_eq!(f.partition_by.len(), 2);
        assert!(matches!(f.partition_by[0], EvalExpr::Column(1)));
        assert!(matches!(f.partition_by[1], EvalExpr::Column(0)));
        assert_eq!(f.order_by.len(), 2);
        assert!(matches!(f.order_by[0].expr, EvalExpr::Column(2)));
        assert!(matches!(f.order_by[1].expr, EvalExpr::Column(0)));
    }

    #[test]
    fn parameterized_aggregate_binds_as_a_window() {
        let p = plan("SELECT groupArrayLast(2)(v) OVER (ORDER BY id) FROM t");
        let WindowFuncKind::Aggregate(call) = &only_func(&p).kind else {
            panic!("aggregate");
        };
        assert_eq!(call.params.len(), 1);
    }

    #[test]
    fn window_keys_expand_select_aliases_after_input_columns() {
        let p = plan("SELECT id % 2 AS p, sum(v) OVER (PARTITION BY p ORDER BY id) FROM t");
        let f = only_func(&p);
        assert!(matches!(f.partition_by[0], EvalExpr::Arith { .. }));
        let p = plan("SELECT id AS grp, sum(v) OVER (PARTITION BY grp) FROM t");
        assert!(matches!(only_func(&p).partition_by[0], EvalExpr::Column(1)));
        plan_err(
            "SELECT nonNegativeDerivative(missing) OVER () FROM t",
            ErrorCode::UnknownColumn,
        );
    }

    #[test]
    fn two_window_calls_append_two_columns_in_order() {
        let p = plan("SELECT sum(v) OVER (), count(*) OVER () FROM t");
        let (exprs, input) = root_project(&p);
        assert!(matches!(exprs[0], EvalExpr::Column(3)));
        assert!(matches!(exprs[1], EvalExpr::Column(4)));
        assert_eq!(window_under(input).functions.len(), 2);
    }

    // -- ranking functions -------------------------------------------------------

    #[test]
    fn row_number_binds_to_the_row_number_kind() {
        let f = plan("SELECT row_number() OVER (ORDER BY id) FROM t");
        assert!(matches!(only_func(&f).kind, WindowFuncKind::RowNumber));
    }

    #[test]
    fn rank_family_maps_to_its_kinds() {
        assert!(matches!(
            only_func(&plan("SELECT rank() OVER (ORDER BY v) FROM t")).kind,
            WindowFuncKind::Rank
        ));
        assert!(matches!(
            only_func(&plan("SELECT dense_rank() OVER (ORDER BY v) FROM t")).kind,
            WindowFuncKind::DenseRank
        ));
        assert!(matches!(
            only_func(&plan("SELECT percent_rank() OVER (ORDER BY v) FROM t")).kind,
            WindowFuncKind::PercentRank
        ));
        assert!(matches!(
            only_func(&plan("SELECT cume_dist() OVER (ORDER BY v) FROM t")).kind,
            WindowFuncKind::CumeDist
        ));
    }

    #[test]
    fn ranking_functions_reject_arguments() {
        plan_err(
            "SELECT row_number(v) OVER () FROM t",
            ErrorCode::WrongArgumentCount,
        );
        plan_err(
            "SELECT rank(v) OVER () FROM t",
            ErrorCode::WrongArgumentCount,
        );
        // percent_rank / cume_dist are also zero-arg; an argument is a wrong-arg-count error.
        plan_err(
            "SELECT percent_rank(v) OVER () FROM t",
            ErrorCode::WrongArgumentCount,
        );
        plan_err(
            "SELECT cume_dist(v) OVER () FROM t",
            ErrorCode::WrongArgumentCount,
        );
    }

    #[test]
    fn ntile_binds_its_bucket_count_argument() {
        match &only_func(&plan("SELECT ntile(4) OVER (ORDER BY id) FROM t")).kind {
            WindowFuncKind::Ntile(EvalExpr::Literal(Value::UInt64(4))) => {}
            other => panic!("expected Ntile(4), got {other:?}"),
        }
        plan_err(
            "SELECT ntile() OVER () FROM t",
            ErrorCode::WrongArgumentCount,
        );
    }

    // -- offset functions --------------------------------------------------------

    #[test]
    fn lag_defaults_offset_to_one_and_default_to_null() {
        match &only_func(&plan("SELECT lag(v) OVER (ORDER BY id) FROM t")).kind {
            WindowFuncKind::Lag {
                expr,
                offset,
                default,
                in_frame: false,
                ignore_nulls: false,
            } => {
                assert!(matches!(expr, EvalExpr::Column(2)), "lag(v): v = Column(2)");
                assert!(
                    matches!(offset, EvalExpr::Literal(Value::UInt64(1))),
                    "default offset 1"
                );
                assert!(
                    matches!(default, EvalExpr::Literal(Value::Null)),
                    "default default NULL"
                );
            }
            other => panic!("expected Lag, got {other:?}"),
        }
    }

    #[test]
    fn lead_carries_explicit_offset_and_default() {
        match &only_func(&plan("SELECT lead(v, 2, 0) OVER (ORDER BY id) FROM t")).kind {
            WindowFuncKind::Lead {
                expr,
                offset,
                default,
                in_frame: false,
                ignore_nulls: false,
            } => {
                assert!(matches!(expr, EvalExpr::Column(2)));
                assert!(matches!(offset, EvalExpr::Literal(Value::UInt64(2))));
                assert!(matches!(default, EvalExpr::Literal(Value::Int64(0))));
            }
            other => panic!("expected Lead, got {other:?}"),
        }
        plan_err(
            "SELECT lead(v, 1, 2, 3) OVER () FROM t",
            ErrorCode::WrongArgumentCount,
        );
    }

    // -- value functions ---------------------------------------------------------

    #[test]
    fn nth_value_binds_expr_and_n() {
        match &only_func(&plan("SELECT nth_value(v, 3) OVER (ORDER BY id) FROM t")).kind {
            WindowFuncKind::NthValue {
                expr,
                n,
                default,
                ignore_nulls: false,
            } => {
                assert!(matches!(expr, EvalExpr::Column(2)));
                assert!(matches!(n, EvalExpr::Literal(Value::UInt64(3))));
                assert_eq!(default, &Value::Null);
            }
            other => panic!("expected NthValue, got {other:?}"),
        }
        plan_err(
            "SELECT nth_value(v) OVER () FROM t",
            ErrorCode::WrongArgumentCount,
        );
    }

    // -- frames ------------------------------------------------------------------

    /** A window function whose plan carries the default frame. */
    fn assert_default_frame(f: &WindowFunc) {
        assert_eq!(f.frame.units, FrameUnits::Range);
        assert!(matches!(f.frame.start, FrameBound::UnboundedPreceding));
        assert!(matches!(f.frame.end, FrameBound::CurrentRow));
    }

    #[test]
    fn omitted_frame_is_the_default_frame() {
        assert_default_frame(only_func(&plan("SELECT sum(v) OVER (ORDER BY id) FROM t")));
    }

    #[test]
    fn explicit_rows_frame_binds_units_and_bounds() {
        let p = plan(
            "SELECT sum(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t",
        );
        let f = only_func(&p);
        assert_eq!(f.frame.units, FrameUnits::Rows);
        match &f.frame.start {
            FrameBound::Preceding(EvalExpr::Literal(Value::UInt64(1))) => {}
            other => panic!("expected 1 PRECEDING, got {other:?}"),
        }
        match &f.frame.end {
            FrameBound::Following(EvalExpr::Literal(Value::UInt64(1))) => {}
            other => panic!("expected 1 FOLLOWING, got {other:?}"),
        }
    }

    #[test]
    fn omitted_frame_end_means_current_row() {
        // `ROWS <bound> PRECEDING` (no AND …) — the end bound defaults to CURRENT ROW.
        let p = plan("SELECT sum(v) OVER (ORDER BY id ROWS 2 PRECEDING) FROM t");
        let f = only_func(&p);
        assert_eq!(f.frame.units, FrameUnits::Rows);
        assert!(
            matches!(f.frame.end, FrameBound::CurrentRow),
            "omitted end => CURRENT ROW"
        );
    }

    // -- frame boundary validation ---------------------------------------------
    // The executor's frame engine documents these as planner-guaranteed invariants and
    // only tolerates a violation defensively, so an unvalidated bad frame would be a
    // silent wrong answer rather than a bind-time error.

    #[test]
    fn frame_end_before_start_is_rejected() {
        // §2.2.2: the ending boundary may not appear "higher" than the starting one.
        // `CURRENT ROW` (start) with `1 PRECEDING` (end) inverts that order.
        let msg = plan_err(
            "SELECT sum(v) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 PRECEDING) FROM t",
            ErrorCode::InvalidDefinition,
        );
        assert!(
            msg.contains("may not precede the starting boundary"),
            "got: {msg}"
        );
    }

    #[test]
    fn frame_short_form_following_start_is_rejected() {
        // Short form `ROWS 1 FOLLOWING`: start `1 FOLLOWING`, end defaults to CURRENT ROW
        // — an inverted frame (FOLLOWING sits after CURRENT ROW in the ordering).
        let msg = plan_err(
            "SELECT sum(v) OVER (ORDER BY id ROWS 1 FOLLOWING) FROM t",
            ErrorCode::InvalidDefinition,
        );
        assert!(
            msg.contains("may not precede the starting boundary"),
            "got: {msg}"
        );
    }

    #[test]
    fn frame_starting_with_unbounded_following_is_rejected() {
        let msg = plan_err(
            "SELECT sum(v) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED FOLLOWING AND UNBOUNDED FOLLOWING) FROM t",
            ErrorCode::InvalidDefinition,
        );
        assert!(
            msg.contains("may not start with UNBOUNDED FOLLOWING"),
            "got: {msg}"
        );
    }

    #[test]
    fn frame_ending_with_unbounded_preceding_is_rejected() {
        let msg = plan_err(
            "SELECT sum(v) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED PRECEDING) FROM t",
            ErrorCode::InvalidDefinition,
        );
        assert!(
            msg.contains("may not end with UNBOUNDED PRECEDING"),
            "got: {msg}"
        );
    }

    #[test]
    fn range_offset_frame_requires_exactly_one_order_by_term() {
        // §2.2.1: a RANGE band (an `<expr>` boundary) needs exactly one ORDER BY term.
        let two = plan_err(
            "SELECT sum(v) OVER (ORDER BY grp, id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t",
            ErrorCode::InvalidDefinition,
        );
        assert!(two.contains("exactly one ORDER BY"), "two terms: {two}");
        let zero = plan_err(
            "SELECT sum(v) OVER (RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t",
            ErrorCode::InvalidDefinition,
        );
        assert!(zero.contains("exactly one ORDER BY"), "zero terms: {zero}");
    }

    #[test]
    fn range_offset_frame_with_one_order_by_term_binds() {
        // The valid counterpart: exactly one ORDER BY term is accepted.
        let p = plan(
            "SELECT sum(v) OVER (ORDER BY id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t",
        );
        let f = only_func(&p);
        assert_eq!(f.frame.units, FrameUnits::Range);
        assert!(matches!(f.frame.start, FrameBound::Preceding(_)));
    }

    #[test]
    fn range_non_offset_frame_allows_multiple_order_by_terms() {
        // A RANGE frame with only UNBOUNDED/CURRENT ROW boundaries has NO single-term
        // requirement, so multiple ORDER BY terms bind fine (the default frame shape made
        // explicit). Regression guard so the §2.2.1 rule never over-rejects.
        let p = plan(
            "SELECT sum(v) OVER (ORDER BY grp, id RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t",
        );
        assert_eq!(only_func(&p).order_by.len(), 2);
    }

    // -- named windows and chaining ----------------------------------------------

    #[test]
    fn named_window_resolves_to_the_same_spec() {
        let p = plan("SELECT sum(v) OVER w FROM t WINDOW w AS (PARTITION BY grp ORDER BY id)");
        let f = only_func(&p);
        assert!(matches!(f.partition_by[0], EvalExpr::Column(1)));
        assert!(matches!(f.order_by[0].expr, EvalExpr::Column(0)));
    }

    #[test]
    fn window_chaining_inherits_partition_and_order_from_base() {
        // `w2 AS (w1)` inherits w1's PARTITION BY grp + ORDER BY id; the referencing
        // window adds a frame.
        let p = plan(
            "SELECT sum(v) OVER w2 FROM t \
             WINDOW w1 AS (PARTITION BY grp ORDER BY id), \
                    w2 AS (w1 ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
        );
        let f = only_func(&p);
        assert!(
            matches!(f.partition_by[0], EvalExpr::Column(1)),
            "PARTITION BY grp from base"
        );
        assert!(
            matches!(f.order_by[0].expr, EvalExpr::Column(0)),
            "ORDER BY id from base"
        );
        assert_eq!(
            f.frame.units,
            FrameUnits::Rows,
            "frame from the referencing window"
        );
    }

    #[test]
    fn chaining_rejects_partition_by_on_the_referencing_window() {
        let msg = plan_err(
            "SELECT sum(v) OVER (w1 PARTITION BY id) FROM t WINDOW w1 AS (PARTITION BY grp)",
            ErrorCode::InvalidDefinition,
        );
        assert!(msg.contains("PARTITION BY"), "got: {msg}");
    }

    #[test]
    fn chaining_rejects_a_base_window_with_a_frame() {
        let msg = plan_err(
            "SELECT sum(v) OVER (w1 ORDER BY id) FROM t \
             WINDOW w1 AS (ORDER BY grp ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
            ErrorCode::InvalidDefinition,
        );
        assert!(msg.contains("base window"), "got: {msg}");
    }

    #[test]
    fn chaining_inherits_referencing_window_order_by_when_base_has_none() {
        // §4, the other inheritance direction from
        // `window_chaining_inherits_partition_and_order_from_base`: when the BASE has no
        // ORDER BY, the referencing window may supply one, and the resolved spec carries
        // the base's PARTITION BY over that referencing ORDER BY.
        let p = plan("SELECT sum(v) OVER (w1 ORDER BY id) FROM t WINDOW w1 AS (PARTITION BY grp)");
        let f = only_func(&p);
        assert!(
            matches!(f.partition_by[0], EvalExpr::Column(1)),
            "PARTITION BY grp from base"
        );
        assert_eq!(f.order_by.len(), 1);
        assert!(
            matches!(f.order_by[0].expr, EvalExpr::Column(0)),
            "ORDER BY id from the referencing window"
        );
    }

    #[test]
    fn chaining_rejects_order_by_when_base_has_order_by() {
        // §4: a referencing window may not add its own ORDER BY when the base already
        // defines one (the two orderings would conflict).
        let msg = plan_err(
            "SELECT sum(v) OVER (w1 ORDER BY id) FROM t WINDOW w1 AS (ORDER BY grp)",
            ErrorCode::InvalidDefinition,
        );
        assert!(msg.contains("ORDER BY"), "got: {msg}");
    }

    #[test]
    fn chaining_circular_base_reference_terminates_with_a_loud_error() {
        // A base chain that loops (w1 -> w2 -> w1) must be caught by the `visited` cycle
        // guard and reported loudly, never recurse without bound (a hang is a wrong
        // answer). Pins that resolution TERMINATES on a cycle.
        let msg = plan_err(
            "SELECT sum(v) OVER w1 FROM t WINDOW w1 AS (w2), w2 AS (w1)",
            ErrorCode::CircularReference,
        );
        assert!(msg.contains("circular reference"), "got: {msg}");
    }

    #[test]
    fn unknown_named_window_is_a_loud_error() {
        assert!(
            plan_err("SELECT sum(v) OVER nope FROM t", ErrorCode::UnknownWindow)
                .contains("Unknown window nope",)
        );
    }

    // -- result column naming ----------------------------------------------------

    #[test]
    fn window_result_column_takes_its_as_alias() {
        // PART B step 3: an `AS alias` names the window result column. Verified at the
        // plan level (`result_columns`) so it holds independent of whether the executor
        // can yet compute the function.
        let p = plan("SELECT row_number() OVER (ORDER BY id) AS rn FROM t");
        assert_eq!(p.result_columns, vec!["rn".to_string()]);
    }

    // -- misuse / loud errors ----------------------------------------------------

    #[test]
    fn distinct_window_aggregate_keeps_the_distinct_kernel() {
        let p = plan("SELECT count(DISTINCT v) OVER () FROM t");
        let WindowFuncKind::Aggregate(call) = &only_func(&p).kind else {
            panic!("aggregate");
        };
        assert!(call.distinct);
    }

    #[test]
    fn filter_on_a_ranking_function_is_rejected() {
        let msg = plan_err(
            "SELECT row_number() FILTER (WHERE v > 0) OVER () FROM t",
            ErrorCode::FunctionMisuse,
        );
        assert!(msg.contains("FILTER"), "got: {msg}");
    }

    #[test]
    fn scalar_function_used_as_a_window_function_is_a_loud_misuse() {
        // A KNOWN scalar function (`length`) used with OVER is not a window function:
        // Known scalar names report misuse instead of the "no
        // such function" reserved for an entirely unknown name (a known function plainly
        // exists). The unknown name still surfaces the registry's "Unknown function".
        let known = plan_err("SELECT length(v) OVER () FROM t", ErrorCode::FunctionMisuse);
        assert!(
            known.contains("may not be used as a window function"),
            "got: {known}"
        );
        let unknown = plan_err("SELECT nope(v) OVER () FROM t", ErrorCode::UnknownFunction);
        assert!(unknown.contains("nope"), "got: {unknown}");
    }

    #[test]
    fn window_function_in_where_is_a_loud_misuse() {
        assert!(
            plan_err(
                "SELECT id FROM t WHERE sum(v) OVER () > id",
                ErrorCode::FunctionMisuse
            )
            .contains("misuse of window function")
        );
    }

    #[test]
    fn window_function_in_group_by_is_a_loud_misuse() {
        // A window call in GROUP BY must be a loud error like WHERE/HAVING, never a
        // collected WindowFunc resolving to an out-of-range group-key register.
        assert!(
            plan_err(
                "SELECT 1 FROM t GROUP BY sum(v) OVER ()",
                ErrorCode::FunctionMisuse
            )
            .contains("misuse of window function")
        );
    }

    #[test]
    fn window_counts_and_frame_offsets_reject_non_constant_expressions() {
        for sql in [
            "SELECT ntile(v) OVER (ORDER BY id) FROM t",
            "SELECT lag(v, id) OVER (ORDER BY id) FROM t",
            "SELECT lead(v, id) OVER (ORDER BY id) FROM t",
            "SELECT nth_value(v, id) OVER (ORDER BY id) FROM t",
            "SELECT sum(v) OVER (ORDER BY id ROWS BETWEEN id PRECEDING AND CURRENT ROW) FROM t",
            "SELECT sum(v) OVER (ORDER BY id RANGE BETWEEN CURRENT ROW AND v FOLLOWING) FROM t",
            "SELECT ntile((SELECT id)) OVER (ORDER BY id) FROM t",
            "SELECT sum(v) OVER (ORDER BY id ROWS BETWEEN (SELECT id) PRECEDING AND CURRENT ROW) FROM t",
        ] {
            let msg = plan_err(sql, ErrorCode::InvalidArgument);
            assert!(msg.contains("constant"), "{sql}: got {msg}");
        }
        // Statement-level constant expressions (including arithmetic, uncorrelated subqueries,
        // and constant SELECT aliases) continue to bind cleanly.
        for sql in [
            "SELECT ntile(1 + 1) OVER (ORDER BY id) FROM t",
            "SELECT lag(v, (SELECT 1)) OVER (ORDER BY id) FROM t",
            "SELECT nth_value(v, 1 + 1) OVER (ORDER BY id) FROM t",
            "SELECT 2 AS k, ntile(k) OVER (ORDER BY id) FROM t",
            "SELECT sum(v) OVER (ORDER BY id ROWS BETWEEN 1 + 1 PRECEDING AND (SELECT 1) FOLLOWING) FROM t",
        ] {
            let _ = plan(sql);
        }
    }
}
