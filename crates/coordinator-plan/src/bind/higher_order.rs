/*! Binding of registry-resolved higher-order calls and their captured lambda scopes. */

use coordinator_expr::{BoundLambda, EvalExpr, HigherOrderArg, LambdaBinder};
use coordinator_sql::Expr;
use coordinator_types::{Collation, DataType, Error, ErrorCode, Result};

use crate::bind::expr::bind_typed;
use crate::bind::fold::{constant_failed, fold_constant};
use crate::bind::operators::check_states;
use crate::bind::scope::{Scope, Source, SynthCol};
use crate::bind::typed::{Bound, all_constant, exprs};
use crate::plan_ctx::PlanCtx;

/** Whether a direct function argument is a lambda rather than an ordinary value. */
pub(crate) fn has_lambda(items: &[Expr]) -> bool {
    items.iter().any(|item| matches!(item, Expr::Lambda { .. }))
}

/** Bind `name(items)`, deferring each lambda until the function infers its parameter types. */
pub(crate) fn bind_call<'s, 'p, 'ctx, 'e>(
    scope: &'s Scope<'s>,
    ctx: &'ctx mut PlanCtx<'p>,
    name: &str,
    items: &'e [Expr],
) -> Result<Bound> {
    let func = ctx.registry.resolve_scalar(name, items.len())?;
    let mut values = Vec::new();
    let mut lambda_exprs = Vec::new();
    for item in items {
        if matches!(item, Expr::Lambda { .. }) {
            lambda_exprs.push(item);
        } else {
            values.push(bind_typed(scope, ctx, item)?);
        }
    }
    let from = values.first().map(|arg| arg.ty.clone());
    let mut descriptors = Vec::with_capacity(items.len());
    let mut value = 0;
    let mut lambda = 0;
    for item in items {
        if let Expr::Lambda { parameters, .. } = item {
            descriptors.push(HigherOrderArg::Lambda {
                index: lambda,
                parameters: parameters.len(),
            });
            lambda += 1;
        } else {
            descriptors.push(HigherOrderArg::Value(values[value].arg()));
            value += 1;
        }
    }
    let mut binder = CallBinder {
        scope,
        ctx,
        expressions: &lambda_exprs,
        bound: (0..lambda_exprs.len()).map(|_| None).collect(),
    };
    let bound = func.bind_higher_order(name, &descriptors, Collation::Binary, &mut binder)?;
    let lambdas = binder
        .bound
        .into_iter()
        .map(|lambda| {
            lambda.ok_or_else(|| Error::internal("higher-order binder left a lambda unbound"))
        })
        .collect::<Result<Vec<_>>>()?;
    if !func.deterministic() {
        scope.note_nondeterministic();
    }
    let constant = func.deterministic()
        && func.allow_constant_folding()
        && all_constant(&values)
        && lambdas
            .iter()
            .all(|lambda| !lambda.captures && lambda.deterministic);
    let expr = EvalExpr::HigherOrderFunc {
        func,
        kernel: bound.kernel,
        return_type: bound.return_type.clone(),
        args: exprs(values),
        lambdas,
    };
    let result = Bound::with_constness(expr, bound.return_type, constant);
    let result = if constant {
        match fold_constant(&result) {
            Ok(Some(value)) => Bound::known(value, result.ty),
            Ok(None) => result,
            Err(error) => {
                constant_failed(error)?;
                result
            }
        }
    } else {
        result
    };
    if !result.ty.names_aggregate_function() {
        return Ok(result);
    }
    ctx.registry.check_state_type(&result.ty)?;
    match from {
        Some(from) => check_states(ctx.registry, &from, result),
        None => Ok(result),
    }
}

/** Planner state behind the AST-free [`LambdaBinder`] callback. */
struct CallBinder<'s, 'p, 'ctx, 'e, 'v> {
    scope: &'s Scope<'s>,
    ctx: &'ctx mut PlanCtx<'p>,
    expressions: &'v [&'e Expr],
    bound: Vec<Option<BoundLambda>>,
}

impl LambdaBinder for CallBinder<'_, '_, '_, '_, '_> {
    fn bind_lambda(&mut self, index: usize, parameter_types: &[DataType]) -> Result<BoundLambda> {
        let Expr::Lambda { parameters, body } = self.expressions[index] else {
            return Err(Error::internal("lambda argument index mismatch"));
        };
        if parameters.len() != parameter_types.len() {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "lambda expects {} parameters, but function infers {}",
                    parameters.len(),
                    parameter_types.len()
                ),
            ));
        }
        for (i, param) in parameters.iter().enumerate() {
            if parameters[..i].iter().any(|prev| prev == param) {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("Duplicate lambda parameter {param}"),
                ));
            }
        }
        let base = self.scope.outer_row_width_for_child();
        let columns = parameters
            .iter()
            .zip(parameter_types)
            .map(|(name, ty)| SynthCol {
                name: name.clone(),
                collation: Collation::Binary,
                data_type: ty.clone(),
                hidden: false,
                register: None,
            })
            .collect();
        let sources = [Source::derived(String::new(), columns, base)];
        let scope = Scope {
            sources: &sources,
            coalesced: &[],
            parent: Some(self.scope),
            grouping: None,
            saw_correlated: None,
            correlated_cols: None,
            nondeterministic: self.scope.nondeterministic,
            windowing: None,
            set_returning: None,
            udf_frame: None,
        };
        let mut bound = bind_typed(&scope, self.ctx, body)?;
        let (captures, deterministic) = facts(&bound.expr, base);
        let parameter_base = if !captures && base > 0 {
            rebase_lambda_expr(&mut bound.expr, base);
            0
        } else {
            base
        };
        let lambda = BoundLambda {
            body: bound.expr,
            parameters: parameters.len(),
            parameter_base,
            return_type: bound.ty,
            captures,
            deterministic,
        };
        self.bound[index] = Some(lambda.clone());
        Ok(lambda)
    }
}

/** Whether this expression depends only on its row, independently of the clock, RNG or session. */
pub(crate) fn deterministic(expr: &EvalExpr) -> bool {
    facts(expr, 0).1
}

/** Whether a body captures an outer register and whether it is safe to constant-fold. */
fn facts(expr: &EvalExpr, base: usize) -> (bool, bool) {
    let children = |items: &[EvalExpr]| {
        items
            .iter()
            .map(|item| facts(item, base))
            .fold((false, true), |mut out, item| {
                out.0 |= item.0;
                out.1 &= item.1;
                out
            })
    };
    match expr {
        EvalExpr::Column(index) => (*index < base, true),
        EvalExpr::Literal(_) => (false, true),
        EvalExpr::Now(_) => (false, false),
        EvalExpr::ScalarSubquery(_)
        | EvalExpr::Exists { .. }
        | EvalExpr::InSubquery { .. }
        | EvalExpr::InSubqueryRow { .. } => (true, false),
        EvalExpr::Func { func, args, .. } => {
            let mut out = children(args);
            out.1 &= func.deterministic();
            out
        }
        EvalExpr::HigherOrderFunc {
            func,
            args,
            lambdas,
            ..
        } => {
            let mut out = children(args);
            out.1 &= func.deterministic();
            for lambda in lambdas {
                // Non-capturing nested lambdas are already self-contained at base 0 and
                // cannot reference registers below `base`. Capturing nested lambdas keep
                // their own parameter base >= `base`, so any column < `base` is an outer
                // capture of the enclosing lambda rather than its own parameter.
                if lambda.captures {
                    let inner = facts(&lambda.body, base);
                    out.0 |= inner.0;
                    out.1 &= inner.1;
                }
                out.1 &= lambda.deterministic;
            }
            out
        }
        EvalExpr::Unary { operand, .. }
        | EvalExpr::IsNull(operand)
        | EvalExpr::NotNull(operand)
        | EvalExpr::Cast { operand, .. }
        | EvalExpr::Subcolumn { operand, .. } => facts(operand, base),
        EvalExpr::Arith { left, right, .. }
        | EvalExpr::Concat { left, right }
        | EvalExpr::Compare { left, right, .. }
        | EvalExpr::NullIf { left, right, .. }
        | EvalExpr::And(left, right)
        | EvalExpr::Or(left, right) => {
            let mut out = facts(left, base);
            let right = facts(right, base);
            out.0 |= right.0;
            out.1 &= right.1;
            out
        }
        EvalExpr::Between {
            subject, low, high, ..
        } => {
            let mut out = facts(subject, base);
            let low = facts(low, base);
            let high = facts(high, base);
            out.0 |= low.0 || high.0;
            out.1 &= low.1 && high.1;
            out
        }
        EvalExpr::Logic { args, .. }
        | EvalExpr::Coalesce(args)
        | EvalExpr::Array(args)
        | EvalExpr::Tuple(args) => children(args),
        EvalExpr::InList { subject, items, .. } => {
            let mut out = facts(subject, base);
            let rest = children(items);
            out.0 |= rest.0;
            out.1 &= rest.1;
            out
        }
        EvalExpr::Map(entries) => entries.iter().fold((false, true), |mut out, (key, value)| {
            let key = facts(key, base);
            let value = facts(value, base);
            out.0 |= key.0 || value.0;
            out.1 &= key.1 && value.1;
            out
        }),
        EvalExpr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            let mut out = operand
                .as_deref()
                .map_or((false, true), |expr| facts(expr, base));
            for when in whens {
                let a = facts(&when.when, base);
                let b = facts(&when.then, base);
                out.0 |= a.0 || b.0;
                out.1 &= a.1 && b.1;
            }
            if let Some(expr) = else_expr {
                let other = facts(expr, base);
                out.0 |= other.0;
                out.1 &= other.1;
            }
            out
        }
        EvalExpr::Like {
            subject,
            pattern,
            escape,
            ..
        } => {
            let mut out = facts(subject, base);
            let pattern = facts(pattern, base);
            out.0 |= pattern.0;
            out.1 &= pattern.1;
            if let Some(escape) = escape {
                let other = facts(escape, base);
                out.0 |= other.0;
                out.1 &= other.1;
            }
            out
        }
    }
}

/**
 * Shift all column registers in a non-capturing lambda body down by `delta` so its
 * parameter base becomes 0. Non-capturing nested lambdas are already self-contained at
 * base 0 and are left untouched; capturing nested lambdas shift both their `parameter_base`
 * and their body down by `delta`.
 */
fn rebase_lambda_expr(expr: &mut EvalExpr, delta: usize) {
    match expr {
        EvalExpr::Column(index) => *index -= delta,
        EvalExpr::Literal(_)
        | EvalExpr::Now(_)
        | EvalExpr::ScalarSubquery(_)
        | EvalExpr::Exists { .. } => {}
        EvalExpr::Unary { operand, .. }
        | EvalExpr::IsNull(operand)
        | EvalExpr::NotNull(operand)
        | EvalExpr::Cast { operand, .. }
        | EvalExpr::Subcolumn { operand, .. } => rebase_lambda_expr(operand, delta),
        EvalExpr::Arith { left, right, .. }
        | EvalExpr::Concat { left, right }
        | EvalExpr::Compare { left, right, .. }
        | EvalExpr::NullIf { left, right, .. }
        | EvalExpr::And(left, right)
        | EvalExpr::Or(left, right) => {
            rebase_lambda_expr(left, delta);
            rebase_lambda_expr(right, delta);
        }
        EvalExpr::Between {
            subject, low, high, ..
        } => {
            rebase_lambda_expr(subject, delta);
            rebase_lambda_expr(low, delta);
            rebase_lambda_expr(high, delta);
        }
        EvalExpr::Logic { args, .. }
        | EvalExpr::Coalesce(args)
        | EvalExpr::Array(args)
        | EvalExpr::Tuple(args)
        | EvalExpr::Func { args, .. } => {
            for arg in args {
                rebase_lambda_expr(arg, delta);
            }
        }
        EvalExpr::HigherOrderFunc { args, lambdas, .. } => {
            for arg in args {
                rebase_lambda_expr(arg, delta);
            }
            for lambda in lambdas {
                if lambda.captures {
                    lambda.parameter_base -= delta;
                    rebase_lambda_expr(&mut lambda.body, delta);
                }
            }
        }
        EvalExpr::InList { subject, items, .. } => {
            rebase_lambda_expr(subject, delta);
            for item in items {
                rebase_lambda_expr(item, delta);
            }
        }
        EvalExpr::InSubquery { subject, .. } => rebase_lambda_expr(subject, delta),
        EvalExpr::InSubqueryRow { subjects, .. } => {
            for subject in subjects {
                rebase_lambda_expr(subject, delta);
            }
        }
        EvalExpr::Map(entries) => {
            for (key, value) in entries {
                rebase_lambda_expr(key, delta);
                rebase_lambda_expr(value, delta);
            }
        }
        EvalExpr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            if let Some(operand) = operand {
                rebase_lambda_expr(operand, delta);
            }
            for when in whens {
                rebase_lambda_expr(&mut when.when, delta);
                rebase_lambda_expr(&mut when.then, delta);
            }
            if let Some(other) = else_expr {
                rebase_lambda_expr(other, delta);
            }
        }
        EvalExpr::Like {
            subject,
            pattern,
            escape,
            ..
        } => {
            rebase_lambda_expr(subject, delta);
            rebase_lambda_expr(pattern, delta);
            if let Some(escape) = escape {
                rebase_lambda_expr(escape, delta);
            }
        }
    }
}
