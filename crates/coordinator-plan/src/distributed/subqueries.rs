/*!
 * Subquery ID discovery and rewriting across [`EvalExpr`], [`PlanNode`], window frames,
 * `WITH FILL` clauses, and [`JoinStrategy`] predicates.
 */

use std::collections::BTreeSet;

use coordinator_expr::EvalExpr;

use crate::limit::RowBound;
use crate::plan::{JoinStrategy, LateralRight, PlanNode};

/** Collect all expression subquery IDs referenced anywhere inside `expr`. */
pub(super) fn collect_expr_subqueries(expr: &EvalExpr, out: &mut BTreeSet<usize>) {
    match expr {
        EvalExpr::InSubquery { subject, id, .. } => {
            out.insert(*id);
            collect_expr_subqueries(subject, out);
        }
        EvalExpr::InSubqueryRow { subjects, id, .. } => {
            out.insert(*id);
            for s in subjects {
                collect_expr_subqueries(s, out);
            }
        }
        EvalExpr::Exists { id, .. } | EvalExpr::ScalarSubquery(id) => {
            out.insert(*id);
        }
        EvalExpr::Unary { operand, .. }
        | EvalExpr::IsNull(operand)
        | EvalExpr::NotNull(operand)
        | EvalExpr::Cast { operand, .. }
        | EvalExpr::Subcolumn { operand, .. } => collect_expr_subqueries(operand, out),
        EvalExpr::Arith { left, right, .. }
        | EvalExpr::Concat { left, right }
        | EvalExpr::Compare { left, right, .. }
        | EvalExpr::And(left, right)
        | EvalExpr::Or(left, right)
        | EvalExpr::NullIf { left, right, .. } => {
            collect_expr_subqueries(left, out);
            collect_expr_subqueries(right, out);
        }
        EvalExpr::Logic { args, .. }
        | EvalExpr::Coalesce(args)
        | EvalExpr::Func { args, .. }
        | EvalExpr::Array(args)
        | EvalExpr::Tuple(args) => {
            for a in args {
                collect_expr_subqueries(a, out);
            }
        }
        EvalExpr::HigherOrderFunc { args, lambdas, .. } => {
            for a in args {
                collect_expr_subqueries(a, out);
            }
            for l in lambdas {
                collect_expr_subqueries(&l.body, out);
            }
        }
        EvalExpr::Between {
            subject, low, high, ..
        } => {
            collect_expr_subqueries(subject, out);
            collect_expr_subqueries(low, out);
            collect_expr_subqueries(high, out);
        }
        EvalExpr::InList { subject, items, .. } => {
            collect_expr_subqueries(subject, out);
            for item in items {
                collect_expr_subqueries(item, out);
            }
        }
        EvalExpr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            if let Some(op) = operand {
                collect_expr_subqueries(op, out);
            }
            for w in whens {
                collect_expr_subqueries(&w.when, out);
                collect_expr_subqueries(&w.then, out);
            }
            if let Some(el) = else_expr {
                collect_expr_subqueries(el, out);
            }
        }
        EvalExpr::Like {
            subject,
            pattern,
            escape,
            ..
        } => {
            collect_expr_subqueries(subject, out);
            collect_expr_subqueries(pattern, out);
            if let Some(esc) = escape {
                collect_expr_subqueries(esc, out);
            }
        }
        EvalExpr::Map(pairs) => {
            for (k, v) in pairs {
                collect_expr_subqueries(k, out);
                collect_expr_subqueries(v, out);
            }
        }
        EvalExpr::Literal(_) | EvalExpr::Column(_) | EvalExpr::Now(_) => {}
    }
}

/** Collect subquery IDs from a `Fill` operator's bounds, steps, staleness, and interpolations. */
pub(super) fn collect_fill_subqueries(fill: &crate::plan::Fill, out: &mut BTreeSet<usize>) {
    for key in &fill.keys {
        if let Some(ref spec) = key.fill {
            if let Some(ref e) = spec.from {
                collect_expr_subqueries(e, out);
            }
            if let Some(ref e) = spec.to {
                collect_expr_subqueries(e, out);
            }
            collect_expr_subqueries(&spec.step, out);
            if let Some(ref e) = spec.staleness {
                collect_expr_subqueries(e, out);
            }
        }
    }
    for (_, interp) in &fill.interpolations {
        if let crate::plan::FillInterpolate::Expr(e) = interp {
            collect_expr_subqueries(e, out);
        }
    }
}

/** Collect subquery IDs from one `WindowFunc` (`partition_by`, `order_by`, kind args/filter). */
pub(super) fn collect_window_func_subqueries(
    wf: &crate::plan::WindowFunc,
    out: &mut BTreeSet<usize>,
) {
    for e in &wf.partition_by {
        collect_expr_subqueries(e, out);
    }
    for k in &wf.order_by {
        collect_expr_subqueries(&k.expr, out);
    }
    match &wf.kind {
        crate::window::WindowFuncKind::Aggregate(call) => {
            for a in &call.args {
                collect_expr_subqueries(a, out);
            }
            if let Some(ref f) = call.filter {
                collect_expr_subqueries(f, out);
            }
            for ob in &call.order_by {
                collect_expr_subqueries(&ob.expr, out);
            }
        }
        crate::window::WindowFuncKind::Ntile(e) => collect_expr_subqueries(e, out),
        crate::window::WindowFuncKind::NonNegativeDerivative {
            metric,
            timestamp,
            interval,
            ..
        } => {
            collect_expr_subqueries(metric, out);
            collect_expr_subqueries(timestamp, out);
            if let Some(iv) = interval {
                collect_expr_subqueries(iv, out);
            }
        }
        crate::window::WindowFuncKind::Lag {
            expr,
            offset,
            default,
            ..
        }
        | crate::window::WindowFuncKind::Lead {
            expr,
            offset,
            default,
            ..
        } => {
            collect_expr_subqueries(expr, out);
            collect_expr_subqueries(offset, out);
            collect_expr_subqueries(default, out);
        }
        crate::window::WindowFuncKind::NthValue { expr, n, .. } => {
            collect_expr_subqueries(expr, out);
            collect_expr_subqueries(n, out);
        }
        crate::window::WindowFuncKind::FirstValue { expr, .. }
        | crate::window::WindowFuncKind::LastValue { expr, .. } => {
            collect_expr_subqueries(expr, out);
        }
        crate::window::WindowFuncKind::RowNumber
        | crate::window::WindowFuncKind::Rank
        | crate::window::WindowFuncKind::DenseRank
        | crate::window::WindowFuncKind::PercentRank
        | crate::window::WindowFuncKind::CumeDist => {}
    }
}

/** Rewrite every reference to subquery `old_id` inside `expr` to `new_id`. */
pub(super) fn rewrite_expr_subquery_id(expr: &mut EvalExpr, old_id: usize, new_id: usize) {
    match expr {
        EvalExpr::InSubquery { subject, id, .. } => {
            if *id == old_id {
                *id = new_id;
            }
            rewrite_expr_subquery_id(subject, old_id, new_id);
        }
        EvalExpr::InSubqueryRow { subjects, id, .. } => {
            if *id == old_id {
                *id = new_id;
            }
            for s in subjects {
                rewrite_expr_subquery_id(s, old_id, new_id);
            }
        }
        EvalExpr::Exists { id, .. } | EvalExpr::ScalarSubquery(id) => {
            if *id == old_id {
                *id = new_id;
            }
        }
        EvalExpr::Unary { operand, .. }
        | EvalExpr::IsNull(operand)
        | EvalExpr::NotNull(operand)
        | EvalExpr::Cast { operand, .. }
        | EvalExpr::Subcolumn { operand, .. } => rewrite_expr_subquery_id(operand, old_id, new_id),
        EvalExpr::Arith { left, right, .. }
        | EvalExpr::Concat { left, right }
        | EvalExpr::Compare { left, right, .. }
        | EvalExpr::And(left, right)
        | EvalExpr::Or(left, right)
        | EvalExpr::NullIf { left, right, .. } => {
            rewrite_expr_subquery_id(left, old_id, new_id);
            rewrite_expr_subquery_id(right, old_id, new_id);
        }
        EvalExpr::Logic { args, .. }
        | EvalExpr::Coalesce(args)
        | EvalExpr::Func { args, .. }
        | EvalExpr::Array(args)
        | EvalExpr::Tuple(args) => {
            for a in args {
                rewrite_expr_subquery_id(a, old_id, new_id);
            }
        }
        EvalExpr::HigherOrderFunc { args, lambdas, .. } => {
            for a in args {
                rewrite_expr_subquery_id(a, old_id, new_id);
            }
            for l in lambdas {
                rewrite_expr_subquery_id(&mut l.body, old_id, new_id);
            }
        }
        EvalExpr::Between {
            subject, low, high, ..
        } => {
            rewrite_expr_subquery_id(subject, old_id, new_id);
            rewrite_expr_subquery_id(low, old_id, new_id);
            rewrite_expr_subquery_id(high, old_id, new_id);
        }
        EvalExpr::InList { subject, items, .. } => {
            rewrite_expr_subquery_id(subject, old_id, new_id);
            for item in items {
                rewrite_expr_subquery_id(item, old_id, new_id);
            }
        }
        EvalExpr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            if let Some(op) = operand {
                rewrite_expr_subquery_id(op, old_id, new_id);
            }
            for w in whens {
                rewrite_expr_subquery_id(&mut w.when, old_id, new_id);
                rewrite_expr_subquery_id(&mut w.then, old_id, new_id);
            }
            if let Some(el) = else_expr {
                rewrite_expr_subquery_id(el, old_id, new_id);
            }
        }
        EvalExpr::Like {
            subject,
            pattern,
            escape,
            ..
        } => {
            rewrite_expr_subquery_id(subject, old_id, new_id);
            rewrite_expr_subquery_id(pattern, old_id, new_id);
            if let Some(esc) = escape {
                rewrite_expr_subquery_id(esc, old_id, new_id);
            }
        }
        EvalExpr::Map(pairs) => {
            for (k, v) in pairs {
                rewrite_expr_subquery_id(k, old_id, new_id);
                rewrite_expr_subquery_id(v, old_id, new_id);
            }
        }
        EvalExpr::Literal(_) | EvalExpr::Column(_) | EvalExpr::Now(_) => {}
    }
}

/** Rewrite every reference to subquery `old_id` to `new_id` inside one stage's operator tree. */
pub(super) fn rewrite_node_subquery_id(node: &mut PlanNode, old_id: usize, new_id: usize) {
    match node {
        PlanNode::SortingKeyScan(s) => {
            if let Some(ref mut pw) = s.prewhere {
                rewrite_expr_subquery_id(pw, old_id, new_id);
            }
        }
        PlanNode::Filter { input, predicate } => {
            rewrite_expr_subquery_id(predicate, old_id, new_id);
            rewrite_node_subquery_id(input, old_id, new_id);
        }
        PlanNode::Project { input, exprs, .. } | PlanNode::Expand { input, exprs, .. } => {
            for e in exprs {
                rewrite_expr_subquery_id(e, old_id, new_id);
            }
            rewrite_node_subquery_id(input, old_id, new_id);
        }
        PlanNode::Sort { input, keys, .. } => {
            for k in keys {
                rewrite_expr_subquery_id(&mut k.expr, old_id, new_id);
            }
            rewrite_node_subquery_id(input, old_id, new_id);
        }
        PlanNode::Limit {
            input,
            limit,
            offset,
            tie_keys,
        } => {
            if let Some(RowBound::Deferred(e)) = limit {
                rewrite_expr_subquery_id(e, old_id, new_id);
            }
            if let Some(RowBound::Deferred(e)) = offset {
                rewrite_expr_subquery_id(e, old_id, new_id);
            }
            for k in tie_keys {
                rewrite_expr_subquery_id(&mut k.expr, old_id, new_id);
            }
            rewrite_node_subquery_id(input, old_id, new_id);
        }
        PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => rewrite_node_subquery_id(input, old_id, new_id),
        PlanNode::DistinctOn(d) => {
            for k in &mut d.keys {
                rewrite_expr_subquery_id(k, old_id, new_id);
            }
            rewrite_node_subquery_id(&mut d.input, old_id, new_id);
        }
        PlanNode::LimitBy(lb) => {
            if let RowBound::Deferred(ref mut e) = lb.limit {
                rewrite_expr_subquery_id(e, old_id, new_id);
            }
            if let Some(RowBound::Deferred(ref mut e)) = lb.offset {
                rewrite_expr_subquery_id(e, old_id, new_id);
            }
            for k in &mut lb.keys {
                rewrite_expr_subquery_id(k, old_id, new_id);
            }
            rewrite_node_subquery_id(&mut lb.input, old_id, new_id);
        }
        PlanNode::Fill(f) => {
            for key in &mut f.keys {
                if let Some(ref mut spec) = key.fill {
                    if let Some(ref mut e) = spec.from {
                        rewrite_expr_subquery_id(e, old_id, new_id);
                    }
                    if let Some(ref mut e) = spec.to {
                        rewrite_expr_subquery_id(e, old_id, new_id);
                    }
                    rewrite_expr_subquery_id(&mut spec.step, old_id, new_id);
                    if let Some(ref mut e) = spec.staleness {
                        rewrite_expr_subquery_id(e, old_id, new_id);
                    }
                }
            }
            for (_, interp) in &mut f.interpolations {
                if let crate::plan::FillInterpolate::Expr(e) = interp {
                    rewrite_expr_subquery_id(e, old_id, new_id);
                }
            }
            rewrite_node_subquery_id(&mut f.input, old_id, new_id);
        }
        PlanNode::Unpivot(u) => rewrite_node_subquery_id(&mut u.input, old_id, new_id),
        PlanNode::Aggregate(a) => {
            for g in &mut a.group_by {
                rewrite_expr_subquery_id(g, old_id, new_id);
            }
            for call in &mut a.aggregates {
                for arg in &mut call.args {
                    rewrite_expr_subquery_id(arg, old_id, new_id);
                }
                if let Some(ref mut flt) = call.filter {
                    rewrite_expr_subquery_id(flt, old_id, new_id);
                }
                for ob in &mut call.order_by {
                    rewrite_expr_subquery_id(&mut ob.expr, old_id, new_id);
                }
            }
            if let Some(ref mut h) = a.having {
                rewrite_expr_subquery_id(h, old_id, new_id);
            }
            rewrite_node_subquery_id(&mut a.input, old_id, new_id);
        }
        PlanNode::Window(w) => {
            for wf in &mut w.functions {
                for e in &mut wf.partition_by {
                    rewrite_expr_subquery_id(e, old_id, new_id);
                }
                for k in &mut wf.order_by {
                    rewrite_expr_subquery_id(&mut k.expr, old_id, new_id);
                }
                match &mut wf.kind {
                    crate::window::WindowFuncKind::Aggregate(call) => {
                        for a in &mut call.args {
                            rewrite_expr_subquery_id(a, old_id, new_id);
                        }
                        if let Some(ref mut f) = call.filter {
                            rewrite_expr_subquery_id(f, old_id, new_id);
                        }
                        for ob in &mut call.order_by {
                            rewrite_expr_subquery_id(&mut ob.expr, old_id, new_id);
                        }
                    }
                    crate::window::WindowFuncKind::Ntile(e) => {
                        rewrite_expr_subquery_id(e, old_id, new_id);
                    }
                    crate::window::WindowFuncKind::NonNegativeDerivative {
                        metric,
                        timestamp,
                        interval,
                        ..
                    } => {
                        rewrite_expr_subquery_id(metric, old_id, new_id);
                        rewrite_expr_subquery_id(timestamp, old_id, new_id);
                        if let Some(iv) = interval {
                            rewrite_expr_subquery_id(iv, old_id, new_id);
                        }
                    }
                    crate::window::WindowFuncKind::Lag {
                        expr,
                        offset,
                        default,
                        ..
                    }
                    | crate::window::WindowFuncKind::Lead {
                        expr,
                        offset,
                        default,
                        ..
                    } => {
                        rewrite_expr_subquery_id(expr, old_id, new_id);
                        rewrite_expr_subquery_id(offset, old_id, new_id);
                        rewrite_expr_subquery_id(default, old_id, new_id);
                    }
                    crate::window::WindowFuncKind::NthValue { expr, n, .. } => {
                        rewrite_expr_subquery_id(expr, old_id, new_id);
                        rewrite_expr_subquery_id(n, old_id, new_id);
                    }
                    crate::window::WindowFuncKind::FirstValue { expr, .. }
                    | crate::window::WindowFuncKind::LastValue { expr, .. } => {
                        rewrite_expr_subquery_id(expr, old_id, new_id);
                    }
                    _ => {}
                }
            }
            rewrite_node_subquery_id(&mut w.input, old_id, new_id);
        }
        PlanNode::Join(j) => {
            if let Some(ref mut on) = j.on {
                rewrite_expr_subquery_id(on, old_id, new_id);
            }
            rewrite_join_strategy_subquery_id(&mut j.strategy, old_id, new_id);
            rewrite_node_subquery_id(&mut j.left, old_id, new_id);
            rewrite_node_subquery_id(&mut j.right, old_id, new_id);
        }
        PlanNode::LateralJoin(lj) => {
            if let Some(ref mut on) = lj.on {
                rewrite_expr_subquery_id(on, old_id, new_id);
            }
            rewrite_node_subquery_id(&mut lj.left, old_id, new_id);
            if let LateralRight::Subquery(sub) = &mut lj.right {
                rewrite_node_subquery_id(sub, old_id, new_id);
            }
        }
        PlanNode::SetOp(s) => {
            rewrite_node_subquery_id(&mut s.left, old_id, new_id);
            rewrite_node_subquery_id(&mut s.right, old_id, new_id);
        }
        PlanNode::Values { rows } => {
            for row in rows {
                for e in row {
                    rewrite_expr_subquery_id(e, old_id, new_id);
                }
            }
        }
        _ => {}
    }
}

/** Collect subquery IDs from `JoinStrategy` key expressions (`Hash` and `Asof`). */
pub(super) fn collect_join_strategy_subqueries(strategy: &JoinStrategy, out: &mut BTreeSet<usize>) {
    match strategy {
        JoinStrategy::NestedLoop => {}
        JoinStrategy::Hash {
            left_keys,
            right_keys,
            ..
        } => {
            for expr in left_keys.iter().chain(right_keys.iter()) {
                collect_expr_subqueries(expr, out);
            }
        }
        JoinStrategy::Asof {
            left_eq_keys,
            right_eq_keys,
            left_ineq_key,
            right_ineq_key,
            ..
        } => {
            for expr in left_eq_keys.iter().chain(right_eq_keys.iter()) {
                collect_expr_subqueries(expr, out);
            }
            collect_expr_subqueries(left_ineq_key, out);
            collect_expr_subqueries(right_ineq_key, out);
        }
    }
}

/** Rewrite subquery ID `old_id` to `new_id` inside `JoinStrategy` key expressions. */
pub(super) fn rewrite_join_strategy_subquery_id(
    strategy: &mut JoinStrategy,
    old_id: usize,
    new_id: usize,
) {
    match strategy {
        JoinStrategy::NestedLoop => {}
        JoinStrategy::Hash {
            left_keys,
            right_keys,
            ..
        } => {
            for expr in left_keys.iter_mut().chain(right_keys.iter_mut()) {
                rewrite_expr_subquery_id(expr, old_id, new_id);
            }
        }
        JoinStrategy::Asof {
            left_eq_keys,
            right_eq_keys,
            left_ineq_key,
            right_ineq_key,
            ..
        } => {
            for expr in left_eq_keys.iter_mut().chain(right_eq_keys.iter_mut()) {
                rewrite_expr_subquery_id(expr, old_id, new_id);
            }
            rewrite_expr_subquery_id(left_ineq_key, old_id, new_id);
            rewrite_expr_subquery_id(right_ineq_key, old_id, new_id);
        }
    }
}
