/*!
 * Expressions in the engine's text (see the module documentation of `format` for the
 * rewrites and the parenthesization rule).
 */

use coordinator_types::IntervalKind;

use super::{Writer, format_number, quote_identifier, quote_string, type_text};
use crate::ast_expr::{
    BinaryOp, ElementStep, Expr, FrameBound, FrameExclude, FrameUnits, FunctionArgs, InRhs,
    LikeKind, Literal, NullTreatment, OverClause, QueryParam, UnaryOp, WindowFrame, WindowSpec,
};
use crate::ast_select::{NullsOrder, OrderingTerm, SortOrder};

/**
 * Whether the engine writes `e` as an operator, which needs parentheses when it is the
 * operand of another operator. A unary `+` is not written, so it is what it wraps.
 */
fn is_operator(e: &Expr) -> bool {
    match e {
        Expr::Unary {
            op: UnaryOp::Positive,
            expr,
        } => is_operator(expr),
        Expr::Unary { .. }
        | Expr::Lambda { .. }
        | Expr::Between { .. }
        | Expr::In { .. }
        | Expr::IsNull(_)
        | Expr::NotNull(_) => true,
        Expr::Binary { op, .. } => *op != BinaryOp::Concat,
        Expr::Like { kind, negated, .. } => *kind != LikeKind::Regexp || *negated,
        _ => false,
    }
}

/** The text of a binary operator the engine writes as an operator. */
fn binary_text(op: BinaryOp) -> &'static str {
    match op {
        BinaryOp::Concat => "||",
        BinaryOp::Mul => "*",
        BinaryOp::Div => "/",
        BinaryOp::IntDiv => "//",
        BinaryOp::Mod => "%",
        BinaryOp::Pow => "^",
        BinaryOp::Add => "+",
        BinaryOp::Sub => "-",
        BinaryOp::Shl => "<<",
        BinaryOp::Shr => ">>",
        BinaryOp::BitAnd => "&",
        BinaryOp::BitOr => "|",
        BinaryOp::Lt => "<",
        BinaryOp::Le => "<=",
        BinaryOp::Gt => ">",
        BinaryOp::Ge => ">=",
        BinaryOp::Eq => "=",
        BinaryOp::Ne => "!=",
        BinaryOp::Is => "<=>",
        BinaryOp::IsNot => "IS DISTINCT FROM",
        BinaryOp::And => "AND",
        BinaryOp::Or => "OR",
    }
}

/** The engine function that makes an interval of `unit`. */
fn interval_function(unit: IntervalKind) -> &'static str {
    match unit {
        IntervalKind::Nanosecond => "to_interval_nanosecond",
        IntervalKind::Microsecond => "to_interval_microsecond",
        IntervalKind::Millisecond => "to_interval_millisecond",
        IntervalKind::Second => "to_interval_second",
        IntervalKind::Minute => "to_interval_minute",
        IntervalKind::Hour => "to_interval_hour",
        IntervalKind::Day => "to_interval_day",
        IntervalKind::Week => "to_interval_week",
        IntervalKind::Month => "to_interval_month",
        IntervalKind::Quarter => "to_interval_quarter",
        IntervalKind::Year => "to_interval_year",
    }
}

/**
 * The operands of the chain of `op` that `e` heads, left to right: a left-nested
 * `(a op b) op c` is the one variadic operator the engine's parser makes of
 * `a op b op c`. A right operand that is itself `op` stays one operand.
 */
fn chain<'e>(e: &'e Expr, op: BinaryOp, out: &mut Vec<&'e Expr>) {
    let mut spine = Vec::new();
    let mut cur = e;
    while let Expr::Binary { op: o, left, right } = cur {
        if *o != op {
            break;
        }
        spine.push(right.as_ref());
        cur = left;
    }
    out.push(cur);
    out.extend(spine.into_iter().rev());
}

impl Writer {
    /**
     * Write `e`; `parens` says whether `e` is the operand of an operator, so that an
     * operator is wrapped in parentheses.
     */
    pub(crate) fn expr(&mut self, e: &Expr, parens: bool) {
        if parens && is_operator(e) {
            self.push("(");
            self.expr_inner(e);
            self.push(")");
        } else {
            self.expr_inner(e);
        }
    }

    /** Write `e` without parentheses around itself. */
    fn expr_inner(&mut self, e: &Expr) {
        match e {
            Expr::Literal(lit) => self.literal(lit),
            Expr::Param(param) => match param {
                QueryParam::Positional(index) => self.push(&format!("${index}")),
                QueryParam::Named {
                    name,
                    type_name: None,
                } => self.push(&format!(":{name}")),
                QueryParam::Named {
                    name,
                    type_name: Some(ty),
                } => self.push(&format!("{{{name}:{}}}", type_text(ty))),
            },
            Expr::Default => self.push("DEFAULT"),
            Expr::Column {
                schema,
                table,
                name,
            } => {
                let parts = [schema.as_deref(), table.as_deref(), Some(name.as_str())];
                for (i, part) in parts.into_iter().flatten().enumerate() {
                    if i > 0 {
                        self.push(".");
                    }
                    self.push(&quote_identifier(part));
                }
            }
            Expr::Unary { op, expr } => self.unary(*op, expr),
            Expr::Binary {
                op: BinaryOp::Concat,
                ..
            } => {
                let mut args = Vec::new();
                chain(e, BinaryOp::Concat, &mut args);
                self.call("concat", &args);
            }
            Expr::Binary {
                op: op @ (BinaryOp::And | BinaryOp::Or),
                ..
            } => {
                let mut operands = Vec::new();
                chain(e, *op, &mut operands);
                for (i, operand) in operands.into_iter().enumerate() {
                    if i > 0 {
                        self.push(if *op == BinaryOp::And {
                            " AND "
                        } else {
                            " OR "
                        });
                    }
                    self.expr(operand, true);
                }
            }
            // `a IS NULL` parses as `IS` with a `NULL` operand; the engine writes the test.
            Expr::Binary {
                op: op @ (BinaryOp::Is | BinaryOp::IsNot),
                left,
                right,
            } if matches!(right.as_ref(), Expr::Literal(Literal::Null)) => {
                self.expr(left, true);
                self.push(if *op == BinaryOp::Is {
                    " IS NULL"
                } else {
                    " IS NOT NULL"
                });
            }
            Expr::Binary { op, left, right } => {
                self.expr(left, true);
                self.push(" ");
                self.push(binary_text(*op));
                self.push(" ");
                self.expr(right, true);
            }
            Expr::Lambda { parameters, body } => {
                if parameters.len() == 1 {
                    self.push(&quote_identifier(&parameters[0]));
                } else {
                    self.push("(");
                    for (i, parameter) in parameters.iter().enumerate() {
                        if i > 0 {
                            self.push(", ");
                        }
                        self.push(&quote_identifier(parameter));
                    }
                    self.push(")");
                }
                self.push(" -> ");
                self.expr(body, false);
            }
            Expr::Function {
                name,
                params,
                distinct,
                args,
                order_by,
                within_group,
                null_treatment,
                filter,
                over,
            } => {
                let has_order = !order_by.is_empty() || *within_group || null_treatment.is_some();
                if has_order {
                    self.push(name);
                    if !params.is_empty() {
                        self.push("(");
                        for (i, param) in params.iter().enumerate() {
                            if i > 0 {
                                self.push(", ");
                            }
                            self.push(&param.sql());
                        }
                        self.push(")");
                    }
                    self.push("(");
                    match args {
                        FunctionArgs::Star => self.push("*"),
                        FunctionArgs::Empty => {}
                        FunctionArgs::List(v) => {
                            if *distinct {
                                self.push("DISTINCT ");
                            }
                            let refs: Vec<&Expr> = v.iter().collect();
                            self.args(&refs);
                        }
                    }
                    if !*within_group && !order_by.is_empty() {
                        self.push(" ORDER BY ");
                        self.ordering_terms(order_by);
                    }
                    self.push(")");
                    if *within_group {
                        self.push(" WITHIN GROUP (ORDER BY ");
                        self.ordering_terms(order_by);
                        self.push(")");
                    }
                    if let Some(nt) = null_treatment {
                        match nt {
                            NullTreatment::IgnoreNulls => self.push(" IGNORE NULLS"),
                            NullTreatment::RespectNulls => self.push(" RESPECT NULLS"),
                        }
                    }
                    if let Some(cond) = filter {
                        self.push(" FILTER (WHERE ");
                        self.expr(cond, false);
                        self.push(")");
                    }
                    if let Some(over) = over {
                        self.push(" OVER ");
                        match over {
                            OverClause::WindowName(window) => self.push(&quote_identifier(window)),
                            OverClause::Spec(spec) => self.window_spec(spec),
                        }
                    }
                } else {
                    let mut fname = name.clone();
                    if *distinct {
                        fname.push_str("Distinct");
                    }
                    let mut list: Vec<&Expr> = match args {
                        FunctionArgs::List(v) => v.iter().collect(),
                        FunctionArgs::Star | FunctionArgs::Empty => Vec::new(),
                    };
                    if let Some(cond) = filter {
                        fname.push_str("If");
                        list.push(cond);
                    }
                    self.push(&fname);
                    if !params.is_empty() {
                        self.push("(");
                        for (i, param) in params.iter().enumerate() {
                            if i > 0 {
                                self.push(", ");
                            }
                            self.push(&param.sql());
                        }
                        self.push(")");
                    }
                    self.push("(");
                    if matches!(args, FunctionArgs::Star) && filter.is_none() {
                        self.push("*");
                    }
                    self.args(&list);
                    self.push(")");
                    if let Some(over) = over {
                        self.push(" OVER ");
                        match over {
                            OverClause::WindowName(window) => self.push(&quote_identifier(window)),
                            OverClause::Spec(spec) => self.window_spec(spec),
                        }
                    }
                }
            }
            Expr::Cast { expr, type_name } => {
                self.push("CAST(");
                self.expr(expr, false);
                self.push(", ");
                self.push(&quote_string(type_text(type_name).as_bytes()));
                self.push(")");
            }
            Expr::Like {
                negated,
                kind: LikeKind::Regexp,
                lhs,
                rhs,
                ..
            } => {
                if *negated {
                    self.push("NOT ");
                }
                self.call("regex_matches", &[lhs.as_ref(), rhs.as_ref()]);
            }
            Expr::Like {
                negated,
                kind,
                lhs,
                rhs,
                escape,
            } => {
                self.expr(lhs, true);
                self.push(if *negated { " NOT " } else { " " });
                self.push(match kind {
                    LikeKind::Like => "LIKE",
                    LikeKind::Regexp => unreachable!("written as regex_matches() above"),
                });
                self.push(" ");
                self.expr(rhs, true);
                if let Some(escape) = escape {
                    self.push(" ESCAPE ");
                    self.expr(escape, true);
                }
            }
            Expr::Between {
                negated,
                expr,
                low,
                high,
            } => {
                let (lo, hi, join) = if *negated {
                    (" < ", " > ", " OR ")
                } else {
                    (" >= ", " <= ", " AND ")
                };
                self.push("(");
                self.expr(expr, true);
                self.push(lo);
                self.expr(low, true);
                self.push(")");
                self.push(join);
                self.push("(");
                self.expr(expr, true);
                self.push(hi);
                self.expr(high, true);
                self.push(")");
            }
            Expr::In { negated, expr, rhs } => {
                self.expr(expr, true);
                self.push(if *negated { " NOT IN " } else { " IN " });
                match rhs {
                    InRhs::List(items) if items.is_empty() => self.push("tuple()"),
                    InRhs::List(items) => match items.as_slice() {
                        // `IN ((1, 2))` is the tuple itself: the engine reads the outer
                        // parentheses as grouping.
                        [Expr::Parenthesized(inner)] if inner.len() > 1 => {
                            self.expr(&items[0], false)
                        }
                        _ => {
                            self.push("(");
                            let refs: Vec<&Expr> = items.iter().collect();
                            self.args(&refs);
                            self.push(")");
                        }
                    },
                    InRhs::Select(select) => self.subquery_block(select),
                    InRhs::Table { name, args } => {
                        self.push("(");
                        self.qualified(name.schema.as_deref(), &name.name);
                        if !args.is_empty() {
                            self.push("(");
                            let refs: Vec<&Expr> = args.iter().collect();
                            self.args(&refs);
                            self.push(")");
                        }
                        self.push(")");
                    }
                }
            }
            Expr::Exists { negated, select } => {
                if *negated {
                    self.push("NOT ");
                }
                self.push("exists(");
                self.subquery_block(select);
                self.push(")");
            }
            Expr::Subquery(select) => self.subquery_block(select),
            Expr::Case {
                operand,
                whens,
                else_expr,
            } => {
                let mut args: Vec<&Expr> = Vec::with_capacity(whens.len() * 2 + 2);
                if let Some(operand) = operand {
                    args.push(operand);
                }
                for (when, then) in whens {
                    args.push(when);
                    args.push(then);
                }
                let null = Expr::Literal(Literal::Null);
                args.push(else_expr.as_deref().unwrap_or(&null));
                self.call(
                    if operand.is_some() {
                        "caseWithExpression"
                    } else {
                        "multiIf"
                    },
                    &args,
                );
            }
            Expr::IsNull(expr) => {
                self.expr(expr, true);
                self.push(" IS NULL");
            }
            Expr::NotNull(expr) => {
                self.expr(expr, true);
                self.push(" IS NOT NULL");
            }

            Expr::Parenthesized(items) if items.len() < 2 => {
                let refs: Vec<&Expr> = items.iter().collect();
                self.call("tuple", &refs);
            }
            Expr::Parenthesized(items) => {
                self.push("(");
                let refs: Vec<&Expr> = items.iter().collect();
                self.args(&refs);
                self.push(")");
            }
            Expr::Array(items) => {
                self.push("[");
                let refs: Vec<&Expr> = items.iter().collect();
                self.args(&refs);
                self.push("]");
            }
            Expr::Subscript { expr, index } => {
                self.expr(expr, true);
                self.push("[");
                self.expr(index, false);
                self.push("]");
            }
            Expr::Element { expr, step } => {
                // A column, or a tuple literal (already in parentheses), is written bare
                // before the step; anything else is wrapped: `(f(x)).1`, `(x.1).2`.
                let bare = matches!(expr.as_ref(), Expr::Column { .. })
                    || matches!(expr.as_ref(), Expr::Parenthesized(items) if items.len() > 1);
                if bare {
                    self.expr(expr, false);
                } else {
                    self.push("(");
                    self.expr(expr, false);
                    self.push(")");
                }
                match step {
                    ElementStep::Name(name) => {
                        self.push(".");
                        self.push(&quote_identifier(name));
                    }
                    ElementStep::Index(i) => self.push(&format!(".{i}")),
                    ElementStep::Typed(ty) => self.push(&format!(".:{ty}")),
                    ElementStep::SubObject(name) => {
                        self.push(".^");
                        self.push(&quote_identifier(name));
                    }
                }
            }
            Expr::Interval { expr, unit } => self.call(interval_function(*unit), &[expr.as_ref()]),
        }
    }

    /** Write a literal as the engine writes a constant. */
    pub(super) fn literal(&mut self, lit: &Literal) {
        match lit {
            Literal::Null => self.push("NULL"),
            Literal::Number(n) => self.push(&format_number(n)),
            Literal::Text(text) => self.push(&quote_string(text.as_bytes())),
            Literal::Blob(bytes) => {
                if std::str::from_utf8(bytes).is_ok() {
                    self.push(&quote_string(bytes));
                } else {
                    use std::fmt::Write as _;
                    let mut hex = String::with_capacity(bytes.len() * 2 + 3);
                    hex.push_str("x'");
                    for b in bytes {
                        let _ = write!(&mut hex, "{b:02X}");
                    }
                    hex.push('\'');
                    self.push(&hex);
                }
            }
            Literal::CurrentDate => self.push("CURRENT_DATE"),
            Literal::CurrentTimestamp => self.push("CURRENT_TIMESTAMP"),
            Literal::True => self.push("true"),
            Literal::False => self.push("false"),
        }
    }

    /**
     * Write a unary operator: `-x`, with the operand in parentheses when it is a
     * literal (`-(1)`, which a `-` folded into the number would not be) or an operator;
     * `NOT x`; a `+` is not written.
     */
    fn unary(&mut self, op: UnaryOp, operand: &Expr) {
        match op {
            UnaryOp::Positive => self.expr(operand, false),
            UnaryOp::Negative => {
                self.push("-");
                if matches!(operand, Expr::Literal(_)) && !is_operator(operand) {
                    self.push("(");
                    self.expr(operand, false);
                    self.push(")");
                } else {
                    self.expr(operand, true);
                }
            }
            UnaryOp::Not => {
                self.push("NOT ");
                self.expr(operand, true);
            }
            UnaryOp::BitNot => {
                self.push("~");
                self.expr(operand, true);
            }
        }
    }

    /** Write `name(args)`. */
    fn call(&mut self, name: &str, args: &[&Expr]) {
        self.push(name);
        self.push("(");
        self.args(args);
        self.push(")");
    }

    /** Write `args` separated by `, `, none of them in operator parentheses. */
    pub(super) fn args(&mut self, args: &[&Expr]) {
        for (i, arg) in args.iter().enumerate() {
            if i > 0 {
                self.push(", ");
            }
            self.expr(arg, false);
        }
    }

    /** Write a name, qualified by `schema` when there is one. */
    pub(crate) fn qualified(&mut self, schema: Option<&str>, name: &str) {
        if let Some(schema) = schema {
            self.push(&quote_identifier(schema));
            self.push(".");
        }
        self.push(&quote_identifier(name));
    }

    /**
     * Write ordering terms on one line: `x ASC`, `y DESC NULLS LAST`,
     * `s ASC COLLATE 'tr'`.
     */
    pub(crate) fn ordering_terms(&mut self, terms: &[OrderingTerm]) {
        for (i, term) in terms.iter().enumerate() {
            if i > 0 {
                self.push(", ");
            }
            self.ordering_term(term);
        }
    }

    /** Write one ordering term with its direction, which the engine always writes. */
    pub(crate) fn ordering_term(&mut self, term: &OrderingTerm) {
        self.expr(&term.expr, false);
        self.push(if term.order == Some(SortOrder::Desc) {
            " DESC"
        } else {
            " ASC"
        });
        match term.nulls {
            Some(NullsOrder::First) => self.push(" NULLS FIRST"),
            Some(NullsOrder::Last) => self.push(" NULLS LAST"),
            None => {}
        }
        if let Some(locale) = &term.locale {
            self.push(" COLLATE ");
            self.push(&quote_string(locale.as_bytes()));
        }
        if let Some(fill) = &term.with_fill {
            self.push(" WITH FILL");
            if let Some(from) = &fill.from {
                self.push(" FROM ");
                self.expr(from, false);
            }
            if let Some(to) = &fill.to {
                self.push(" TO ");
                self.expr(to, false);
            }
            if let Some(step) = &fill.step {
                self.push(" STEP ");
                self.expr(step, false);
            }
            if let Some(staleness) = &fill.staleness {
                self.push(" STALENESS ");
                self.expr(staleness, false);
            }
        }
    }

    /**
     * Write a window definition in parentheses: the base window, `PARTITION BY`,
     * `ORDER BY`, and the frame, which the engine always writes as `BETWEEN ... AND
     * ...` (a short frame ends at `CURRENT ROW`).
     */
    pub(crate) fn window_spec(&mut self, spec: &WindowSpec) {
        self.push("(");
        let mut first = true;
        let mut sep = |w: &mut Writer| {
            if !first {
                w.push(" ");
            }
            first = false;
        };
        if let Some(base) = &spec.base {
            sep(self);
            self.push(&quote_identifier(base));
        }
        if !spec.partition_by.is_empty() {
            sep(self);
            self.push("PARTITION BY ");
            let refs: Vec<&Expr> = spec.partition_by.iter().collect();
            self.args(&refs);
        }
        if !spec.order_by.is_empty() {
            sep(self);
            self.push("ORDER BY ");
            self.ordering_terms(&spec.order_by);
        }
        if let Some(frame) = &spec.frame {
            sep(self);
            self.frame(frame);
        }
        self.push(")");
    }

    /** Write a window frame. */
    fn frame(&mut self, frame: &WindowFrame) {
        self.push(match frame.units {
            FrameUnits::Rows => "ROWS BETWEEN ",
            FrameUnits::Range => "RANGE BETWEEN ",
            FrameUnits::Groups => "GROUPS BETWEEN ",
        });
        self.frame_bound(&frame.start);
        self.push(" AND ");
        match &frame.end {
            Some(end) => self.frame_bound(end),
            None => self.push("CURRENT ROW"),
        }
        if let Some(exclude) = frame.exclude {
            self.push(match exclude {
                FrameExclude::CurrentRow => " EXCLUDE CURRENT ROW",
                FrameExclude::Group => " EXCLUDE GROUP",
                FrameExclude::Ties => " EXCLUDE TIES",
                FrameExclude::NoOthers => " EXCLUDE NO OTHERS",
            });
        }
    }

    /** Write one bound of a window frame. */
    fn frame_bound(&mut self, bound: &FrameBound) {
        match bound {
            FrameBound::UnboundedPreceding => self.push("UNBOUNDED PRECEDING"),
            FrameBound::Preceding(e) => {
                self.expr(e, false);
                self.push(" PRECEDING");
            }
            FrameBound::CurrentRow => self.push("CURRENT ROW"),
            FrameBound::Following(e) => {
                self.expr(e, false);
                self.push(" FOLLOWING");
            }
            FrameBound::UnboundedFollowing => self.push("UNBOUNDED FOLLOWING"),
        }
    }
}
