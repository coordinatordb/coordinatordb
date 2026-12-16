use coordinator_sql::{
    BinaryOp, ElementStep, Expr, FunctionArgs, Literal, NumberValue, QueryParam, UnaryOp,
};
use coordinator_types::write_f64_text;

use crate::bind::scope::Scope;
use crate::bind::subcolumn::subcolumn_name;

/**
 * The output name for a result-column expression without an explicit alias.
 *
 * A bare column is named by its column name alone (the qualifier is dropped); any other
 * expression is rendered back to compact SQL text, which may differ from the original
 * source in whitespace and casing.
 *
 * # Examples
 *
 * ```
 * use coordinator_plan::result_column_name;
 * use coordinator_sql::{BinaryOp, Expr, Literal};
 *
 * let a = Expr::Column {
 *     schema: None,
 *     table: Some("t".into()),
 *     name: "a".into(),
 * };
 * assert_eq!(result_column_name(&a), "a");
 *
 * let sum = Expr::Binary {
 *     op: BinaryOp::Add,
 *     left: Box::new(a),
 *     right: Box::new(Expr::Literal(Literal::number(1))),
 * };
 * assert_eq!(result_column_name(&sum), "t.a+1");
 * ```
 */
pub fn result_column_name(e: &Expr) -> String {
    match e {
        // A bare column is named exactly by its column name (not the qualifier).
        Expr::Column { name, .. } => name.clone(),
        // A single parenthesized expression is named by its inner expression.
        Expr::Parenthesized(list) if list.len() == 1 => result_column_name(&list[0]),
        other => render(other),
    }
}

/**
 * The output name of the result column `e` without an alias, read in `scope`: a column
 * with a subcolumn is named by the column and the subcolumn without the table, as in
 * The engine (`n.null` for `t.n.null`, ``j.a.:`Int64` ``); any other expression as
 * [`result_column_name`] names it.
 *
 * # Examples
 *
 * ```ignore
 * // Over `t(n Nullable(UInt8))`:
 * assert_eq!(output_column_name(&scope, &expr_of("t.n.null")), "n.null");
 * assert_eq!(output_column_name(&scope, &expr_of("t.n")), "n");
 * ```
 */
pub(crate) fn output_column_name(scope: &Scope, e: &Expr) -> String {
    subcolumn_name(scope, e).unwrap_or_else(|| result_column_name(e))
}

/** Render an expression back to a canonical SQL-ish string for use as a label. */
fn render(e: &Expr) -> String {
    match e {
        Expr::Literal(lit) => render_literal(lit),
        Expr::Param(param) => match param {
            QueryParam::Positional(index) => format!("${index}"),
            QueryParam::Named {
                name,
                type_name: None,
            } => format!(":{name}"),
            QueryParam::Named {
                name,
                type_name: Some(ty),
            } => format!("{{{name}:{ty}}}"),
        },
        Expr::Default => "DEFAULT".to_string(),
        Expr::Column {
            schema,
            table,
            name,
            ..
        } => {
            let mut s = String::new();
            if let Some(sc) = schema {
                s.push_str(sc);
                s.push('.');
            }
            if let Some(t) = table {
                s.push_str(t);
                s.push('.');
            }
            s.push_str(name);
            s
        }
        Expr::Unary { op, expr } => format!("{}{}", render_unary(*op), render(expr)),
        Expr::Lambda { parameters, body } => {
            format!("({}) -> {}", parameters.join(","), render(body))
        }
        Expr::Binary { op, left, right } => {
            format!("{}{}{}", render(left), render_binary(*op), render(right))
        }
        Expr::Function {
            name,
            distinct,
            args,
            order_by,
            within_group,
            ..
        } => {
            let inner = match args {
                FunctionArgs::Star => "*".to_string(),
                FunctionArgs::Empty => String::new(),
                FunctionArgs::List(list) => list.iter().map(render).collect::<Vec<_>>().join(","),
            };
            let d = if *distinct { "DISTINCT " } else { "" };
            if *within_group {
                let ob = order_by
                    .iter()
                    .map(|t| render(&t.expr))
                    .collect::<Vec<_>>()
                    .join(",");
                format!("{name}({d}{inner}) WITHIN GROUP (ORDER BY {ob})")
            } else if !order_by.is_empty() {
                let ob = order_by
                    .iter()
                    .map(|t| render(&t.expr))
                    .collect::<Vec<_>>()
                    .join(",");
                format!("{name}({d}{inner} ORDER BY {ob})")
            } else {
                format!("{name}({d}{inner})")
            }
        }
        Expr::Cast { expr, type_name } => format!("CAST({} AS {})", render(expr), type_name),
        Expr::Parenthesized(list) => {
            format!(
                "({})",
                list.iter().map(render).collect::<Vec<_>>().join(",")
            )
        }
        Expr::IsNull(x) => format!("{} ISNULL", render(x)),
        Expr::NotNull(x) => format!("{} NOTNULL", render(x)),
        // Less-common forms: a plausible rendering, not a source reproduction.
        Expr::Between {
            negated,
            expr,
            low,
            high,
        } => format!(
            "{}{} BETWEEN {} AND {}",
            render(expr),
            if *negated { " NOT" } else { "" },
            render(low),
            render(high)
        ),
        Expr::Like { negated, lhs, .. } => {
            format!(
                "{}{} LIKE ...",
                render(lhs),
                if *negated { " NOT" } else { "" }
            )
        }
        Expr::In { negated, expr, .. } => {
            format!(
                "{}{} IN (...)",
                render(expr),
                if *negated { " NOT" } else { "" }
            )
        }
        Expr::Case { .. } => "CASE".to_string(),
        Expr::Exists { .. } => "EXISTS (...)".to_string(),
        Expr::Subquery(_) => "(subquery)".to_string(),

        Expr::Array(list) => format!(
            "[{}]",
            list.iter().map(render).collect::<Vec<_>>().join(",")
        ),
        Expr::Subscript { expr, index } => format!("{}[{}]", render(expr), render(index)),
        Expr::Element { expr, step } => match step {
            ElementStep::Name(name) => format!("{}.{name}", render(expr)),
            ElementStep::Index(i) => format!("{}.{i}", render(expr)),
            ElementStep::Typed(ty) => format!("{}.:{ty}", render(expr)),
            ElementStep::SubObject(name) => format!("{}.^{name}", render(expr)),
        },
        Expr::Interval { expr, unit } => format!(
            "INTERVAL {} {}",
            render(expr),
            unit.name().to_ascii_uppercase()
        ),
    }
}

/** Render a literal as SQL text (a blob is abbreviated to `x'..'`). */
fn render_literal(lit: &Literal) -> String {
    match lit {
        Literal::Null => "NULL".to_string(),
        // The number's value: an integer in decimal (`0x10` is
        // `16`), a float as its shortest text with a `.` when it reads as an integer
        // (`1e3` is `1000.`).
        Literal::Number(n) => match n.value {
            NumberValue::UInt64(u) => u.to_string(),
            NumberValue::Int64(i) => i.to_string(),
            NumberValue::Float64(f) => {
                let mut text = Vec::new();
                write_f64_text(f, &mut text);
                let mut name = String::from_utf8(text).expect("float text is ASCII");
                if name.bytes().all(|b| b.is_ascii_digit() || b == b'-') {
                    name.push('.');
                }
                name
            }
        },
        Literal::Text(s) => format!("'{}'", s.replace('\'', "''")),
        Literal::Blob(_) => "x'..'".to_string(),
        Literal::True => "TRUE".to_string(),
        Literal::False => "FALSE".to_string(),
        Literal::CurrentDate => "CURRENT_DATE".to_string(),
        Literal::CurrentTimestamp => "CURRENT_TIMESTAMP".to_string(),
    }
}

/** The SQL spelling of a prefix operator, including the trailing space after `NOT`. */
fn render_unary(op: UnaryOp) -> &'static str {
    match op {
        UnaryOp::Negative => "-",
        UnaryOp::Positive => "+",
        UnaryOp::Not => "NOT ",
        UnaryOp::BitNot => "~",
    }
}

/**
 * The SQL spelling of a binary operator. Symbolic operators render without spaces
 * (`a+1`); keyword operators carry their own surrounding spaces (`a AND b`).
 */
fn render_binary(op: BinaryOp) -> &'static str {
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
        BinaryOp::Ne => "<>",
        BinaryOp::Is => " IS ",
        BinaryOp::IsNot => " IS NOT ",
        BinaryOp::And => " AND ",
        BinaryOp::Or => " OR ",
    }
}
