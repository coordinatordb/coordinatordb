/*!
 * Parser tests: expression precedence, the core statements, multi-statement
 * programs, literal/identifier lexing, and the loud-failure gaps.
 *
 * Precedence is checked with a compact s-expression rendering (`se`) so a test
 * reads as `input -> fully-parenthesized shape`, which pins associativity and
 * binding power independently of evaluation.
 */

use crate::ast_ddl::*;
use crate::ast_dml::*;
use crate::ast_expr::*;
use crate::ast_select::*;
use crate::ast_stmt::*;
use crate::parse;
use crate::parser::{parse_expr_str, parse_one};
use coordinator_types::{ErrorCode, Value};

#[test]
fn keywords_can_start_nested_table_function_arguments() {
    for sql in [
        "SELECT * FROM loop(values((1))) LIMIT 3",
        "SELECT * FROM loop(format(sql_values, 'a UInt8', '(1)')) LIMIT 3",
        "SELECT * FROM loop(null('x UInt8')) LIMIT 1",
    ] {
        let statement = parse_one(sql).unwrap();
        let Statement::Select(select) = statement else {
            panic!("SELECT expected")
        };
        let SelectBody::Select(SelectCore::Query {
            from: Some(JoinTree::Table(TableOrSubquery::TableFunction { args, .. })),
            ..
        }) = &select.body
        else {
            panic!("table function expected")
        };
        assert!(
            matches!(
                &args[0],
                TableFunctionArg::Expr(Expr::Function {
                    params,
                    args: FunctionArgs::List(_),
                    filter: None,
                    over: None,
                    ..
                }) if params.is_empty()
            ),
            "{sql}: {:?}",
            args[0]
        );
    }
}

// --- s-expression rendering of an expression (precedence oracle) -------------

/** The s-expression symbol for a binary operator. */
fn op_sym(op: BinaryOp) -> &'static str {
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
        BinaryOp::Is => "is",
        BinaryOp::IsNot => "isnot",
        BinaryOp::And => "and",
        BinaryOp::Or => "or",
    }
}

/** Render a literal as an s-expression atom. */
fn lit(l: &Literal) -> String {
    match l {
        Literal::Null => "null".into(),
        Literal::Number(n) => n.text.clone(),
        Literal::Text(t) => format!("'{t}'"),
        Literal::Blob(b) => format!("blob{}", b.len()),
        Literal::CurrentDate => "CURRENT_DATE".into(),
        Literal::CurrentTimestamp => "CURRENT_TIMESTAMP".into(),
        Literal::True => "true".into(),
        Literal::False => "false".into(),
    }
}

/** Render expressions as space-separated s-expressions. */
fn join(exprs: &[Expr]) -> String {
    exprs.iter().map(sexpr).collect::<Vec<_>>().join(" ")
}

/** Render an expression as a fully parenthesized s-expression. */
fn sexpr(e: &Expr) -> String {
    match e {
        Expr::Literal(l) => lit(l),
        Expr::Param(p) => match p {
            crate::QueryParam::Positional(n) => format!("${n}"),
            crate::QueryParam::Named {
                name,
                type_name: None,
            } => format!(":{name}"),
            crate::QueryParam::Named {
                name,
                type_name: Some(ty),
            } => format!("{{{name}:{ty}}}"),
        },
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
        Expr::Unary { op, expr } => {
            let o = match op {
                UnaryOp::Negative => "neg",
                UnaryOp::Positive => "pos",
                UnaryOp::Not => "not",
                UnaryOp::BitNot => "bitnot",
            };
            format!("({o} {})", sexpr(expr))
        }
        Expr::Binary { op, left, right } => {
            format!("({} {} {})", op_sym(*op), sexpr(left), sexpr(right))
        }
        Expr::Lambda { parameters, body } => {
            format!("(lambda ({}) {})", parameters.join(" "), sexpr(body))
        }
        Expr::Function {
            name,
            distinct,
            args,
            ..
        } => {
            let a = match args {
                FunctionArgs::Star => "*".into(),
                FunctionArgs::Empty => String::new(),
                FunctionArgs::List(l) => join(l),
            };
            let d = if *distinct { "distinct " } else { "" };
            format!("({name} {d}{a})")
        }
        Expr::Cast { expr, type_name } => format!("(cast {} {type_name})", sexpr(expr)),
        Expr::Like {
            negated,
            kind,
            lhs,
            rhs,
            escape,
        } => {
            let k = match kind {
                LikeKind::Like => "like",
                LikeKind::Regexp => "regexp",
            };
            let n = if *negated { "not-" } else { "" };
            match escape {
                Some(esc) => format!(
                    "({n}{k} {} {} escape {})",
                    sexpr(lhs),
                    sexpr(rhs),
                    sexpr(esc)
                ),
                None => format!("({n}{k} {} {})", sexpr(lhs), sexpr(rhs)),
            }
        }
        Expr::Between {
            negated,
            expr,
            low,
            high,
        } => {
            let n = if *negated { "not-" } else { "" };
            format!(
                "({n}between {} {} {})",
                sexpr(expr),
                sexpr(low),
                sexpr(high)
            )
        }
        Expr::In { negated, expr, rhs } => {
            let n = if *negated { "not-" } else { "" };
            let r = match rhs {
                InRhs::List(l) => format!("list[{}]", join(l)),
                InRhs::Select(_) => "select".into(),
                InRhs::Table { name, .. } => format!("table:{}", name.name),
            };
            format!("({n}in {} {r})", sexpr(expr))
        }
        Expr::Exists { negated, .. } => {
            let n = if *negated { "not-" } else { "" };
            format!("({n}exists select)")
        }
        Expr::Subquery(_) => "(subquery)".into(),
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            let mut s = String::from("(case");
            if let Some(o) = operand {
                s.push(' ');
                s.push_str(&sexpr(o));
            }
            for (c, r) in whens {
                s.push_str(&format!(" when {} then {}", sexpr(c), sexpr(r)));
            }
            if let Some(e) = else_expr {
                s.push_str(&format!(" else {}", sexpr(e)));
            }
            s.push(')');
            s
        }
        Expr::IsNull(e) => format!("(isnull {})", sexpr(e)),
        Expr::NotNull(e) => format!("(notnull {})", sexpr(e)),
        Expr::Parenthesized(l) => format!("(row {})", join(l)),
        Expr::Array(l) => format!("[{}]", join(l)),
        Expr::Subscript { expr, index } => format!("(at {} {})", sexpr(expr), sexpr(index)),
        Expr::Element { expr, step } => match step {
            ElementStep::Name(n) => format!("(. {} {n})", sexpr(expr)),
            ElementStep::Index(i) => format!("(. {} #{i})", sexpr(expr)),
            ElementStep::Typed(t) => format!("(.: {} {t})", sexpr(expr)),
            ElementStep::SubObject(n) => format!("(.^ {} {n})", sexpr(expr)),
        },
        Expr::Interval { expr, unit } => format!("(interval {} {})", sexpr(expr), unit.name()),
        Expr::Default => "default".into(),
    }
}

/** The number literal `text` with `value`, as an expression. */
fn num(text: &str, value: NumberValue) -> Expr {
    Expr::Literal(Literal::Number(NumberLiteral {
        text: text.into(),
        value,
    }))
}

/** Parse a standalone expression and render it as an s-expression. */
fn se(sql: &str) -> String {
    sexpr(&parse_expr_str(sql).unwrap_or_else(|e| panic!("parse {sql:?}: {e:?}")))
}

/** The one core of `sel`, a query that is not a compound. */
fn only_core(sel: &Select) -> &SelectCore {
    match &sel.body {
        SelectBody::Select(core) => core,
        SelectBody::Paren(_) | SelectBody::Compound { .. } => panic!("not a single core: {sel:?}"),
    }
}

/** Parse `sql` and return its first statement, panicking on a parse error. */
fn one(sql: &str) -> Statement {
    parse_one(sql).unwrap_or_else(|e| panic!("parse {sql:?}: {e:?}"))
}

// --- expression precedence ---------------------------------------------------

#[test]
fn precedence_arithmetic() {
    assert_eq!(se("1+2*3"), "(+ 1 (* 2 3))");
    assert_eq!(se("1*2+3"), "(+ (* 1 2) 3)");
    assert_eq!(se("(1+2)*3"), "(* (+ 1 2) 3)");
    assert_eq!(se("10-2-3"), "(- (- 10 2) 3)");
    assert_eq!(se("2*-3"), "(* 2 -3)");
    assert_eq!(se("a/b%c"), "(% (/ a b) c)");
}

#[test]
fn precedence_boolean() {
    assert_eq!(se("a AND b OR c"), "(or (and a b) c)");
    assert_eq!(se("a OR b AND c"), "(or a (and b c))");
    assert_eq!(se("NOT a = b"), "(not (= a b))");
    assert_eq!(se("NOT a AND b"), "(and (not a) b)");
    assert_eq!(se("a = b AND c = d"), "(and (= a b) (= c d))");
}

#[test]
fn precedence_concat_bitwise_and_unary() {
    assert_eq!(se("-a || b"), "(|| (neg a) b)");
    assert_eq!(se("a || b || c"), "(|| (|| a b) c)");
    // bitwise binds tighter than comparison; comparison tighter than equality.
    assert_eq!(se("a = b < c"), "(= a (< b c))");
    assert_eq!(se("a < b = c"), "(= (< a b) c)");
    assert_eq!(se("a = b = c"), "(= (= a b) c)");
}

#[test]
fn between_like_in() {
    assert_eq!(se("a BETWEEN 1 AND 2 AND c"), "(and (between a 1 2) c)");
    assert_eq!(se("x NOT BETWEEN 1 AND 2"), "(not-between x 1 2)");
    assert_eq!(
        se("name LIKE 'a%' ESCAPE '!'"),
        "(like name 'a%' escape '!')"
    );
    assert_eq!(se("x NOT LIKE 'p'"), "(not-like x 'p')");
    assert_eq!(se("x NOT IN (1, 2, 3)"), "(not-in x list[1 2 3])");
    assert_eq!(se("x IN ()"), "(in x list[])");
    assert_eq!(se("x IN tuple()"), "(in x list[])");
    assert_eq!(se("x IN (SELECT id FROM t)"), "(in x select)");
    assert_eq!(se("x IN t"), "(in x table:t)");
}

#[test]
fn is_and_null_forms() {
    assert_eq!(se("a IS NULL"), "(isnull a)");
    assert_eq!(se("a IS NOT NULL"), "(notnull a)");
    assert_eq!(se("a <=> b"), "(is a b)");
    assert_eq!(se("a <=> b = c"), "(= (is a b) c)");
    assert_eq!(se("a IS NOT DISTINCT FROM b"), "(is a b)");
    assert_eq!(se("a IS DISTINCT FROM b"), "(isnot a b)");
    assert_eq!(se("a IS DISTINCT FROM b = c"), "(= (isnot a b) c)");
    assert_eq!(se("a <= b"), "(<= a b)");
    assert_eq!(
        parse_expr_str("a IS NOT DISTINCT FROM")
            .unwrap_err()
            .error_code(),
        ErrorCode::IncompleteInput
    );
    for invalid in ["a IS b", "a IS NOT b", "a IS DISTINCT b"] {
        assert_eq!(
            parse_expr_str(invalid).unwrap_err().error_code(),
            ErrorCode::SyntaxError,
            "{invalid}"
        );
    }
}

#[test]
fn functions_case_cast_exists() {
    assert_eq!(se("f(g(x), y)"), "(f (g x) y)");
    assert_eq!(se("count(*)"), "(count *)");
    assert_eq!(se("count(DISTINCT x)"), "(count distinct x)");
    assert_eq!(se("now()"), "(now )");
    assert_eq!(
        se("CASE WHEN a THEN 1 ELSE 2 END"),
        "(case when a then 1 else 2)"
    );
    assert_eq!(
        se("CASE x WHEN 1 THEN 'a' WHEN 2 THEN 'b' END"),
        "(case x when 1 then 'a' when 2 then 'b')"
    );
    assert_eq!(se("CAST(x AS INTEGER)"), "(cast x INTEGER)");
    assert_eq!(se("CAST(x AS VARCHAR(10))"), "(cast x VARCHAR(10))");
    assert_eq!(se("EXISTS (SELECT 1)"), "(exists select)");
    assert_eq!(se("NOT EXISTS (SELECT 1)"), "(not (exists select))");
}

#[test]
fn ordinary_function_calls_have_native_argument_lists() {
    // A normal argument list remains a function expression.
    let e = parse_expr_str("count(x)").expect("parse");
    match &e {
        Expr::Function { .. } => {}
        other => panic!("expected a function call, got {other:?}"),
    }
}

#[test]
fn parametric_aggregate_calls_keep_both_argument_lists() {
    let e = parse_expr_str("quantile(0.9)(x)").expect("parse");
    let Expr::Function {
        name, params, args, ..
    } = &e
    else {
        panic!("expected a function call, got {e:?}");
    };
    assert_eq!(name, "quantile");
    assert_eq!(params.len(), 1);
    assert!(matches!(&params[0], Literal::Number(_)));
    assert!(matches!(args, FunctionArgs::List(items) if items.len() == 1));

    let e = parse_expr_str("groupArrayInsertAt(NULL, 0)(x, y)").expect("parse");
    let Expr::Function { params, .. } = &e else {
        panic!("expected a function call, got {e:?}");
    };
    assert_eq!(params, &[Literal::Null, Literal::number(0)]);
}

#[test]
fn columns_params_literals() {
    assert_eq!(se("a"), "a");
    assert_eq!(se("t.a"), "t.a");
    assert_eq!(se("s.t.a"), "s.t.a");
    assert_eq!(se("$y"), "$y");
    assert_eq!(se("TRUE"), "true");
    assert_eq!(se("FALSE"), "false");
    assert_eq!(se("NULL"), "null");
    assert_eq!(se("CURRENT_TIMESTAMP"), "CURRENT_TIMESTAMP");
    assert_eq!(se("(1, 2, 3)"), "(row 1 2 3)");
    assert_eq!(se("(a)"), "a");
}

// --- Numbers, casts, arrays, tuples, steps, and intervals ---------------------

#[test]
fn a_sign_before_a_number_folds_into_the_literal() {
    // The engine: `-1` is one literal, so its type is Int8; `-(1)` negates UInt8 1.
    assert_eq!(
        parse_expr_str("-1").unwrap(),
        num("-1", NumberValue::Int64(-1))
    );
    assert_eq!(
        parse_expr_str("- 1").unwrap(),
        num("-1", NumberValue::Int64(-1))
    );
    assert_eq!(
        parse_expr_str("-0").unwrap(),
        num("-0", NumberValue::UInt64(0))
    );
    assert_eq!(
        parse_expr_str("-9223372036854775808").unwrap(),
        num("-9223372036854775808", NumberValue::Int64(i64::MIN))
    );
    assert_eq!(
        parse_expr_str("-9223372036854775809").unwrap(),
        num(
            "-9223372036854775809",
            NumberValue::Float64(-9223372036854775809.0)
        )
    );
    assert_eq!(
        parse_expr_str("-1.5").unwrap(),
        num("-1.5", NumberValue::Float64(-1.5))
    );
    assert_eq!(se("-(1)"), "(neg 1)");
    assert_eq!(se("- -1"), "(neg -1)");
    assert_eq!(se("2-1"), "(- 2 1)");
    assert_eq!(se("-x"), "(neg x)");
}

#[test]
fn values_of_number_literals() {
    // As the engine reads them: a hex integer of up to 64 bits is that unsigned value, a
    // longer one a Float64, and a folded sign negates the reading.
    let value = |sql: &str| {
        let Expr::Literal(Literal::Number(n)) = &parse_expr_str(sql).unwrap() else {
            panic!("{sql}")
        };
        n.value.to_value()
    };
    assert_eq!(value("0xFFFFFFFFFFFFFFFF"), Value::UInt64(u64::MAX));
    assert_eq!(
        value("-0xFFFFFFFFFFFFFFFF"),
        Value::Float64(-18446744073709551615.0)
    );
    assert_eq!(value("-0x8000000000000000"), Value::Int64(i64::MIN));
    assert_eq!(
        value("0x1FFFFFFFFFFFFFFFF"),
        Value::Float64(36893488147419103231.0)
    );
    assert_eq!(value("9223372036854775808"), Value::UInt64(1 << 63));
    assert_eq!(value("-0"), Value::UInt64(0));
    assert_eq!(value("1_000"), Value::UInt64(1000));
    assert_eq!(value("-2.5"), Value::Float64(-2.5));
}

#[test]
fn casts_in_three_forms() {
    assert_eq!(se("CAST(x AS Nullable(Int8))"), "(cast x Nullable(Int8))");
    assert_eq!(
        se("CAST(x, 'Map(String, UInt8)')"),
        "(cast x Map(String, UInt8))"
    );
    assert_eq!(se("x::Int32"), "(cast x Int32)");
    assert_eq!(se("x::Int32::String"), "(cast (cast x Int32) String)");
    assert_eq!(se("-x::Int8"), "(neg (cast x Int8))");
    assert_eq!(
        se("f(x)::DateTime64(3, 'UTC')"),
        "(cast (f x) DateTime64(3,'UTC'))"
    );
    assert_eq!(
        parse("SELECT CAST(x AS 'Int8')").unwrap_err().error_code(),
        ErrorCode::SyntaxError
    );
    assert_eq!(
        parse("SELECT CAST(x)").unwrap_err().error_code(),
        ErrorCode::SyntaxError
    );
    // A type after the comma that is not one string literal is the call `CAST(x, type)`,
    // whose type name the binder computes.
    assert_eq!(
        se("CAST(x, concat('UInt', '8'))"),
        "(CAST x (concat 'UInt' '8'))"
    );
    assert_eq!(se("CAST(x, 'UInt' || '8')"), "(CAST x (|| 'UInt' '8'))");
    assert_eq!(se("CAST(x, t)"), "(CAST x t)");
}

#[test]
fn a_dot_before_parentheses_is_tuple_element() {
    // `x.(e)` is the engine's `tuple_element(x, e)`, after any expression.
    assert_eq!(se("t.(1 + 1)"), "(tuple_element t (+ 1 1))");
    assert_eq!(
        se("(1, 'a').(concat('', 'y'))"),
        "(tuple_element (row 1 'a') (concat '' 'y'))"
    );
    assert_eq!(se("a[1].(2).1"), "(. (tuple_element (at a 1) 2) #1)");
    assert_eq!(
        parse("SELECT t.(1").unwrap_err().error_code(),
        ErrorCode::IncompleteInput
    );
}

#[test]
fn double_colon_casts_the_source_text_of_a_literal() {
    // The engine reads the text of a literal as the target type: `-1::UInt8` fails to
    // parse '-1', and `[1, 2]::Array(UInt8)` reads '[1, 2]'.
    assert_eq!(se("-1::UInt8"), "(cast '-1' UInt8)");
    assert_eq!(se("- 1::Int8"), "(cast '- 1' Int8)");
    assert_eq!(se("1e3::Decimal(10, 2)"), "(cast '1e3' Decimal(10,2))");
    assert_eq!(se("0x10::String"), "(cast '0x10' String)");
    assert_eq!(
        se("[1, /* c */ 2]::Array(UInt8)"),
        "(cast '[1, /* c */ 2]' Array(UInt8))"
    );
    assert_eq!(se("(1, 'a')::String"), "(cast '(1, 'a')' String)");
    assert_eq!(se("(1)::String"), "(cast '(1)' String)");
    // A string or blob is cast as its value; a literal with NULL or an expression in
    // it, and any other expression, as the value too.
    assert_eq!(se("'1'::Int8"), "(cast '1' Int8)");
    assert_eq!(se("x'41'::String"), "(cast blob1 String)");
    assert_eq!(
        se("[NULL]::Array(Nullable(Int8))"),
        "(cast [null] Array(Nullable(Int8)))"
    );
    assert_eq!(se("[1 + 1]::String"), "(cast [(+ 1 1)] String)");
    assert_eq!(se("NULL::Int8"), "(cast null Int8)");
}

#[test]
fn double_colon_reads_one_word_of_a_type_name() {
    // Only SQL's multi-word names take a second word, so an alias can follow.
    let Statement::Select(sel) =
        one("SELECT x::Int32 y, x::DOUBLE PRECISION z, x::INT UNSIGNED, x::INT(11) UNSIGNED")
    else {
        panic!()
    };
    let SelectBody::Select(SelectCore::Query { columns, .. }) = &sel.body else {
        panic!()
    };
    let shapes: Vec<String> = columns
        .iter()
        .map(|c| match c {
            ResultColumn::Expr { expr, alias } => {
                format!("{} {}", sexpr(expr), alias.as_deref().unwrap_or("-"))
            }
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(
        shapes,
        [
            "(cast x Int32) y",
            "(cast x DOUBLE PRECISION) z",
            "(cast x INT UNSIGNED) -",
            "(cast x INT(11) UNSIGNED) -"
        ]
    );
}

#[test]
fn type_names_keep_their_arguments() {
    let types = |sql: &str| -> Vec<String> {
        let Statement::CreateTable(ct) = one(sql) else {
            panic!("{sql}")
        };
        let CreateTableBody::Columns { columns, .. } = &ct.body else {
            panic!("{sql}")
        };
        columns
            .iter()
            .map(|c| c.type_name.clone().unwrap_or_default())
            .collect()
    };
    assert_eq!(
        types(
            "CREATE TABLE t (a Nullable(Int8), b Decimal(10, 2), c Enum8('a' = -1, 'b''c' = 2), \
             d Tuple(x Int8, `y z` Array(String)), e DateTime64(3, 'Europe/Moscow'), \
             f AggregateFunction(quantiles(0.5, 0.9), UInt64), g JSON(max_dynamic_paths = 8, a.b UInt32, SKIP REGEXP 'x'), \
             h VARCHAR (+5), i INT(11) UNSIGNED, j DOUBLE PRECISION, k Enum('a\\b' = 1), \
             l Int32 REALIZED (1), m SET)"
        ),
        [
            "Nullable(Int8)",
            "Decimal(10,2)",
            "Enum8('a'=-1,'b''c'=2)",
            "Tuple(x Int8,`y z` Array(String))",
            "DateTime64(3,'Europe/Moscow')",
            "AggregateFunction(quantiles(0.5,0.9),UInt64)",
            "JSON(max_dynamic_paths=8,a.b UInt32,SKIP REGEXP 'x')",
            "VARCHAR(5)",
            "INT(11) UNSIGNED",
            "DOUBLE PRECISION",
            "Enum('a\u{8}'=1)",
            "Int32",
            "SET",
        ]
    );
    // `SET` remains a type name in type position even though it is reserved elsewhere.
    assert_eq!(se("x::SET"), "(cast x SET)");
    assert_eq!(se("CAST(x AS set)"), "(cast x set)");
    // Type names use one family word, followed by optional parameters.
    assert_eq!(
        parse("CREATE TABLE t (a UNSIGNED BIG INT)")
            .unwrap_err()
            .error_code(),
        ErrorCode::SyntaxError
    );
    for sql in [
        "CREATE TABLE t (a Nullable(Int8)",
        "CREATE TABLE t (a Array(Int8;",
    ] {
        let code = parse(sql).unwrap_err().error_code();
        assert!(
            matches!(code, ErrorCode::SyntaxError | ErrorCode::IncompleteInput),
            "{sql}: {code:?}"
        );
    }
}

#[test]
fn arrays_and_subscripts() {
    assert_eq!(se("[]"), "[]");
    assert_eq!(se("[1, [2, 3], 'a']"), "[1 [2 3] 'a']");
    assert_eq!(se("a[1]"), "(at a 1)");
    assert_eq!(se("a[1][i + 1]"), "(at (at a 1) (+ i 1))");
    assert_eq!(se("[1, 2][1]"), "(at [1 2] 1)");
    assert_eq!(se("m['k'] = 1"), "(= (at m 'k') 1)");
    assert_eq!(se("-a[1]"), "(neg (at a 1))");
    assert_eq!(
        parse("SELECT [1, 2,]").unwrap_err().error_code(),
        ErrorCode::SyntaxError
    );
    assert_eq!(
        parse("SELECT a[1").unwrap_err().error_code(),
        ErrorCode::IncompleteInput
    );
}

#[test]
fn tuples_in_parentheses() {
    assert_eq!(se("()"), "(row )");
    assert_eq!(se("(1,)"), "(row 1)");
    assert_eq!(se("(1, 2,)"), "(row 1 2)");
    assert_eq!(se("(1)"), "1");
    assert_eq!(se("((1, 2), 3)"), "(row (row 1 2) 3)");
}

#[test]
fn steps_after_a_dot() {
    // Up to three names are a column reference; further steps, and steps after
    // anything but a name, are element accesses.
    assert_eq!(se("a.b.c"), "a.b.c");
    assert_eq!(se("a.b.c.d"), "(. a.b.c d)");
    assert_eq!(se("t.1"), "(. t #1)");
    assert_eq!(se("t.1.2"), "(. (. t #1) #2)");
    assert_eq!(se("t .2"), "(. t #2)");
    assert_eq!(se("t.1.x"), "(. (. t #1) x)");
    assert_eq!(se("s.t.c.1"), "(. s.t.c #1)");
    assert_eq!(se("f(x).2"), "(. (f x) #2)");
    assert_eq!(se("(1, 2).1"), "(. (row 1 2) #1)");
    assert_eq!(se("a[1].b"), "(. (at a 1) b)");
    assert_eq!(se("1.5.3"), "(. 1.5 #3)");
    assert_eq!(se("j.a.:Int64"), "(.: j.a Int64)");
    assert_eq!(
        se("j.a.:`Array(Nullable(Int64))`"),
        "(.: j.a Array(Nullable(Int64)))"
    );
    assert_eq!(se("j.^a.b"), "(. (.^ j a) b)");
    assert_eq!(se("key.1"), "(. key #1)");
    // Any keyword is a name after a dot, the reserved ones too.
    assert_eq!(se("n.null"), "n.null");
    assert_eq!(se("t.n.NULL"), "t.n.NULL");
    assert_eq!(se("m.values.size1"), "m.values.size1");
    assert_eq!(se("f(x).select"), "(. (f x) select)");
    assert_eq!(se("x = .5"), "(= x .5)");
    assert_eq!(
        parse("SELECT t.99999999999999999999")
            .unwrap_err()
            .error_code(),
        ErrorCode::SyntaxError
    );
}

#[test]
fn intervals() {
    assert_eq!(se("INTERVAL 1 DAY"), "(interval 1 Day)");
    assert_eq!(
        se("interval 1 + 1 days + INTERVAL 1 hour"),
        "(+ (interval (+ 1 1) Day) (interval 1 Hour))"
    );
    assert_eq!(se("INTERVAL -1 SQL_TSI_MONTH"), "(interval -1 Month)");
    assert_eq!(se("INTERVAL '2' YY"), "(interval '2' Year)");
    assert_eq!(se("INTERVAL (x) s"), "(interval x Second)");
    assert_eq!(se("INTERVAL '2 day'"), "(interval 2 Day)");
    assert_eq!(se("INTERVAL '-1.5  hours '"), "(interval -1.5 Hour)");
    assert_eq!(
        se("INTERVAL '1 day 2 hour'"),
        "(row (interval 1 Day) (interval 2 Hour))"
    );
    assert_eq!(
        se("INTERVAL 1 DAY::String"),
        "(cast (interval 1 Day) String)"
    );
    // Without a unit after it, `interval` is a name.
    assert_eq!(se("interval + 1"), "(+ interval 1)");
    assert_eq!(se("interval = 5"), "(= interval 5)");
    assert_eq!(se("interval.1"), "(. interval #1)");
    assert_eq!(
        parse_expr_str("`interval` 1 DAY").unwrap_err().error_code(),
        ErrorCode::SyntaxError
    );
    let Statement::Select(sel) = one("SELECT interval d FROM t") else {
        panic!()
    };
    let SelectBody::Select(SelectCore::Query { columns, .. }) = &sel.body else {
        panic!()
    };
    assert!(matches!(&columns[0], ResultColumn::Expr { alias: Some(a), .. } if a == "d"));
    for sql in [
        "SELECT INTERVAL '1 fortnight'",
        "SELECT INTERVAL '1day'",
        "SELECT INTERVAL ''",
        "SELECT INTERVAL '1 day,'",
    ] {
        assert_eq!(
            parse(sql).unwrap_err().error_code(),
            ErrorCode::SyntaxError,
            "{sql}"
        );
    }
}

// --- literal / identifier lexing (through the parser) ------------------------

/** The first result-column expression of a single `SELECT` statement. */
fn first_col_expr(sql: &str) -> Expr {
    // Match by reference and clone: `SelectBody`/`Expr` implement `Drop` (iterative
    // teardown), so their fields cannot be moved out by pattern.
    let Statement::Select(sel) = one(sql) else {
        panic!("not a SELECT: {sql:?}")
    };
    let SelectBody::Select(SelectCore::Query { columns, .. }) = &sel.body else {
        panic!("not a query core: {sql:?}")
    };
    match columns.first().unwrap() {
        ResultColumn::Expr { expr, .. } => expr.clone(),
        other => panic!("not an expression column: {other:?}"),
    }
}

#[test]
fn lexing_numbers_strings_blobs() {
    assert_eq!(
        first_col_expr("SELECT 42"),
        num("42", NumberValue::UInt64(42))
    );
    assert_eq!(
        first_col_expr("SELECT 0x10"),
        num("0x10", NumberValue::UInt64(16))
    );
    assert_eq!(
        first_col_expr("SELECT 1.5e3"),
        num("1.5e3", NumberValue::Float64(1500.0))
    );
    assert_eq!(
        first_col_expr("SELECT .25"),
        num(".25", NumberValue::Float64(0.25))
    );
    assert_eq!(
        first_col_expr("SELECT 'it''s'"),
        Expr::Literal(Literal::Text("it's".into()))
    );
    assert_eq!(
        first_col_expr("SELECT x'48656c6c6f'"),
        Expr::Literal(Literal::Blob(b"Hello".to_vec()))
    );
}

#[test]
fn lexing_quoted_identifiers() {
    // A backtick identifier is a column name, not a string; brackets make an array.
    assert_eq!(
        first_col_expr("SELECT `order`"),
        Expr::Column {
            schema: None,
            table: None,
            name: "order".into()
        }
    );
    assert_eq!(se("[a]"), "[a]");
    assert_eq!(
        first_col_expr("SELECT `weird name`"),
        Expr::Column {
            schema: None,
            table: None,
            name: "weird name".into()
        }
    );
}

#[test]
fn comments_are_skipped() {
    let e = first_col_expr("SELECT /* block */ 1 -- trailing\n");
    assert_eq!(e, Expr::Literal(Literal::number(1)));
}

// --- CREATE TABLE ------------------------------------------------------------

#[test]
fn create_table_columns_and_constraints() {
    let Statement::CreateTable(ct) =
        one("CREATE TABLE t(id Int64 PRIMARY KEY, name String NOT NULL)")
    else {
        panic!()
    };
    let CreateTableBody::Columns {
        columns,
        constraints,
        ..
    } = &ct.body
    else {
        panic!()
    };
    assert_eq!(columns.len(), 2);
    assert_eq!(columns[0].name, "id");
    assert_eq!(columns[0].type_name.as_deref(), Some("Int64"));
    assert!(columns[0].constraints.is_empty());
    assert!(matches!(
        columns[1].constraints[0].kind,
        ColumnConstraintKind::NotNull
    ));
    assert!(constraints.is_empty());
    assert!(
        matches!(&ct.storage.as_ref().unwrap().primary_key.as_ref().unwrap().items()[0], Expr::Column { name, .. } if name == "id")
    );
}

#[test]
fn create_table_temp_if_not_exists() {
    let Statement::CreateTable(ct) = one("CREATE TEMPORARY TABLE IF NOT EXISTS x (a Int64)") else {
        panic!()
    };
    assert!(ct.temp);
    assert!(ct.if_not_exists);
}

#[test]
fn create_table_as_select() {
    let Statement::CreateTable(ct) = one("CREATE TABLE t AS SELECT * FROM u") else {
        panic!()
    };
    assert!(matches!(ct.body, CreateTableBody::AsSelect(_)));
    assert_eq!(ct.storage, None);
}

// --- the storage clause of CREATE TABLE --------------------------------------

/** The storage clause of the `CREATE TABLE` statement `sql`, which must have one. */
fn storage(sql: &str) -> StorageClause {
    let Statement::CreateTable(ct) = one(sql) else {
        panic!("not a CREATE TABLE: {sql}")
    };
    ct.storage
        .unwrap_or_else(|| panic!("no storage clause: {sql}"))
}

/** The error code `sql` fails to parse with. */
fn parse_code(sql: &str) -> ErrorCode {
    parse(sql).map(|_| ()).expect_err(sql).error_code()
}

#[test]
fn storage_clause_engine_with_and_without_arguments() {
    let s = storage("CREATE TABLE t(a Int64) ENGINE = Stub");
    assert_eq!(
        s.engine,
        Some(EngineSpec {
            name: "Stub".into(),
            args: vec![]
        })
    );
    assert_eq!(
        (s.primary_key, s.order_by, s.settings.len()),
        (None, None, 0)
    );
    assert_eq!(s.source, "ENGINE = Stub");
    // `=` is optional; `()` is the same as no arguments.
    assert_eq!(
        storage("CREATE TABLE t(a Int64) ENGINE Stub()")
            .engine
            .unwrap()
            .args,
        vec![]
    );
    let s = storage("CREATE TABLE t(a Int64) engine = Stub(1, 'x', a + 1)");
    let engine = s.engine.unwrap();
    assert_eq!(engine.name, "Stub");
    assert_eq!(engine.args.len(), 3);
    assert_eq!(engine.args[1], Expr::Literal(Literal::Text("x".into())));
    // Engine names keep their case: the registry matches them exactly.
    assert_eq!(
        storage("CREATE TABLE t(a Int64) ENGINE = stub")
            .engine
            .unwrap()
            .name,
        "stub"
    );
    assert_eq!(
        storage(r#"CREATE TABLE t(a Int64) ENGINE = "My Engine""#)
            .engine
            .unwrap()
            .name,
        "My Engine"
    );
}

#[test]
fn engine_keyword_accepts_every_ascii_case_variant() {
    for bits in 0u8..64 {
        let keyword: String = "engine"
            .bytes()
            .enumerate()
            .map(|(index, letter)| {
                (if bits & (1 << index) == 0 {
                    letter.to_ascii_lowercase()
                } else {
                    letter.to_ascii_uppercase()
                } as char)
                    .to_string()
            })
            .collect();
        let statement = storage(&format!("CREATE TABLE t(a Int64) {keyword} MemoryStore"));
        assert_eq!(statement.engine.unwrap().name, "MemoryStore", "{keyword}");
    }
}

#[test]
fn storage_clause_keys_take_one_expression_or_a_list() {
    let s = storage("CREATE TABLE t(a Int64, b Int64) ORDER BY (a, b)");
    assert_eq!(s.engine, None);
    assert_eq!(s.order_by.unwrap().elements.len(), 2);
    let key = |sql: &str| storage(sql).order_by.unwrap();
    assert_eq!(
        key("CREATE TABLE t(a Int64) ORDER BY ()"),
        StorageKey {
            elements: vec![],
            parenthesized: true
        }
    );
    let a = || Expr::Column {
        schema: None,
        table: None,
        name: "a".into(),
    };
    // One element keeps its parentheses, however many: the engine prints `(a)` back.
    for sql in [
        "CREATE TABLE t(a Int64) ORDER BY (a)",
        "CREATE TABLE t(a Int64) ORDER BY ((a))",
    ] {
        assert_eq!(
            key(sql),
            StorageKey {
                elements: vec![a()],
                parenthesized: true
            },
            "{sql}"
        );
    }
    assert_eq!(
        key("CREATE TABLE t(a Int64) ORDER BY a"),
        StorageKey {
            elements: vec![a()],
            parenthesized: false
        }
    );
    // `(a) + 1` is not in parentheses as a whole.
    assert!(!key("CREATE TABLE t(a Int64) ORDER BY (a) + 1").parenthesized);
    // The tuple `(a,)` and `tuple(a, b)` are one element whose items are the key.
    let tuple = key("CREATE TABLE t(a Int64) ORDER BY (a,)");
    assert_eq!((tuple.parenthesized, tuple.items()), (false, &[a()][..]));
    let call = key("CREATE TABLE t(a Int64, b Int64) ORDER BY tuple(a, b)");
    assert_eq!(
        (call.parenthesized, call.elements.len(), call.items().len()),
        (false, 1, 2)
    );
    assert_eq!(key("CREATE TABLE t(a Int64) ORDER BY tuple()").items(), &[]);
    let key = storage("CREATE TABLE t(a Int64) PRIMARY KEY cityhash64(a)")
        .primary_key
        .unwrap();
    assert!(matches!(key.items(), [Expr::Function { .. }]));
}

#[test]
fn storage_clause_parts_in_every_accepted_order() {
    for sql in [
        "CREATE TABLE t(a Int64) ENGINE = Stub PRIMARY KEY a ORDER BY (a, b) SETTINGS x = 1",
        "CREATE TABLE t(a Int64) ENGINE = Stub ORDER BY (a, b) PRIMARY KEY a SETTINGS x = 1",
    ] {
        let s = storage(sql);
        assert_eq!(s.engine.unwrap().name, "Stub", "{sql}");
        assert_eq!(s.primary_key.unwrap().elements.len(), 1, "{sql}");
        assert_eq!(s.order_by.unwrap().elements.len(), 2, "{sql}");
        assert_eq!(s.settings.len(), 1, "{sql}");
    }
    // Each part may be left out.
    for sql in [
        "CREATE TABLE t(a Int64) PRIMARY KEY a",
        "CREATE TABLE t(a Int64) ORDER BY a SETTINGS x = 1",
        "CREATE TABLE t(a Int64) SETTINGS x = 1, y = 2",
        "CREATE TABLE t(a Int64) ENGINE = Stub SETTINGS x = 1",
        "CREATE TABLE t(a Int64 PRIMARY KEY) ENGINE = Stub",
    ] {
        assert!(parse(sql).is_ok(), "{sql}");
    }
    let s = storage("CREATE TABLE t(a Int64) ENGINE = Stub ORDER BY a");
    assert_eq!(s.source, "ENGINE = Stub ORDER BY a");
}

#[test]
fn storage_clause_parts_out_of_order_or_repeated_are_syntax_errors() {
    for sql in [
        "CREATE TABLE t(a Int64) ORDER BY a ENGINE = Stub",
        "CREATE TABLE t(a Int64) SETTINGS x = 1 ENGINE = Stub",
        "CREATE TABLE t(a Int64) SETTINGS x = 1 ORDER BY a",
        "CREATE TABLE t(a Int64) SETTINGS x = 1 PRIMARY KEY a",
        "CREATE TABLE t(a Int64) ENGINE = Stub ENGINE = Stub",
        "CREATE TABLE t(a Int64) ORDER BY a ORDER BY a",
        "CREATE TABLE t(a Int64) PRIMARY KEY a ORDER BY a PRIMARY KEY a",
        "CREATE TABLE t(a Int64) SETTINGS x = 1 SETTINGS y = 2",
    ] {
        assert_eq!(parse_code(sql), ErrorCode::SyntaxError, "{sql}");
    }
}

#[test]
fn storage_clause_malformed_parts() {
    for (sql, code) in [
        (
            "CREATE TABLE t(a Int64) ENGINE =",
            ErrorCode::IncompleteInput,
        ),
        (
            "CREATE TABLE t(a Int64) ENGINE = Stub(",
            ErrorCode::IncompleteInput,
        ),
        (
            "CREATE TABLE t(a Int64) ENGINE = Stub(1",
            ErrorCode::IncompleteInput,
        ),
        (
            "CREATE TABLE t(a Int64) ENGINE = 'Stub'",
            ErrorCode::SyntaxError,
        ),
        (
            "CREATE TABLE t(a Int64) ORDER BY",
            ErrorCode::IncompleteInput,
        ),
        ("CREATE TABLE t(a Int64) ORDER a", ErrorCode::SyntaxError),
        ("CREATE TABLE t(a Int64) PRIMARY a", ErrorCode::SyntaxError),
        (
            "CREATE TABLE t(a Int64) SETTINGS",
            ErrorCode::IncompleteInput,
        ),
        (
            "CREATE TABLE t(a Int64) SETTINGS x",
            ErrorCode::IncompleteInput,
        ),
        (
            "CREATE TABLE t(a Int64) SETTINGS x 1",
            ErrorCode::SyntaxError,
        ),
        (
            "CREATE TABLE t(a Int64) SETTINGS x = y",
            ErrorCode::SyntaxError,
        ),
        (
            "CREATE TABLE t(a Int64) SETTINGS x = 1 + 1",
            ErrorCode::SyntaxError,
        ),
        (
            "CREATE TABLE t(a Int64) SETTINGS x = -'a'",
            ErrorCode::SyntaxError,
        ),
        (
            "CREATE TABLE t(a Int64) SETTINGS x = 1,",
            ErrorCode::IncompleteInput,
        ),
    ] {
        assert_eq!(parse_code(sql), code, "{sql}");
    }
    let err = parse("CREATE TABLE t(a Int64) SETTINGS x = y").unwrap_err();
    assert_eq!(
        err.message(),
        "expected a literal setting value, near 'y' (byte offset 37)"
    );
}

#[test]
fn storage_clause_setting_values_are_literals() {
    let s = storage(
        "CREATE TABLE t(a Int64) SETTINGS a = 1, b = -2.5, c = +3, d = 'x', e = true, f = FALSE, g = NULL",
    );
    let values: Vec<(&str, &Literal)> = s
        .settings
        .iter()
        .map(|s| (s.name.as_str(), &s.value))
        .collect();
    let Literal::Number(b) = values[1].1 else {
        panic!("{values:?}")
    };
    assert_eq!(b.text, "-2.5");
    let Literal::Number(c) = values[2].1 else {
        panic!("{values:?}")
    };
    assert_eq!(c.text, "3");
    assert_eq!(values[3], ("d", &Literal::Text("x".into())));
    assert_eq!(values[4], ("e", &Literal::True));
    assert_eq!(values[5], ("f", &Literal::False));
    assert_eq!(values[6], ("g", &Literal::Null));
}

#[test]
fn alter_table_modify_setting() {
    let Statement::AlterTable(at) = one("ALTER TABLE main.t MODIFY SETTING a = 1, b = 'x', c = -2")
    else {
        panic!()
    };
    assert_eq!(at.name.schema.as_deref(), Some("main"));
    let AlterCommand::ModifySetting(settings) = &at.commands[0] else {
        panic!("{:?}", at.commands)
    };
    let names: Vec<&str> = settings.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(names, ["a", "b", "c"]);
    assert_eq!(settings[1].value, Literal::Text("x".into()));
    let Literal::Number(c) = &settings[2].value else {
        panic!("{settings:?}")
    };
    assert_eq!(c.text, "-2");
    // The words are not keywords: any case, and a setting may be named like them.
    let Statement::AlterTable(at) = one("alter table t modify Setting setting = 1") else {
        panic!()
    };
    assert!(matches!(&at.commands[0], AlterCommand::ModifySetting(s) if s[0].name == "setting"));
    for (sql, code) in [
        ("ALTER TABLE t MODIFY", ErrorCode::IncompleteInput),
        ("ALTER TABLE t MODIFY SETTING", ErrorCode::IncompleteInput),
        ("ALTER TABLE t MODIFY SETTING a", ErrorCode::IncompleteInput),
        (
            "ALTER TABLE t MODIFY SETTING a = 1,",
            ErrorCode::IncompleteInput,
        ),
        ("ALTER TABLE t MODIFY SETTING a = b", ErrorCode::SyntaxError),
        (
            "ALTER TABLE t MODIFY SETTINGS a = 1",
            ErrorCode::SyntaxError,
        ),
        ("ALTER TABLE t MODIFY nope a Int64", ErrorCode::SyntaxError),
        ("ALTER TABLE t SETTING a = 1", ErrorCode::SyntaxError),
    ] {
        assert_eq!(parse_code(sql), code, "{sql}");
    }
    let err = parse("ALTER TABLE t MODIFY nope a Int64").unwrap_err();
    assert_eq!(
        err.message(),
        "expected COLUMN, TTL or SETTING after MODIFY, near 'nope' (byte offset 21)"
    );
    let err = parse("ALTER TABLE t SETTING a = 1").unwrap_err();
    assert_eq!(
        err.message(),
        "expected ADD, ATTACH, CLEAR, DELETE, DETACH, DISABLE, DROP, ENABLE, LIGHTWEIGHT UPDATE, MODIFY, MOVE, REALIZE, REMOVE, RENAME or UPDATE in ALTER TABLE, near 'SETTING' (byte offset 14)"
    );
}

#[test]
fn storage_clause_before_as_select() {
    let Statement::CreateTable(ct) =
        one("CREATE TABLE t ENGINE = Stub ORDER BY x SETTINGS a = 1 AS SELECT 1 AS x")
    else {
        panic!()
    };
    assert!(matches!(ct.body, CreateTableBody::AsSelect(_)));
    let s = ct.storage.unwrap();
    assert_eq!(s.engine.unwrap().name, "Stub");
    assert_eq!(s.source, "ENGINE = Stub ORDER BY x SETTINGS a = 1");
    assert_eq!(
        parse_code("CREATE TABLE t ENGINE = Stub"),
        ErrorCode::IncompleteInput
    );
    let err = parse("CREATE TABLE t ENGINE = Stub SELECT 1").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::SyntaxError);
    assert_eq!(
        err.message(),
        "expected AS after the storage clause in CREATE TABLE, near 'SELECT' (byte offset 29)"
    );
    let err = parse("CREATE TABLE t SELECT 1").unwrap_err();
    assert_eq!(
        err.message(),
        "expected '(' or AS in CREATE TABLE, near 'SELECT' (byte offset 15)"
    );
    // Columns and AS SELECT do not mix, before or after the clause.
    assert_eq!(
        parse_code("CREATE TABLE t ENGINE = Stub (a Int64)"),
        ErrorCode::SyntaxError
    );
    assert_eq!(
        parse_code("CREATE TABLE t(a Int64) ENGINE = Stub AS SELECT 1"),
        ErrorCode::SyntaxError
    );
}

#[test]
fn storage_clause_words_stay_ordinary_names() {
    // None of the clause's words is a keyword: each still names a column or a table.
    assert!(parse("CREATE TABLE engine(engine Int64, settings Int64, type Int64, optimize Int64, final Int64)").is_ok());
    assert!(parse("SELECT engine, settings, type, optimize, final FROM engine").is_ok());
    let s = storage("CREATE TABLE t(engine Int64) ENGINE = engine ORDER BY engine");
    assert_eq!(s.engine.unwrap().name, "engine");
}

#[test]
fn create_index_type() {
    let Statement::CreateIndex(ci) =
        one("CREATE INDEX i ON t(a) TYPE text(tokenizer = 'ngram', 3) WHERE a > 0")
    else {
        panic!()
    };
    let kind = ci.kind.unwrap();
    assert_eq!(kind.name, "text");
    assert_eq!(kind.args.len(), 2);
    assert!(ci.where_clause.is_some());
    let Statement::CreateIndex(ci) = one("CREATE INDEX i ON t(a) TYPE minmax") else {
        panic!()
    };
    assert_eq!(
        ci.kind,
        Some(IndexType {
            name: "minmax".into(),
            args: vec![]
        })
    );
    assert_eq!(
        parse_code("CREATE UNIQUE INDEX i ON t(a)"),
        ErrorCode::UnsupportedFeature
    );
    assert_eq!(
        parse_code("CREATE INDEX i ON t(a) TYPE"),
        ErrorCode::IncompleteInput
    );
    assert_eq!(
        parse_code("CREATE INDEX i ON t(a) TYPE text("),
        ErrorCode::IncompleteInput
    );
    assert_eq!(
        parse_code("CREATE INDEX i ON t(a) TYPE 'text'"),
        ErrorCode::SyntaxError
    );
    assert_eq!(
        parse_code("CREATE INDEX i ON t(a) WHERE a > 0 TYPE text"),
        ErrorCode::SyntaxError
    );
}

#[test]
fn optimize_table() {
    assert_eq!(
        one("OPTIMIZE TABLE t"),
        Statement::Optimize {
            table: QualifiedName {
                schema: None,
                name: "t".into()
            },
            partition: None,
            final_: false
        }
    );
    assert_eq!(
        one("optimize table main.t final"),
        Statement::Optimize {
            table: QualifiedName {
                schema: Some("main".into()),
                name: "t".into()
            },
            partition: None,
            final_: true
        }
    );
    assert_eq!(
        one("OPTIMIZE TABLE t PARTITION ID '202612' FINAL"),
        Statement::Optimize {
            table: QualifiedName {
                schema: None,
                name: "t".into()
            },
            partition: Some(PartitionTarget::Id("202612".into())),
            final_: true
        }
    );
    let Statement::Optimize {
        partition: Some(PartitionTarget::Expr(_)),
        final_: false,
        ..
    } = one("OPTIMIZE TABLE t PARTITION 202612")
    else {
        panic!("expected Optimize with partition expr");
    };
    let ast = parse("OPTIMIZE TABLE t FINAL; SELECT 1").unwrap();
    assert_eq!(ast.statement_sources[0], "OPTIMIZE TABLE t FINAL");
    assert_eq!(parse_code("OPTIMIZE t"), ErrorCode::SyntaxError);
    assert_eq!(parse_code("OPTIMIZE TABLE"), ErrorCode::IncompleteInput);
    assert_eq!(
        parse_code("OPTIMIZE TABLE t FINAL x"),
        ErrorCode::SyntaxError
    );
    assert_eq!(
        parse_code("OPTIMIZE TABLE t DEDUPLICATE"),
        ErrorCode::SyntaxError
    );
}

#[test]
fn system_stop_and_start_merges() {
    assert_eq!(
        one("SYSTEM STOP MERGES"),
        Statement::System {
            action: SystemAction::StopMerges,
            table: None
        }
    );
    assert_eq!(
        one("system start merges aux.t"),
        Statement::System {
            action: SystemAction::StartMerges,
            table: Some(QualifiedName {
                schema: Some("aux".into()),
                name: "t".into()
            })
        }
    );
    assert_eq!(
        one("SYSTEM STOP MERGES \"t\""),
        Statement::System {
            action: SystemAction::StopMerges,
            table: Some(QualifiedName::bare("t"))
        }
    );
    let ast = parse("SYSTEM STOP MERGES t; SELECT 1").unwrap();
    assert_eq!(ast.statement_sources[0], "SYSTEM STOP MERGES t");
    // None of the words is a keyword: each still names a column or a table.
    assert!(matches!(
        one("SELECT system, stop, start, merges FROM system"),
        Statement::Select(_)
    ));
    assert_eq!(
        one("SYSTEM FLUSH LOGS"),
        Statement::System {
            action: SystemAction::FlushLogs,
            table: None
        }
    );
    assert_eq!(
        one("SYSTEM FLUSH LOGS system.client_history"),
        Statement::System {
            action: SystemAction::FlushLogs,
            table: Some(QualifiedName {
                schema: Some("system".into()),
                name: "client_history".into()
            })
        }
    );
    assert_eq!(
        one("SYSTEM FLUSH ASYNC INSERT QUEUE"),
        Statement::System {
            action: SystemAction::FlushAsyncInsertQueue,
            table: None
        }
    );
    assert_eq!(
        one("SYSTEM FLUSH ASYNC INSERT QUEUE db.events"),
        Statement::System {
            action: SystemAction::FlushAsyncInsertQueue,
            table: Some(QualifiedName {
                schema: Some("db".into()),
                name: "events".into()
            })
        }
    );
    assert_eq!(
        crate::format_statement(
            &one("SYSTEM FLUSH ASYNC INSERT QUEUE"),
            crate::Layout::OneLine
        ),
        Some("SYSTEM FLUSH ASYNC INSERT QUEUE".into())
    );
    assert_eq!(
        crate::format_statement(
            &one("SYSTEM FLUSH ASYNC INSERT QUEUE db.events"),
            crate::Layout::OneLine
        ),
        Some("SYSTEM FLUSH ASYNC INSERT QUEUE db.events".into())
    );
    assert_eq!(parse_code("SYSTEM FLUSH ASYNC"), ErrorCode::IncompleteInput);
    assert_eq!(
        parse_code("SYSTEM FLUSH ASYNC INSERT"),
        ErrorCode::IncompleteInput
    );
    assert_eq!(
        parse_code("SYSTEM FLUSH ASYNC INSERT OTHER"),
        ErrorCode::SyntaxError
    );
    assert_eq!(
        one("SYSTEM SYNC REPLICA"),
        Statement::System {
            action: SystemAction::SyncReplica,
            table: None
        }
    );
    assert_eq!(
        one("SYSTEM PAUSE REPLICATION"),
        Statement::System {
            action: SystemAction::PauseReplication,
            table: None
        }
    );
    assert_eq!(
        one("SYSTEM RESUME REPLICATION"),
        Statement::System {
            action: SystemAction::ResumeReplication,
            table: None
        }
    );
    assert_eq!(
        one("SYSTEM PROMOTE REPLICA"),
        Statement::System {
            action: SystemAction::PromoteReplica,
            table: None
        }
    );
    assert_eq!(
        one(
            "SYSTEM ADD NODE 'node-4' ADDRESS '10.0.0.4:24700' SHARD 'shard-4' ROLE PRIMARY WEIGHT 2 MAX_DISK_USAGE_PERCENT 85 TLS"
        ),
        Statement::System {
            action: SystemAction::AddNode {
                node_id: "node-4".into(),
                address: "10.0.0.4:24700".into(),
                shard_id: Some("shard-4".into()),
                role: Some("PRIMARY".into()),
                weight: Some(2),
                max_disk_usage_percent: Some(85),
                tls: true,
            },
            table: None
        }
    );
    assert_eq!(
        one("SYSTEM REMOVE NODE 'node-4'"),
        Statement::System {
            action: SystemAction::RemoveNode {
                node_id: "node-4".into(),
            },
            table: None
        }
    );
    assert_eq!(
        one("SYSTEM FAILOVER SHARD 'shard-1' TO 'node-1-r1'"),
        Statement::System {
            action: SystemAction::FailoverShard {
                shard_id: "shard-1".into(),
                target_replica_id: Some("node-1-r1".into()),
            },
            table: None
        }
    );
    assert_eq!(
        one("SYSTEM STEP DOWN METASTORE"),
        Statement::System {
            action: SystemAction::StepDownMetastore,
            table: None
        }
    );
    assert_eq!(
        one("SYSTEM DROP FILESYSTEM CACHE"),
        Statement::System {
            action: SystemAction::DropFilesystemCache { disk: None },
            table: None
        }
    );
    assert_eq!(
        one("SYSTEM DROP FILESYSTEM CACHE 'r2_cold'"),
        Statement::System {
            action: SystemAction::DropFilesystemCache {
                disk: Some("r2_cold".into()),
            },
            table: None
        }
    );
    assert_eq!(
        one("SYSTEM SYNC STORAGE METADATA"),
        Statement::System {
            action: SystemAction::SyncStorageMetadata { disk: None },
            table: None
        }
    );
    assert_eq!(
        one("SYSTEM SYNC STORAGE METADATA 'r2_cold'"),
        Statement::System {
            action: SystemAction::SyncStorageMetadata {
                disk: Some("r2_cold".into()),
            },
            table: None
        }
    );
    assert_eq!(
        one("SYSTEM RELOAD CONFIG"),
        Statement::System {
            action: SystemAction::ReloadConfig,
            table: None
        }
    );
    assert_eq!(
        one("SYSTEM RELOAD TLS"),
        Statement::System {
            action: SystemAction::ReloadTls,
            table: None
        }
    );
    assert_eq!(parse_code("SYSTEM"), ErrorCode::IncompleteInput);
    assert_eq!(parse_code("SYSTEM STOP"), ErrorCode::IncompleteInput);
    assert_eq!(parse_code("SYSTEM FLUSH"), ErrorCode::IncompleteInput);
    assert_eq!(parse_code("SYSTEM RELOAD"), ErrorCode::IncompleteInput);
    assert_eq!(
        parse_code("SYSTEM RELOAD DICTIONARIES"),
        ErrorCode::SyntaxError
    );
    assert_eq!(
        parse_code("SYSTEM RELOAD CONFIG extra"),
        ErrorCode::SyntaxError
    );
    assert_eq!(
        parse_code("SYSTEM RELOAD TLS extra"),
        ErrorCode::SyntaxError
    );
    assert_eq!(parse_code("SYSTEM FLUSH CACHES"), ErrorCode::SyntaxError);
    assert_eq!(parse_code("SYSTEM STOP FETCHES"), ErrorCode::SyntaxError);
    assert_eq!(parse_code("SYSTEM STOP MERGES t u"), ErrorCode::SyntaxError);
    assert_eq!(
        parse_code("SYSTEM STOP MERGES t."),
        ErrorCode::IncompleteInput
    );
}

#[test]
fn set_takes_a_list_of_settings() {
    let Statement::Set(settings) = one("SET max_workers = 4, max_query_memory = 0, x = 'y'") else {
        panic!()
    };
    let names: Vec<&str> = settings.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(names, ["max_workers", "max_query_memory", "x"]);
    let Literal::Number(n) = &settings[0].value else {
        panic!("{settings:?}")
    };
    assert_eq!(n.text, "4");
    assert_eq!(settings[2].value, Literal::Text("y".into()));
    // A name keeps its case (setting names are case-sensitive); the value may be signed.
    let Statement::Set(settings) = one("set Max_Threads = -1") else {
        panic!()
    };
    assert_eq!(settings[0].name, "Max_Threads");
    let Literal::Number(n) = &settings[0].value else {
        panic!("{settings:?}")
    };
    assert_eq!(n.text, "-1");
    let ast = parse("SET max_workers = 1; SELECT 1").unwrap();
    assert_eq!(ast.statement_sources[0], "SET max_workers = 1");
    for (sql, code) in [
        ("SET", ErrorCode::IncompleteInput),
        ("SET max_workers", ErrorCode::IncompleteInput),
        ("SET max_workers =", ErrorCode::IncompleteInput),
        ("SET max_workers = 1,", ErrorCode::IncompleteInput),
        ("SET max_workers 1", ErrorCode::SyntaxError),
        ("SET max_workers = x", ErrorCode::SyntaxError),
        ("SET max_workers = 1 + 1", ErrorCode::SyntaxError),
        (
            "SET max_workers = 1 max_query_memory = 2",
            ErrorCode::SyntaxError,
        ),
    ] {
        assert_eq!(parse_code(sql), code, "{sql}");
    }
}

#[test]
fn a_select_statement_ends_with_its_settings() {
    let settings_of = |sql: &str| {
        let Statement::Select(select) = one(sql) else {
            panic!("{sql}")
        };
        select
            .settings
            .iter()
            .map(|s| s.name.clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        settings_of("SELECT count() FROM t SETTINGS max_workers = 4"),
        ["max_workers"]
    );
    assert_eq!(
        settings_of(
            "SELECT a FROM t WHERE a > 0 ORDER BY a LIMIT 2 OFFSET 1 SETTINGS a = 1, b = 2"
        ),
        ["a", "b"]
    );
    assert_eq!(
        settings_of("SELECT 1 UNION ALL SELECT 2 SETTINGS max_workers = 1"),
        ["max_workers"]
    );
    assert_eq!(
        settings_of("WITH c AS (SELECT 1 AS x) SELECT x FROM c SETTINGS max_workers = 1"),
        ["max_workers"]
    );
    assert_eq!(
        settings_of("(SELECT 1) SETTINGS max_workers = 1"),
        ["max_workers"]
    );
    assert!(settings_of("SELECT 1").is_empty());
    // `SETTINGS` is not a keyword: without `name =` after it, it is an alias or a name.
    assert!(settings_of("SELECT 1 settings").is_empty());
    assert!(settings_of("SELECT * FROM settings").is_empty());
    assert!(settings_of("SELECT settings.a FROM t AS settings").is_empty());
    for (sql, code) in [
        ("SELECT 1 SETTINGS a =", ErrorCode::IncompleteInput),
        ("SELECT 1 SETTINGS a = 1,", ErrorCode::IncompleteInput),
        ("SELECT 1 SETTINGS a = b", ErrorCode::SyntaxError),
        // The clause ends the statement, and only a statement's own query takes one.
        (
            "SELECT a FROM t SETTINGS a = 1 ORDER BY a",
            ErrorCode::SyntaxError,
        ),
        (
            "SELECT a FROM t SETTINGS a = 1 SETTINGS b = 2",
            ErrorCode::SyntaxError,
        ),
        (
            "SELECT * FROM (SELECT 1 SETTINGS a = 1)",
            ErrorCode::SyntaxError,
        ),
        (
            "INSERT INTO t (SELECT 1 SETTINGS a = 1)",
            ErrorCode::SyntaxError,
        ),
        (
            "DELETE FROM t WHERE a IN (SELECT 1 SETTINGS a = 1)",
            ErrorCode::SyntaxError,
        ),
    ] {
        assert_eq!(parse_code(sql), code, "{sql}");
    }
}

#[test]
fn create_table_default_and_check() {
    let Statement::CreateTable(ct) = one(
        "CREATE TABLE t(a Int64 DEFAULT 5, b String DEFAULT 'x', c Int64, CONSTRAINT positive CHECK c > 0)",
    ) else {
        panic!()
    };
    let CreateTableBody::Columns {
        columns,
        constraints,
        ..
    } = &ct.body
    else {
        panic!()
    };
    assert!(matches!(
        columns[0].constraints[0].kind,
        ColumnConstraintKind::Default(DefaultValue::Literal(Literal::Number(NumberLiteral {
            value: NumberValue::UInt64(5),
            ..
        })))
    ));
    assert!(matches!(constraints[0].kind, TableConstraintKind::Check(_)));
    assert_eq!(constraints[0].name.as_deref(), Some("positive"));
}

/**
 * The DEFAULT of each column of `sql`, in order: `Ok(literal)` for a literal and
 * `Err(text)` for an expression, by the text it keeps.
 */
fn defaults(sql: &str) -> Vec<std::result::Result<Literal, String>> {
    let Statement::CreateTable(ct) = one(sql) else {
        panic!("{sql}")
    };
    let CreateTableBody::Columns { columns, .. } = &ct.body else {
        panic!("{sql}")
    };
    columns
        .iter()
        .flat_map(|c| &c.constraints)
        .filter_map(|c| match &c.kind {
            ColumnConstraintKind::Default(DefaultValue::Literal(l)) => Some(Ok(l.clone())),
            ColumnConstraintKind::Default(DefaultValue::Expr { sql, .. }) => Some(Err(sql.clone())),
            _ => None,
        })
        .collect()
}

#[test]
fn a_default_is_any_expression_and_keeps_its_text() {
    // An expression with or without parentheses; the text drops only parentheses around
    // the whole of it.
    assert_eq!(
        defaults(
            "CREATE TABLE t(a DEFAULT 1 + 2, b DEFAULT (1 + 2), c DEFAULT (1) + (2), d DEFAULT [1, 2])"
        ),
        [
            Err("1 + 2".into()),
            Err("1 + 2".into()),
            Err("(1) + (2)".into()),
            Err("[1, 2]".into())
        ]
    );
    // A tuple keeps its parentheses, a one-element tuple included; `(5)` is the literal.
    assert_eq!(
        defaults("CREATE TABLE t(a DEFAULT (1, 'x'), b DEFAULT (1,), c DEFAULT (5))"),
        [
            Err("(1, 'x')".into()),
            Err("(1,)".into()),
            Ok(Literal::Number(NumberLiteral {
                text: "5".into(),
                value: NumberValue::UInt64(5)
            }))
        ]
    );
}

#[test]
fn not_null_after_a_default_belongs_to_the_column() {
    let Statement::CreateTable(create) = one("CREATE TABLE t(a Int8 DEFAULT 1 + 2 NOT NULL)")
    else {
        panic!()
    };
    let CreateTableBody::Columns { columns, .. } = &create.body else {
        panic!()
    };
    assert!(matches!(
        columns[0].constraints[1].kind,
        ColumnConstraintKind::NotNull
    ));
    assert_eq!(
        defaults("CREATE TABLE t(a DEFAULT (1 IS NOT NULL))"),
        [Err("1 IS NOT NULL".into())]
    );
}

#[test]
fn a_column_needs_a_type_a_default_or_a_generation_expression() {
    // A column without a type takes it from its DEFAULT or generation
    // expression, so it needs one of them.
    for sql in [
        "CREATE TABLE t(a Int64)",
        "CREATE TABLE t(a DEFAULT 1)",
        "CREATE TABLE t(a Int64, b ALIAS a + 1)",
        "CREATE TABLE t(a Int64, b REALIZED a + 1)",
        "ALTER TABLE t ADD COLUMN c DEFAULT 'x'",
    ] {
        assert!(parse(sql).is_ok(), "{sql}");
    }
    for sql in [
        "CREATE TABLE t(a, b Int64)",
        "CREATE TABLE t(a PRIMARY KEY)",
    ] {
        let err = parse(sql).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::SyntaxError, "{sql}");
        assert!(
            err.message().starts_with("column "),
            "{sql}: {}",
            err.message()
        );
    }
    // A statement that stops after the column may still get its type or DEFAULT.
    for sql in ["CREATE TABLE t(a", "ALTER TABLE t ADD COLUMN c"] {
        assert_eq!(
            parse(sql).unwrap_err().error_code(),
            ErrorCode::IncompleteInput,
            "{sql}"
        );
    }
}

// --- CREATE INDEX ------------------------------------------------------------

// --- INSERT ------------------------------------------------------------------

#[test]
fn insert_values_multirow() {
    let Statement::Insert(ins) = one("INSERT INTO t (a, b) VALUES (1, 2), (3, 4)") else {
        panic!()
    };
    assert_eq!(ins.target.as_table().unwrap().name, "t");
    assert_eq!(
        ins.columns.as_ref().unwrap(),
        &["a".to_string(), "b".to_string()]
    );
    let InsertSource::Values(rows) = &ins.source else {
        panic!()
    };
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].len(), 2);
}

#[test]
fn insert_select_source() {
    let Statement::Insert(ins) = one("INSERT INTO t SELECT * FROM u") else {
        panic!()
    };
    assert!(matches!(ins.source, InsertSource::Select(_)));
}

// --- SELECT ------------------------------------------------------------------

#[test]
fn select_full_shape() {
    let Statement::Select(sel) = one(
        "SELECT DISTINCT a, b AS c, x.* FROM x JOIN y ON x.id = y.id \
         WHERE a > 1 GROUP BY a HAVING count(*) > 1 ORDER BY a DESC LIMIT 10 OFFSET 5",
    ) else {
        panic!()
    };
    let core = only_core(&sel);
    assert_eq!(core.order_by().len(), 1);
    assert!(matches!(core.order_by()[0].order, Some(SortOrder::Desc)));
    assert!(core.limit().unwrap().offset.is_some());
    let SelectBody::Select(SelectCore::Query {
        distinct,
        columns,
        from,
        where_clause,
        group_by,
        having,
        ..
    }) = &sel.body
    else {
        panic!()
    };
    assert_eq!(*distinct, Distinct::Distinct);
    assert_eq!(columns.len(), 3);
    assert!(matches!(&columns[1], ResultColumn::Expr { alias: Some(a), .. } if a == "c"));
    assert!(matches!(&columns[2], ResultColumn::TableStar(t, _) if t == "x"));
    assert!(matches!(from.as_ref().unwrap(), JoinTree::Join { .. }));
    assert!(where_clause.is_some());
    assert_eq!(group_by.len(), 1);
    assert!(having.is_some());
}

#[test]
fn select_join_variants() {
    let Statement::Select(sel) =
        one("SELECT * FROM a LEFT JOIN b USING (id), c CROSS JOIN d ON c.x = d.x")
    else {
        panic!()
    };
    let SelectBody::Select(SelectCore::Query {
        from: Some(tree), ..
    }) = &sel.body
    else {
        panic!()
    };
    // Outer node is the CROSS JOIN with an ON constraint.
    let JoinTree::Join { op, constraint, .. } = tree else {
        panic!()
    };
    assert_eq!(op.kind, JoinKind::Cross);
    assert!(matches!(constraint, Some(JoinConstraint::On(_))));
}

#[test]
fn select_compound_union() {
    let Statement::Select(sel) = one("SELECT 1 UNION DISTINCT SELECT 2 UNION ALL SELECT 3") else {
        panic!()
    };
    let SelectBody::Compound { op, left, .. } = &sel.body else {
        panic!()
    };
    assert_eq!(*op, CompoundOp::UnionAll);
    assert!(matches!(
        **left,
        SelectBody::Compound {
            op: CompoundOp::UnionDistinct,
            ..
        }
    ));
}

/** The set operators of `sql`'s body as an s-expression of operator names and `x`s. */
fn set_ops(sql: &str) -> String {
    fn walk(b: &SelectBody) -> String {
        match b {
            SelectBody::Select(_) => "x".into(),
            SelectBody::Paren(sel) => format!("({})", walk(&sel.body)),
            SelectBody::Compound { op, left, right } => {
                format!("[{:?} {} {}]", op, walk(left), walk(right))
            }
        }
    }
    let Statement::Select(sel) = one(sql) else {
        panic!("{sql}: not a SELECT")
    };
    walk(&sel.body)
}

#[test]
fn set_operators_group_as_in_reference() {
    // INTERSECT binds tighter than UNION and EXCEPT, which share one level; every
    // level groups from left to right.
    assert_eq!(
        set_ops("SELECT 1 UNION ALL SELECT 2 INTERSECT SELECT 3"),
        "[UnionAll x [IntersectAll x x]]"
    );
    assert_eq!(
        set_ops("SELECT 1 EXCEPT SELECT 2 INTERSECT SELECT 3 INTERSECT SELECT 4"),
        "[ExceptAll x [IntersectAll [IntersectAll x x] x]]"
    );
    assert_eq!(
        set_ops("SELECT 1 UNION ALL SELECT 2 EXCEPT SELECT 3"),
        "[ExceptAll [UnionAll x x] x]"
    );
    assert_eq!(
        set_ops("SELECT 1 EXCEPT SELECT 2 UNION ALL SELECT 3"),
        "[UnionAll [ExceptAll x x] x]"
    );
    // A bare EXCEPT or INTERSECT keeps duplicates; DISTINCT is written out.
    assert_eq!(
        set_ops(
            "SELECT 1 EXCEPT DISTINCT SELECT 2 INTERSECT DISTINCT SELECT 3 EXCEPT ALL SELECT 4"
        ),
        "[ExceptAll [ExceptDistinct x [IntersectDistinct x x]] x]"
    );
}

#[test]
fn a_parenthesized_query_is_one_operand() {
    assert_eq!(set_ops("(SELECT 1)"), "(x)");
    assert_eq!(set_ops("((SELECT 1))"), "((x))");
    assert_eq!(
        set_ops("SELECT 1 UNION ALL (SELECT 2 UNION ALL SELECT 3)"),
        "[UnionAll x ([UnionAll x x])]"
    );
    assert_eq!(
        set_ops("(SELECT 1) UNION ALL (SELECT 2) EXCEPT SELECT 3"),
        "[ExceptAll [UnionAll (x) (x)] x]"
    );
    // The parenthesized query keeps its own WITH and the clauses of its cores.
    let Statement::Select(sel) =
        one("(WITH c AS (SELECT 1) SELECT * FROM c LIMIT 2) UNION ALL SELECT 9")
    else {
        panic!()
    };
    let SelectBody::Compound { left, .. } = &sel.body else {
        panic!()
    };
    let SelectBody::Paren(inner) = left.as_ref() else {
        panic!()
    };
    assert!(inner.with.is_some());
    assert!(only_core(inner).limit().is_some());
    // Only a set operator follows the `)`: ORDER BY and LIMIT belong to a core.
    for sql in [
        "(SELECT 1) UNION ALL (SELECT 2) ORDER BY 1",
        "(SELECT 1 UNION ALL SELECT 2) LIMIT 1",
    ] {
        let err = parse(sql).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::SyntaxError, "{sql}: {err:?}");
    }
}

#[test]
fn a_parenthesized_query_operand_is_read_inside_other_parentheses() {
    // FROM, a scalar subquery, and IN read `((SELECT ...) UNION ALL ...)` as a query.
    let Statement::Select(sel) = one("SELECT * FROM ((SELECT 1) UNION ALL (SELECT 2)) AS u") else {
        panic!()
    };
    let Some(JoinTree::Table(TableOrSubquery::Subquery { select, alias, .. })) =
        only_core_from(&sel)
    else {
        panic!("{sel:?}")
    };
    assert_eq!(alias.as_deref(), Some("u"));
    assert!(matches!(
        select.body,
        SelectBody::Compound {
            op: CompoundOp::UnionAll,
            ..
        }
    ));
    assert!(matches!(
        parse_expr_str("((SELECT 1) UNION ALL SELECT 2)").unwrap(),
        Expr::Subquery(_)
    ));
    assert!(matches!(
        parse_expr_str("x IN ((SELECT 1) UNION ALL (SELECT 2))").unwrap(),
        Expr::In {
            rhs: InRhs::Select(_),
            ..
        }
    ));
    // A parenthesized subquery that no set operator follows is an expression or a join.
    assert!(matches!(
        parse_expr_str("((SELECT 1) + 1)").unwrap(),
        Expr::Binary { .. }
    ));
    assert!(
        matches!(parse_expr_str("((SELECT 1), 2)").unwrap(), Expr::Parenthesized(ref items) if items.len() == 2)
    );
    let Statement::Select(sel) = one("SELECT * FROM ((SELECT 1) AS a JOIN t)") else {
        panic!()
    };
    assert!(matches!(
        only_core_from(&sel),
        Some(JoinTree::Table(TableOrSubquery::Join(_)))
    ));
}

/** The FROM tree of `sel`'s one core. */
fn only_core_from(sel: &Select) -> Option<&JoinTree> {
    match only_core(sel) {
        SelectCore::Query { from, .. } => from.as_ref(),
        SelectCore::Values { .. } => None,
    }
}

#[test]
fn a_bare_union_must_say_all_or_distinct() {
    let err = parse("SELECT 1 UNION SELECT 2").unwrap_err();
    assert_eq!(
        err.error_code(),
        ErrorCode::ExpectedAllOrDistinct,
        "{err:?}"
    );
    let err = parse("SELECT 1 UNION (SELECT 2)").unwrap_err();
    assert_eq!(
        err.error_code(),
        ErrorCode::ExpectedAllOrDistinct,
        "{err:?}"
    );
    // At the end of the input the statement is unfinished.
    let err = parse("SELECT 1 UNION").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::IncompleteInput, "{err:?}");
}

#[test]
fn the_order_by_and_limit_after_a_compound_are_its_last_cores() {
    let Statement::Select(sel) = one(
        "SELECT a FROM t ORDER BY a DESC LIMIT 1 UNION ALL SELECT b FROM u ORDER BY b LIMIT 2 OFFSET 1",
    ) else {
        panic!()
    };
    let SelectBody::Compound {
        op: CompoundOp::UnionAll,
        left,
        right,
    } = &sel.body
    else {
        panic!()
    };
    let SelectBody::Select(first) = left.as_ref() else {
        panic!()
    };
    // Each core has its own clauses: the first sorts by `a`, the last by `b`.
    assert!(matches!(
        first.order_by(),
        [OrderingTerm {
            order: Some(SortOrder::Desc),
            ..
        }]
    ));
    assert_eq!(
        first.limit().unwrap().limit,
        Some(Expr::Literal(Literal::number(1)))
    );
    let SelectBody::Select(last) = right.as_ref() else {
        panic!()
    };
    assert!(matches!(&last.order_by()[0].expr, Expr::Column { name, .. } if name == "b"));
    assert_eq!(
        last.limit().unwrap().offset,
        Some(Expr::Literal(Literal::number(1)))
    );

    // A VALUES core takes them too.
    let Statement::Select(sel) = one("SELECT 1 UNION ALL VALUES (2), (3) ORDER BY 1 DESC LIMIT 1")
    else {
        panic!()
    };
    let SelectBody::Compound { left, right, .. } = &sel.body else {
        panic!()
    };
    let SelectBody::Select(first) = left.as_ref() else {
        panic!()
    };
    assert!(first.order_by().is_empty() && first.limit().is_none());
    assert!(
        matches!(right.as_ref(), SelectBody::Select(SelectCore::Values { rows, order_by, limit: Some(_) })
        if rows.len() == 2 && order_by.len() == 1)
    );
}

#[test]
fn join_and_window_keywords_are_usable_as_names() {
    // Join and window words can be column names, table names, and explicit aliases.
    assert!(parse(
        "CREATE TABLE node(id Int64, left Int64, right Int64, full Int64, inner Int64, outer Int64, \
         cross Int64, natural Int64)"
    )
    .is_ok());
    assert!(parse("CREATE TABLE settings(over Int64, filter Int64, window Int64)").is_ok());
    assert!(parse("CREATE TABLE left(x Int64)").is_ok());
    assert!(parse("SELECT left, right FROM node").is_ok());
    assert!(parse("SELECT node.full FROM node").is_ok());
    assert!(parse("SELECT 1 AS left, 2 AS window").is_ok());
    assert!(parse("SELECT left.* FROM left").is_ok());
    assert!(parse("ALTER TABLE node UPDATE left = 1 WHERE right = 2").is_ok());
}

#[test]
fn join_keywords_as_names_do_not_break_join_or_window_parsing() {
    // The flip above must not swallow a join operator or a WINDOW clause as an alias.
    // `LEFT`/`RIGHT`/etc. in the operator slot still parse as joins:
    let Statement::Select(sel) = one("SELECT a.id FROM a LEFT JOIN b ON a.id = b.id") else {
        panic!()
    };
    let SelectBody::Select(SelectCore::Query {
        from: Some(tree), ..
    }) = &sel.body
    else {
        panic!()
    };
    let JoinTree::Join { op, .. } = tree else {
        panic!("expected a join")
    };
    assert_eq!(op.kind, JoinKind::Left);
    // A trailing WINDOW clause is not eaten as `t`'s alias:
    assert!(
        parse("SELECT row_number() OVER w FROM t WINDOW w AS (ORDER BY x)").is_ok(),
        "WINDOW clause after a table must still parse"
    );
    // Aliased tables around a join still work.
    assert!(parse("SELECT l.id FROM a l LEFT JOIN b r ON l.id = r.id").is_ok());
}

#[test]
fn select_with_cte() {
    let Statement::Select(sel) =
        one("WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM c) SELECT * FROM c")
    else {
        panic!()
    };
    let with = sel.with.as_ref().unwrap();
    assert!(with.recursive);
    assert_eq!(with.ctes.len(), 1);
    assert_eq!(with.ctes[0].name, "c");
    assert_eq!(with.ctes[0].columns.as_ref().unwrap(), &["n".to_string()]);
}

#[test]
fn select_order_by_nulls_and_collate() {
    let Statement::Select(select) =
        one("SELECT a FROM t ORDER BY a ASC NULLS LAST COLLATE 'de', b DESC")
    else {
        panic!()
    };
    let terms = only_core(&select).order_by();
    assert_eq!(terms.len(), 2);
    assert_eq!(terms[0].locale.as_deref(), Some("de"));
    assert_eq!(terms[0].order, Some(SortOrder::Asc));
    assert_eq!(terms[0].nulls, Some(NullsOrder::Last));
    assert_eq!(terms[1].order, Some(SortOrder::Desc));
}

#[test]
fn a_collate_string_is_the_locale_of_an_ordering_term_after_its_direction() {
    let Statement::Select(select) =
        one("SELECT a FROM t ORDER BY a DESC NULLS FIRST COLLATE 'de', b COLLATE 'sv-u-kn'")
    else {
        panic!()
    };
    let terms = only_core(&select).order_by();
    assert_eq!(terms[0].locale.as_deref(), Some("de"));
    assert_eq!(terms[1].locale.as_deref(), Some("sv-u-kn"));
    let Statement::Select(select) =
        one("SELECT row_number() OVER (ORDER BY a COLLATE 'de') FROM t")
    else {
        panic!()
    };
    let SelectBody::Select(SelectCore::Query { columns, .. }) = &select.body else {
        panic!()
    };
    let ResultColumn::Expr {
        expr:
            Expr::Function {
                over: Some(OverClause::Spec(spec)),
                ..
            },
        ..
    } = &columns[0]
    else {
        panic!()
    };
    assert_eq!(spec.order_by[0].locale.as_deref(), Some("de"));
}

#[test]
fn a_collate_string_anywhere_but_the_end_of_an_ordering_term_is_a_syntax_error() {
    for sql in [
        "SELECT a FROM t ORDER BY a COLLATE 'de' DESC",
        "SELECT a FROM t ORDER BY a COLLATE 'de' COLLATE 'sv'",
        "SELECT a COLLATE 'de' FROM t",
        "SELECT a FROM t WHERE a COLLATE 'de' = 'x'",
        "SELECT a FROM t ORDER BY a COLLATE 1",
    ] {
        assert_eq!(
            parse(sql).unwrap_err().error_code(),
            ErrorCode::SyntaxError,
            "{sql}"
        );
    }
}

#[test]
fn an_unknown_locale_fails_once_its_statement_has_parsed() {
    let code = |sql: &str| parse(sql).unwrap_err().error_code();
    assert_eq!(
        code("SELECT a FROM t ORDER BY a COLLATE 'xx'"),
        ErrorCode::UnsupportedCollationLocale
    );
    assert_eq!(
        code("SELECT a FROM t ORDER BY a COLLATE 'de-u-ks-foo'"),
        ErrorCode::UnsupportedCollationLocale
    );
    assert_eq!(
        code("SELECT a FROM t ORDER BY a COLLATE 'en-u-kr-hira-kana'"),
        ErrorCode::UnsupportedCollationLocale
    );
    assert!(
        parse("SELECT a FROM t ORDER BY a COLLATE 'fr_CA-u-kb-kr-grek-latn-co-search'").is_ok()
    );
    // A syntax error later in the statement comes first; the next statement's does not.
    assert_eq!(
        code("SELECT a FROM t ORDER BY a COLLATE 'xx' LIMIT"),
        ErrorCode::IncompleteInput
    );
    assert_eq!(
        code("SELECT a FROM t ORDER BY a COLLATE 'xx' x"),
        ErrorCode::SyntaxError
    );
    assert_eq!(
        code("SELECT a FROM t ORDER BY a COLLATE 'xx'; SELECT FROM"),
        ErrorCode::UnsupportedCollationLocale
    );
    // The first unknown locale of the statement is the one reported.
    let e = parse("SELECT a FROM t ORDER BY a COLLATE 'xx', b COLLATE 'yy'").unwrap_err();
    assert!(e.message().contains("xx"), "{e}");
}

#[test]
fn select_limit_comma_form() {
    // `LIMIT offset, count` is sugar for `LIMIT count OFFSET offset`.
    let Statement::Select(sel) = one("SELECT a FROM t LIMIT 5, 10") else {
        panic!()
    };
    let limit = only_core(&sel).limit().unwrap();
    assert_eq!(limit.limit, Some(Expr::Literal(Literal::number(10))));
    assert_eq!(limit.offset, Some(Expr::Literal(Literal::number(5))));
}

#[test]
fn an_offset_may_stand_without_a_limit() {
    // `OFFSET m` may stand alone, but never before `LIMIT`.
    let Statement::Select(sel) = one("SELECT a FROM t OFFSET 3") else {
        panic!()
    };
    let limit = only_core(&sel).limit().unwrap();
    assert_eq!(limit.limit, None);
    assert_eq!(limit.offset, Some(Expr::Literal(Literal::number(3))));
    let err = parse("SELECT a FROM t OFFSET 1 LIMIT 2").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::SyntaxError, "{err:?}");
}

// --- UPDATE / DELETE ---------------------------------------------------------

#[test]
fn a_written_column_may_be_a_dotted_nested_column_name() {
    let Statement::Insert(ins) = one("INSERT INTO t (id, n.a, \"n\".b.c) VALUES (1, [1], [2])")
    else {
        panic!()
    };
    assert_eq!(
        ins.columns.as_ref().unwrap(),
        &["id".to_string(), "n.a".to_string(), "n.b.c".to_string()]
    );

    let Statement::AlterTable(alter) = one("ALTER TABLE t UPDATE n.a = [1], n.b = [2] WHERE 1")
    else {
        panic!()
    };
    let AlterCommand::Update { assignments, .. } = &alter.commands[0] else {
        panic!()
    };
    assert_eq!(assignments[0].0, "n.a");
    assert_eq!(assignments[1].0, "n.b");
    assert!(parse("INSERT INTO t (n.) VALUES (1)").is_err());
}

// --- DROP / transactions / EXPLAIN ------------------------------------------

#[test]
fn drop_statements() {
    let Statement::Drop(d) = one("DROP TABLE IF EXISTS t") else {
        panic!()
    };
    assert_eq!(d.kind, DropKind::Table);
    assert!(d.if_exists);

    let Statement::Drop(d) = one("DROP INDEX i ON t") else {
        panic!()
    };
    assert_eq!(d.kind, DropKind::Index);
    assert!(!d.if_exists);
}

#[test]
fn transaction_control() {
    assert!(matches!(one("BEGIN"), Statement::Begin { mode: None }));
    assert!(matches!(
        one("BEGIN TRANSACTION"),
        Statement::Begin { mode: None }
    ));
    assert!(matches!(
        one("begin transaction"),
        Statement::Begin { mode: None }
    ));
    assert!(matches!(
        one("BEGIN READ ONLY"),
        Statement::Begin {
            mode: Some(crate::TransactionMode::ReadOnly)
        }
    ));
    assert!(matches!(
        one("BEGIN TRANSACTION READ WRITE"),
        Statement::Begin {
            mode: Some(crate::TransactionMode::ReadWrite)
        }
    ));
    assert!(matches!(
        one("START TRANSACTION"),
        Statement::Begin { mode: None }
    ));
    assert!(matches!(
        one("START TRANSACTION READ ONLY"),
        Statement::Begin {
            mode: Some(crate::TransactionMode::ReadOnly)
        }
    ));
    assert!(matches!(one("COMMIT"), Statement::Commit));
    assert!(matches!(one("COMMIT TRANSACTION"), Statement::Commit));
    assert!(matches!(one("ROLLBACK"), Statement::Rollback));
    assert!(matches!(one("ROLLBACK TRANSACTION"), Statement::Rollback));
    assert!(matches!(
        one("SAVEPOINT sp1"),
        Statement::Savepoint(ref name) if name == "sp1"
    ));
    assert!(matches!(
        one("ROLLBACK TO sp1"),
        Statement::RollbackToSavepoint(ref name) if name == "sp1"
    ));
    assert!(matches!(
        one("ROLLBACK TRANSACTION TO SAVEPOINT sp1"),
        Statement::RollbackToSavepoint(ref name) if name == "sp1"
    ));
    assert!(matches!(
        one("RELEASE sp1"),
        Statement::ReleaseSavepoint(ref name) if name == "sp1"
    ));
    assert!(matches!(
        one("RELEASE SAVEPOINT sp1"),
        Statement::ReleaseSavepoint(ref name) if name == "sp1"
    ));
    assert!(matches!(
        one("SET TRANSACTION READ ONLY"),
        Statement::SetTransaction {
            mode: crate::TransactionMode::ReadOnly
        }
    ));
    assert!(matches!(
        one("SET TRANSACTION READ WRITE"),
        Statement::SetTransaction {
            mode: crate::TransactionMode::ReadWrite
        }
    ));
}

#[test]
fn explain_prefixes() {
    let assert_explain = |sql: &str, expected: ExplainOptions| {
        let stmt = one(sql);
        let Statement::Explain { options, statement } = stmt else {
            panic!("{sql}: expected Statement::Explain, got {stmt:?}");
        };
        assert_eq!(options, expected, "{sql}");
        assert!(
            matches!(statement.as_ref(), Statement::Select(_)),
            "{sql}: expected inner Select, got {statement:?}"
        );
    };

    // Plain EXPLAIN preserves legacy default options.
    assert_explain("EXPLAIN SELECT 1", ExplainOptions::default());
    assert_explain("EXPLAIN (SELECT 1)", ExplainOptions::default());

    // Shorthand EXPLAIN ANALYZE enables both analyze and io.
    assert_explain(
        "EXPLAIN ANALYZE SELECT 1",
        ExplainOptions {
            analyze: true,
            format: None,
            io: true,
        },
    );
    assert_explain(
        "EXPLAIN ANALYZE (SELECT 1)",
        ExplainOptions {
            analyze: true,
            format: None,
            io: true,
        },
    );

    // DuckDB-style EXPLAIN ANALYZE (FORMAT ..., [IO|BUFFERS]).
    assert_explain(
        "EXPLAIN ANALYZE (FORMAT JSON) SELECT 1",
        ExplainOptions {
            analyze: true,
            format: Some(ExplainFormat::Json),
            io: true,
        },
    );
    assert_explain(
        "EXPLAIN ANALYZE (FORMAT TREE, IO) SELECT 1",
        ExplainOptions {
            analyze: true,
            format: Some(ExplainFormat::Tree),
            io: true,
        },
    );
    assert_explain(
        "EXPLAIN ANALYZE (format text, buffers) SELECT 1",
        ExplainOptions {
            analyze: true,
            format: Some(ExplainFormat::Text),
            io: true,
        },
    );
    assert_explain(
        "EXPLAIN ANALYZE (FORMAT JSON, IO FALSE) SELECT 1",
        ExplainOptions {
            analyze: true,
            format: Some(ExplainFormat::Json),
            io: false,
        },
    );

    // PostgreSQL-style EXPLAIN (options...) with case-insensitive names and boolean values.
    assert_explain(
        "EXPLAIN (ANALYZE) SELECT 1",
        ExplainOptions {
            analyze: true,
            format: None,
            io: false,
        },
    );
    assert_explain(
        "EXPLAIN (ANALYZE TRUE, FORMAT JSON, BUFFERS TRUE) SELECT 1",
        ExplainOptions {
            analyze: true,
            format: Some(ExplainFormat::Json),
            io: true,
        },
    );
    assert_explain(
        "EXPLAIN (analyze false, format tree, io false) SELECT 1",
        ExplainOptions {
            analyze: false,
            format: Some(ExplainFormat::Tree),
            io: false,
        },
    );
    assert_explain(
        "EXPLAIN (FORMAT TEXT, IO) SELECT 1",
        ExplainOptions {
            analyze: false,
            format: Some(ExplainFormat::Text),
            io: true,
        },
    );
    assert_explain(
        "EXPLAIN (BUFFERS, FORMAT JSON) (SELECT 1)",
        ExplainOptions {
            analyze: false,
            format: Some(ExplainFormat::Json),
            io: true,
        },
    );

    // Subquery EXPLAIN inside FROM (viewExplain) preserves options.
    for (sql, expected) in [
        (
            "SELECT * FROM (EXPLAIN SELECT 1)",
            ExplainOptions::default(),
        ),
        (
            "SELECT * FROM (EXPLAIN ANALYZE SELECT 1)",
            ExplainOptions {
                analyze: true,
                format: None,
                io: true,
            },
        ),
        (
            "SELECT * FROM (EXPLAIN (ANALYZE, FORMAT JSON, BUFFERS) SELECT 1) AS e",
            ExplainOptions {
                analyze: true,
                format: Some(ExplainFormat::Json),
                io: true,
            },
        ),
        (
            "SELECT * FROM (EXPLAIN ANALYZE (FORMAT TREE) SELECT 1)",
            ExplainOptions {
                analyze: true,
                format: Some(ExplainFormat::Tree),
                io: true,
            },
        ),
    ] {
        let Statement::Select(sel) = one(sql) else {
            panic!("{sql}: expected SELECT");
        };
        let SelectBody::Select(SelectCore::Query {
            from: Some(JoinTree::Table(TableOrSubquery::TableFunction { name, args, .. })),
            ..
        }) = &sel.body
        else {
            panic!("{sql}: expected viewExplain table function");
        };
        assert_eq!(name.name, "viewExplain");
        assert!(
            matches!(&args[0], TableFunctionArg::Explain { options, .. } if *options == expected),
            "{sql}: got {:?}",
            args[0]
        );
    }

    // EXPLAIN QUERY PLAN and malformed option lists are rejected.
    for bad in [
        "EXPLAIN QUERY PLAN SELECT 1",
        "SELECT * FROM (EXPLAIN QUERY PLAN SELECT 1)",
        "EXPLAIN () SELECT 1",
        "EXPLAIN (UNKNOWN) SELECT 1",
        "EXPLAIN (FORMAT XML) SELECT 1",
        "EXPLAIN (ANALYZE MAYBE) SELECT 1",
        "EXPLAIN (ANALYZE, ANALYZE) SELECT 1",
        "EXPLAIN (IO, BUFFERS) SELECT 1",
        "EXPLAIN (FORMAT JSON, FORMAT TEXT) SELECT 1",
        "EXPLAIN ANALYZE (ANALYZE) SELECT 1",
        "EXPLAIN (ANALYZE, FORMAT JSON,) SELECT 1",
    ] {
        let err = parse(bad).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::SyntaxError, "{bad}: {err:?}");
    }

    for incomplete in [
        "EXPLAIN ANALYZE",
        "EXPLAIN (ANALYZE",
        "EXPLAIN (FORMAT JSON",
    ] {
        let err = parse(incomplete).unwrap_err();
        assert_eq!(
            err.error_code(),
            ErrorCode::IncompleteInput,
            "{incomplete}: {err:?}"
        );
    }
}

// --- program-level: multi-statement, empties, trailing separator -------------

#[test]
fn multi_statement_program() {
    let ast = parse("SELECT 1; SELECT 2; ; INSERT INTO t VALUES (1);").expect("parse program");
    assert_eq!(ast.statements.len(), 3);
    assert!(matches!(ast.statements[0], Statement::Select(_)));
    assert!(matches!(ast.statements[2], Statement::Insert(_)));
}

#[test]
fn empty_program_is_empty() {
    assert_eq!(
        parse("   ;;  -- just a comment\n")
            .unwrap()
            .statements
            .len(),
        0
    );
    assert_eq!(parse("").unwrap().statements.len(), 0);
}

// --- loud failure on the long tail ------------------------------------------

#[test]
fn unsupported_gaps_error_loudly() {
    // CREATE VIRTUAL TABLE is a defined-but-unparsed production.
    let err = parse("CREATE VIRTUAL TABLE t USING fts5(x)").unwrap_err();
    assert_eq!(
        err.error_code(),
        ErrorCode::UnsupportedFeature,
        "got {err:?}"
    );
    assert!(err.message().contains("unsupported"), "got {err:?}");
}

#[test]
fn syntax_errors_are_reported() {
    for sql in [
        "SELECT FROM",
        "SELECT 1 2 3",
        "SELECT 1 +;",
        "CREATE TEMP INDEX i ON t(a)",
    ] {
        let err = parse(sql).unwrap_err();
        assert_eq!(
            err.error_code(),
            ErrorCode::SyntaxError,
            "{sql}: got {err:?}"
        );
    }
}

#[test]
fn a_statement_that_stops_too_early_is_incomplete_input() {
    // The same syntax error is INCOMPLETE_INPUT when found at the end of input, so an
    // interactive client keeps reading lines on the code, not on the message text.
    for sql in [
        "INSERT INTO",
        "SELECT 1 +",
        "CREATE TABLE t(a",
        "SELECT * FROM t WHERE",
        "ALTER TABLE t UPDATE a =",
    ] {
        let err = parse(sql).unwrap_err();
        assert_eq!(
            err.error_code(),
            ErrorCode::IncompleteInput,
            "{sql}: got {err:?}"
        );
        assert!(
            err.message().contains("near end of input"),
            "{sql}: got {err:?}"
        );
    }
}

#[test]
fn lexical_errors_carry_their_cause() {
    let cases = [
        ("SELECT 'abc", ErrorCode::IncompleteInput),
        ("SELECT \"abc", ErrorCode::IncompleteInput),
        ("SELECT [abc", ErrorCode::IncompleteInput),
        ("SELECT X'ab", ErrorCode::IncompleteInput),
        ("SELECT X'zz'", ErrorCode::SyntaxError),
        ("SELECT 123abc", ErrorCode::SyntaxError),
        ("SELECT #", ErrorCode::SyntaxError),
        ("SELECT :", ErrorCode::SyntaxError),
        ("SELECT ?99999999999", ErrorCode::SyntaxError),
    ];
    for (sql, code) in cases {
        let err = parse(sql).unwrap_err();
        assert_eq!(err.error_code(), code, "{sql}: got {err:?}");
    }
}

// --- recursion-depth guard (no native stack overflow on hostile input) -------
//
// A recursive-descent parser overflows the native call stack on deeply nested
// input; `MAX_PARSE_DEPTH` bounds that so the parser returns an error instead of
// aborting the process. These tests run
// on the default test-thread stack ON PURPOSE: if the guard regresses to
// unbounded recursion the process aborts with SIGABRT (a stack overflow) rather
// than the assertion merely failing — the abort *is* the regression signal.

#[test]
fn deeply_nested_input_errors_instead_of_overflowing_the_stack() {
    // Every distinct recursion head must be bounded, so exercise each one with a
    // nesting well beyond MAX_PARSE_DEPTH (a few hundred already trips the guard;
    // no need for pathologically huge inputs).
    let limit = |sql: &str, what: &str| {
        let err = parse(sql).expect_err(what);
        assert_eq!(
            err.error_code(),
            ErrorCode::SqlLimitExceeded,
            "{what}: got {err:?}"
        );
    };
    limit(
        &format!("SELECT {}1{}", "(".repeat(400), ")".repeat(400)),
        "deep parentheses",
    );

    let mut subq = String::from("SELECT 1");
    for _ in 0..400 {
        subq = format!("SELECT * FROM ({subq})");
    }
    limit(&subq, "deeply nested subqueries");

    limit(
        &format!("SELECT {}1", "NOT ".repeat(400)),
        "deep unary NOT chain",
    );
    limit(
        &format!("SELECT * FROM {}t{}", "(".repeat(400), ")".repeat(400)),
        "deeply nested parenthesized joins",
    );
    limit(
        &format!("{}SELECT 1", "EXPLAIN ".repeat(400)),
        "repeated EXPLAIN prefix",
    );
}

#[test]
fn a_limit_hit_at_the_end_of_input_stays_a_limit() {
    // Only a syntax error turns into INCOMPLETE_INPUT at `Eof`: a nesting limit that
    // trips on the last token is still SQL_LIMIT_EXCEEDED, so a client sends it
    // instead of waiting for lines that cannot help.
    let at_eof = (1..200)
        .map(|n| parse(&format!("SELECT {}", "(".repeat(n))).unwrap_err())
        .find(|err| {
            err.message().contains("stack overflow") && err.message().contains("end of input")
        })
        .expect("some open-paren run trips the depth limit exactly at the end of input");
    assert_eq!(
        at_eof.error_code(),
        ErrorCode::SqlLimitExceeded,
        "got {at_eof:?}"
    );
}

#[test]
fn moderate_nesting_and_wide_lists_are_accepted() {
    // Nesting comfortably under the limit parses fine: the guard rejects only
    // pathological depth, never legitimately-structured SQL.
    let parens = format!("SELECT {}1{}", "(".repeat(30), ")".repeat(30));
    assert!(
        parse(&parens).is_ok(),
        "30 levels of parens is well under the limit"
    );

    let mut subq = String::from("SELECT 1");
    for _ in 0..15 {
        subq = format!("SELECT * FROM ({subq})");
    }
    assert!(
        parse(&subq).is_ok(),
        "15 nested subqueries is under the limit"
    );

    // Width is not depth: a large *sibling* list recurses one level at a time, so
    // the depth guard (which decrements on unwind) must not reject it.
    let wide_values: Vec<&str> = vec!["1"; 5000];
    let wide_in = format!("SELECT 1 WHERE 1 IN ({})", wide_values.join(","));
    assert!(
        parse(&wide_in).is_ok(),
        "5000-element IN list is width, not depth"
    );

    let wide_cols = format!("SELECT {}", vec!["1"; 2000].join(","));
    assert!(
        parse(&wide_cols).is_ok(),
        "2000-column SELECT is width, not depth"
    );

    let wide_rows: Vec<&str> = vec!["(1)"; 2000];
    let wide_values_stmt = format!("INSERT INTO t VALUES {}", wide_rows.join(","));
    assert!(
        parse(&wide_values_stmt).is_ok(),
        "2000-row VALUES is width, not depth"
    );
}

// --- compound SELECT term limit -------------------------------------------
//
// A compound body is loop-built: width grows its height without recursive parsing.
// Bound its term count before allocating an oversized tree.

#[test]
fn compound_select_term_limit_bounds_flat_chains() {
    // A normal small compound is unaffected (regression guard).
    assert!(parse("SELECT 1 UNION DISTINCT SELECT 2 UNION ALL SELECT 3").is_ok());

    // 500 terms (499 operators) reaches the limit and parses,
    // INTERSECT terms included.
    let at_limit = vec!["SELECT 1"; 500].join(" UNION DISTINCT ");
    assert!(
        parse(&at_limit).is_ok(),
        "500-term compound is at the limit"
    );
    let at_limit = vec!["SELECT 1"; 500].join(" INTERSECT ");
    assert!(
        parse(&at_limit).is_ok(),
        "500-term compound is at the limit"
    );

    // 501 terms exceeds the limit and fails before the oversized tree is built.
    let over_limit = vec!["SELECT 1"; 501].join(" UNION ALL ");
    let err = parse(&over_limit).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::SqlLimitExceeded, "got {err:?}");
    assert!(
        err.message().contains("too many terms in compound SELECT"),
        "got {err:?}"
    );
}

// --- the other two loop-built, left-nested chains (join list, expr fold) ------
//
// Same shape and hazard as the compound body above: a `Box`-recursive AST node
// built by a *loop*, so its height tracks input WIDTH and the parse-recursion
// depth guard never sees it. Each has a per-chain cap; the iterative Drop tests
// below verify that teardown remains safe independently of those caps.

#[test]
fn join_table_limit_bounds_flat_chains() {
    // A normal join is unaffected (regression guard).
    assert!(parse("SELECT * FROM a, b, c JOIN d").is_ok());

    // 64 tables reaches the join width limit and parses.
    let at_limit = (0..64)
        .map(|i| format!("t{i}"))
        .collect::<Vec<_>>()
        .join(",");
    assert!(
        parse(&format!("SELECT * FROM {at_limit}")).is_ok(),
        "64 tables is at the limit"
    );

    // 65 tables exceeds the join width limit.
    let over_limit = (0..65)
        .map(|i| format!("t{i}"))
        .collect::<Vec<_>>()
        .join(",");
    let err = parse(&format!("SELECT * FROM {over_limit}")).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::SqlLimitExceeded, "got {err:?}");
    assert!(
        err.message().contains("at most 64 tables in a join"),
        "got {err:?}"
    );

    // The explicit-JOIN branch shares the same cap via the same helper; exercise its
    // boundary too (a comma-only test wouldn't catch a JOIN-branch-only off-by-one).
    let join_at = (0..64)
        .map(|i| format!("t{i}"))
        .collect::<Vec<_>>()
        .join(" JOIN ");
    assert!(
        parse(&format!("SELECT * FROM {join_at}")).is_ok(),
        "64 JOINed tables at limit"
    );
    let join_over = (0..65)
        .map(|i| format!("t{i}"))
        .collect::<Vec<_>>()
        .join(" JOIN ");
    let err = parse(&format!("SELECT * FROM {join_over}")).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::SqlLimitExceeded, "got {err:?}");
    assert!(
        err.message().contains("at most 64 tables in a join"),
        "got {err:?}"
    );
}

#[test]
fn expr_depth_limit_bounds_flat_chains() {
    // A normal expression is unaffected (regression guard).
    assert!(parse("SELECT 1 + 2 * 3 - 4").is_ok());

    // A flat left-associative fold is loop-built, so the depth guard never fires;
    // it is bounded by the expression-height cap instead. 1000 folds is at the
    // limit and parses; 1001 exceeds it and errors. Checked on both a
    // generic binary operator (`+`) and the dedicated AND branch.
    let at_limit = format!("SELECT 1{}", " + 1".repeat(1000));
    assert!(parse(&at_limit).is_ok(), "1000-deep fold is at the limit");

    let over_limit = format!("SELECT 1{}", " + 1".repeat(1001));
    let err = parse(&over_limit).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::SqlLimitExceeded, "got {err:?}");
    assert!(
        err.message().contains("expression tree is too large"),
        "got {err:?}"
    );

    let over_and = format!("SELECT 1 WHERE 1{}", " AND 1".repeat(1001));
    let err = parse(&over_and).unwrap_err();
    assert_eq!(
        err.error_code(),
        ErrorCode::SqlLimitExceeded,
        "1001-deep AND fold: got {err:?}"
    );
    assert!(
        err.message().contains("expression tree is too large"),
        "got {err:?}"
    );
}

// --- iterative Drop (no native stack overflow tearing down a deep AST) --------
//
// The width caps above keep the *parser* from building an over-tall chain, but
// the recursive AST types must also be safe to DROP when a deep tree arrives some
// other way (composed through nesting, or hand-built by a downstream consumer).
// `Expr`, `SelectBody`, and `JoinTree` therefore tear down iteratively. These
// tests hand-build each spine far past any recursive-drop depth and drop it; if a
// type regresses to the derived recursive `Drop`, the process aborts with a stack
// overflow (the abort IS the regression signal), like the depth-guard tests.

#[test]
fn deep_expr_chain_drops_without_overflowing_the_stack() {
    let mut e = Expr::Literal(Literal::number(0));
    for _ in 0..200_000 {
        e = Expr::Binary {
            op: BinaryOp::Add,
            left: Box::new(e),
            right: Box::new(Expr::Literal(Literal::number(1))),
        };
    }
    drop(e);
}

#[test]
fn deep_compound_and_join_trees_drop_without_overflowing_the_stack() {
    let empty = || SelectCore::Values {
        rows: Vec::new(),
        order_by: Vec::new(),
        limit: None,
    };
    let core = || Box::new(SelectBody::Select(empty()));
    let mut body = SelectBody::Select(empty());
    for _ in 0..100_000 {
        body = SelectBody::Compound {
            op: CompoundOp::UnionDistinct,
            left: Box::new(body),
            right: core(),
        };
    }
    drop(body);
    // The right operand of a looser operator is an INTERSECT chain, as tall.
    let mut body = SelectBody::Select(empty());
    for _ in 0..100_000 {
        body = SelectBody::Compound {
            op: CompoundOp::ExceptAll,
            left: core(),
            right: Box::new(body),
        };
    }
    drop(body);

    let leaf = || TableOrSubquery::Table {
        name: QualifiedName {
            schema: None,
            name: String::from("t"),
        },
        alias: None,
        sample: None,
        final_: false,
    };
    let mut tree = JoinTree::Table(leaf());
    for _ in 0..100_000 {
        tree = JoinTree::Join {
            left: Box::new(tree),
            op: JoinOperator {
                natural: false,
                kind: JoinKind::Comma,
            },
            right: leaf(),
            constraint: None,
        };
    }
    drop(tree);
}

// --- a sign before a number folds into the literal ---------------------------
//
// The DEFAULT value path folds a `-` into the number literal the same way an
// expression does, so `-0x8000000000000000` is the Int64 minimum, not an overflowing
// negation of 2^63.

#[test]
fn signed_min_hex_literal_folds_into_the_literal() {
    let min = NumberLiteral {
        text: "-0x8000000000000000".into(),
        value: NumberValue::Int64(i64::MIN),
    };
    let Statement::CreateTable(ct) = one("CREATE TABLE t(x DEFAULT -0x8000000000000000)") else {
        panic!()
    };
    let CreateTableBody::Columns { columns, .. } = &ct.body else {
        panic!()
    };
    let ColumnConstraintKind::Default(DefaultValue::Literal(Literal::Number(n))) =
        &columns[0].constraints[0].kind
    else {
        panic!()
    };
    assert_eq!(n, &min);
}

// --- per-statement verbatim source -----------------------------------------
//
// `Ast.statement_sources[i]` is the exact source of `statements[i]`: the span from the
// first token to the last token, so surrounding whitespace/comments and the terminating
// `;` are excluded while internal bytes are preserved verbatim. Because the span is
// computed over TOKENS, a `;` inside a literal/identifier/comment never splits.

#[test]
fn statement_sources_align_and_preserve_internal_whitespace() {
    // The canonical example: preserved double space and embedded newline, no leading
    // indentation, no trailing spaces before `;`, no terminating `;`.
    let ast = parse("  CREATE   TABLE t(a INTEGER,\n b TEXT)  ; SELECT 1;").expect("parse");
    assert_eq!(ast.statements.len(), 2);
    assert_eq!(ast.statement_sources.len(), ast.statements.len());
    assert_eq!(
        ast.statement_sources[0],
        "CREATE   TABLE t(a INTEGER,\n b TEXT)"
    );
    assert_eq!(ast.statement_sources[1], "SELECT 1");
}

#[test]
fn statement_source_excludes_terminator_and_surrounding_trivia() {
    // A leading comment + whitespace and a trailing comment are both outside the span;
    // it is exactly the statement's own tokens. The `;` inside the trailing comment is
    // not a separator.
    let ast = parse("/* lead */  SELECT 1  /* trail; */ ; SELECT 2").expect("parse");
    assert_eq!(
        ast.statement_sources,
        vec!["SELECT 1".to_string(), "SELECT 2".to_string()]
    );
}

#[test]
fn semicolon_in_string_literal_keeps_insert_one_statement() {
    // Spec example: the `;` inside 'a;b' does not end the INSERT.
    let ast = parse("INSERT INTO t VALUES ('a;b')").expect("parse");
    assert_eq!(ast.statements.len(), 1);
    assert!(matches!(ast.statements[0], Statement::Insert(_)));
    assert_eq!(ast.statement_sources[0], "INSERT INTO t VALUES ('a;b')");
}

#[test]
fn semicolon_in_strings_quoted_idents_and_blobs_does_not_split() {
    // A `;` inside a single-quoted string or either quoted-identifier form ("double",
    // `backtick`) is part of that one token, never a separator; a blob literal is
    // likewise a single token spanned verbatim. So this is ONE statement whose source
    // is the whole input.
    let sql = "SELECT 'a;b', \"c;d\", `g;h`, x'3b'";
    let ast = parse(sql).expect("parse");
    assert_eq!(ast.statements.len(), 1);
    assert_eq!(ast.statement_sources[0], sql);
}

#[test]
fn semicolon_in_comments_does_not_split_and_internal_comment_preserved() {
    // Block comment between two tokens keeps its `;` and is preserved verbatim in span.
    let ast = parse("SELECT /* x; y */ 1; SELECT 2").expect("parse");
    assert_eq!(
        ast.statement_sources,
        vec!["SELECT /* x; y */ 1".to_string(), "SELECT 2".to_string()]
    );

    // A line comment (with a `;`) BETWEEN two tokens of one statement is preserved
    // verbatim, newline and all. (A line-comment `;` is never a separator; a real `;`
    // is still required to split statements.)
    let ast = parse("SELECT 1 + -- z; z\n 2").expect("parse");
    assert_eq!(ast.statements.len(), 1);
    assert_eq!(ast.statement_sources[0], "SELECT 1 + -- z; z\n 2");
}

#[test]
fn create_table_source_preserves_written_text() {
    // Source spans exclude leading indentation and the
    // trailing semicolon, preserving internal layout and quoted names byte-for-byte.
    let sql = "CREATE TABLE \"my tbl\"(\n  id INTEGER PRIMARY KEY,\n  v TEXT\n);";
    let ast = parse(sql).expect("parse");
    assert!(matches!(ast.statements[0], Statement::CreateTable(_)));
    assert_eq!(
        ast.statement_sources[0],
        "CREATE TABLE \"my tbl\"(\n  id INTEGER PRIMARY KEY,\n  v TEXT\n)"
    );
}

#[test]
fn create_index_source_is_verbatim() {
    let sql = "CREATE INDEX i ON t (a, b) TYPE minmax";
    let ast = parse(sql).expect("parse");
    assert!(matches!(ast.statements[0], Statement::CreateIndex(_)));
    assert_eq!(ast.statement_sources[0], sql);
}

#[test]
fn empty_statements_and_trailing_separator_stay_aligned() {
    // Leading `;;`, internal `;;;`, and a trailing `;` produce no spurious entries.
    let ast = parse(";; SELECT 1 ;;; SELECT 2 ;").expect("parse");
    assert_eq!(
        ast.statement_sources,
        vec!["SELECT 1".to_string(), "SELECT 2".to_string()]
    );

    // A program of only separators/whitespace/comments yields empty statements AND
    // empty sources (the invariant holds at zero).
    let ast = parse("   ;;  -- just a comment\n").expect("parse");
    assert!(ast.statements.is_empty());
    assert!(ast.statement_sources.is_empty());
}

#[test]
fn create_view_source_is_verbatim() {
    // View sources preserve the written query verbatim.
    let sql = "CREATE VIEW v AS SELECT a, b FROM t WHERE a > 0";
    let ast = parse(sql).expect("parse");
    assert!(matches!(ast.statements[0], Statement::CreateView(_)));
    assert_eq!(ast.statement_sources[0], sql);
}

#[test]
fn final_statement_trailing_trivia_without_terminator_excluded() {
    // The last statement has no terminating `;` and a trailing comment: the span still
    // ends at the last token, so the whitespace + comment after it are excluded.
    let ast = parse("SELECT 1  -- tail; not part of it\n").expect("parse");
    assert_eq!(ast.statements.len(), 1);
    assert_eq!(ast.statement_sources[0], "SELECT 1");
}

#[test]
fn statement_prefix_does_not_read_or_parse_the_tail() {
    let first = crate::parse_statement_prefix("SELECT 1; SELECT 'unterminated")
        .unwrap()
        .unwrap();
    let StatementPrefix::Statement {
        source, consumed, ..
    } = first
    else {
        panic!("expected a statement")
    };
    assert_eq!(source, "SELECT 1");
    assert_eq!(consumed, 9);
    assert!(crate::parse_statement_prefix("SELECT 'unterminated").is_err());
    assert!(
        crate::parse_statement_prefix(" /* only a comment */ ")
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        crate::parse_statement_prefix("; SELECT 1").unwrap(),
        Some(StatementPrefix::Empty { consumed: 1 })
    ));
}

#[test]
fn reference_comments_and_heredocs_share_the_statement_lexer() {
    let sql = "SELECT $tag$x;y$tag$ /* outer ; /* nested ; */ still outer */ + 1 -- tail ;\n";
    let parsed = crate::parse_statement_prefix(sql).unwrap().unwrap();
    let StatementPrefix::Statement {
        source, consumed, ..
    } = parsed
    else {
        panic!("expected a statement")
    };
    assert_eq!(source, sql.split(" -- tail").next().unwrap());
    assert_eq!(consumed, sql.len());
    for comment in ["# comment ;\n", "#! comment ;\n", "-- comment ;\n"] {
        let sql = format!("{comment}SELECT 1");
        let parsed = crate::parse_statement_prefix(&sql).unwrap().unwrap();
        assert!(matches!(
            parsed,
            StatementPrefix::Statement { ref source, .. } if source == "SELECT 1"
        ));
    }
}

#[test]
fn statement_prefix_separates_output_format_and_insert_payload() {
    let parsed = crate::parse_statement_prefix("SELECT 1 FORMAT one_field_per_line; SELECT 2")
        .unwrap()
        .unwrap();
    let StatementPrefix::Statement {
        source,
        output_format,
        consumed,
        ..
    } = parsed
    else {
        panic!("expected a statement")
    };
    assert_eq!(source, "SELECT 1");
    assert_eq!(output_format.as_deref(), Some("one_field_per_line"));
    assert_eq!(consumed, "SELECT 1 FORMAT one_field_per_line;".len());

    let sql = "INSERT INTO t FORMAT csv 1,'a;b'\n2,\"x\"\"y\"\"\"\n\nSELECT 2";
    let parsed = crate::parse_statement_prefix(sql).unwrap().unwrap();
    let StatementPrefix::Statement {
        formatted_insert,
        consumed,
        ..
    } = parsed
    else {
        panic!("expected a statement")
    };
    let insert = formatted_insert.unwrap();
    assert_eq!(insert.prefix, "INSERT INTO t");
    assert_eq!(insert.format, "csv");
    assert!(insert.data.contains("a;b"));
    assert_eq!(&sql[consumed..], "SELECT 2");

    let sql = "INSERT INTO t FORMAT csv_with_column_names a,b\n1,x\n\n";
    let parsed = crate::parse_statement_prefix(sql).unwrap().unwrap();
    let StatementPrefix::Statement {
        formatted_insert,
        consumed,
        ..
    } = parsed
    else {
        panic!("expected a statement")
    };
    let insert = formatted_insert.unwrap();
    assert_eq!(insert.format, "csv_with_column_names");
    assert_eq!(insert.data, "a,b\n1,x");
    assert_eq!(consumed, sql.len());
}

#[test]
fn statement_prefix_accepts_any_output_format_identifier() {
    for name in [
        "csv",
        "csv_with_column_names",
        "json_lines",
        "FutureOutputFormat",
    ] {
        let sql = format!("SELECT 1 FORMAT {name}");
        let parsed = crate::parse_statement_prefix(&sql).unwrap().unwrap();
        let StatementPrefix::Statement {
            source,
            output_format,
            ..
        } = parsed
        else {
            panic!("expected a statement")
        };
        assert_eq!(source, "SELECT 1");
        assert_eq!(output_format.as_deref(), Some(name));
    }
}

#[test]
fn statement_prefix_keeps_trigger_begin_end_blocks_together_and_handles_begin_names() {
    let trigger_sql = "CREATE TRIGGER a_audit AFTER INSERT ON items FOR EACH ROW \
         EXECUTE BEGIN \
             IF NEW.price < 0 THEN RETURN NULL; END IF; \
             INSERT INTO audit VALUES (NEW.id); \
         END; SELECT 2";
    let parsed = crate::parse_statement_prefix(trigger_sql).unwrap().unwrap();
    let StatementPrefix::Statement {
        statement,
        consumed,
        ..
    } = parsed
    else {
        panic!("expected a statement");
    };
    assert!(matches!(statement, Statement::CreateTrigger(_)));
    assert_eq!(trigger_sql[consumed..].trim(), "SELECT 2");

    let replace_trigger = "CREATE OR REPLACE TRIGGER t BEFORE INSERT ON items FOR EACH ROW \
         BEGIN SET NEW.v = 1; INSERT INTO log VALUES (1); END; SELECT 3";
    let parsed = crate::parse_statement_prefix(replace_trigger)
        .unwrap()
        .unwrap();
    let StatementPrefix::Statement {
        statement,
        consumed,
        ..
    } = parsed
    else {
        panic!("expected a statement");
    };
    assert!(matches!(statement, Statement::CreateTrigger(_)));
    assert_eq!(replace_trigger[consumed..].trim(), "SELECT 3");

    // A trigger or procedure named `begin` must not confuse the block depth tracker.
    let named_begin_trigger = "CREATE TRIGGER begin AFTER INSERT ON items FOR EACH ROW \
         EXECUTE INSERT INTO log VALUES (NEW.id); SELECT 4";
    let parsed = crate::parse_statement_prefix(named_begin_trigger)
        .unwrap()
        .unwrap();
    let StatementPrefix::Statement {
        statement,
        consumed,
        ..
    } = parsed
    else {
        panic!("expected a statement");
    };
    assert!(matches!(statement, Statement::CreateTrigger(_)));
    assert_eq!(named_begin_trigger[consumed..].trim(), "SELECT 4");

    let named_begin_proc = "CREATE PROCEDURE begin() BEGIN SELECT 1; END; SELECT 5";
    let parsed = crate::parse_statement_prefix(named_begin_proc)
        .unwrap()
        .unwrap();
    let StatementPrefix::Statement {
        statement,
        consumed,
        ..
    } = parsed
    else {
        panic!("expected a statement");
    };
    assert!(matches!(statement, Statement::CreateProcedure(_)));
    assert_eq!(named_begin_proc[consumed..].trim(), "SELECT 5");
}

#[test]
fn statement_prefix_does_not_misread_aliased_format_table_or_column_as_output_format() {
    for sql in [
        "SELECT * FROM format f",
        "SELECT * FROM db.format f",
        "SELECT format f",
        "SELECT a, format f",
        "DELETE FROM format f",
    ] {
        let parsed = crate::parse_statement_prefix(sql).unwrap().unwrap();
        let StatementPrefix::Statement { output_format, .. } = parsed else {
            panic!("expected a statement for {sql}");
        };
        assert_eq!(output_format, None, "{sql}");
    }
}

#[test]
fn show_create_and_exists_treat_bare_dictionary_as_table_name() {
    for (sql, is_exists) in [
        ("SHOW CREATE dictionary", false),
        ("EXISTS dictionary", true),
    ] {
        let ast = parse(sql).unwrap();
        let object = match &ast.statements[0] {
            Statement::ShowCreate(obj) if !is_exists => obj,
            Statement::Exists(obj) if is_exists => obj,
            other => panic!("unexpected statement for {sql}: {other:?}"),
        };
        assert_eq!(object.kind, ObjectKind::Table, "{sql}");
        assert_eq!(object.name, QualifiedName::bare("dictionary"), "{sql}");
    }

    let ast = parse("SHOW CREATE DICTIONARY my_dict").unwrap();
    let Statement::ShowCreate(object) = &ast.statements[0] else {
        panic!("expected SHOW CREATE");
    };
    assert_eq!(object.kind, ObjectKind::Dictionary);
    assert_eq!(object.name, QualifiedName::bare("my_dict"));
}

#[test]
fn statement_source_slices_multibyte_utf8_correctly() {
    // The span slices `src` by BYTE offset, so a non-ASCII literal must be preserved
    // whole. This would panic (mid-char boundary) or mis-slice if token offsets were
    // ever char indices rather than byte offsets — a guard on that tokenizer assumption.
    let sql = "INSERT INTO t VALUES ('café ; α;β')";
    let ast = parse(sql).expect("parse");
    assert_eq!(ast.statements.len(), 1);
    assert_eq!(ast.statement_sources[0], sql);
}

// --- SHOW, DESCRIBE, and EXISTS ---------------------------------------------
//
// The engine's introspection statements over the `system` database. `SHOW` and
// `DESCRIBE` are words matched by spelling; `DESC` and
// `EXISTS` are keywords at the start of a statement.

/** `schema.name` or `name`, as a statement names an object. */
fn qname(schema: Option<&str>, name: &str) -> QualifiedName {
    QualifiedName {
        schema: schema.map(str::to_string),
        name: name.to_string(),
    }
}

/** The object `SHOW CREATE` and `EXISTS` name. */
fn object(kind: ObjectKind, temporary: bool, schema: Option<&str>, name: &str) -> ObjectRef {
    ObjectRef {
        kind,
        temporary,
        name: qname(schema, name),
        table: None,
    }
}

/** Parse `sql`, which must fail, and return the code of its error. */
fn fail_code(sql: &str) -> ErrorCode {
    parse(sql).expect_err(sql).error_code()
}

#[test]
fn show_tables_takes_a_database_a_pattern_and_a_limit() {
    let show = |sql| match one(sql) {
        Statement::ShowTables(show) => *show,
        other => panic!("{sql}: {other:?}"),
    };
    assert_eq!(
        show("SHOW TABLES"),
        ShowTables {
            temporary: false,
            database: None,
            like: None,
            limit: None
        }
    );
    assert_eq!(show("show tables in aux").database.as_deref(), Some("aux"));
    let full = show("SHOW TABLES FROM aux NOT LIKE 'o%' LIMIT 1 + 1");
    assert_eq!(full.database.as_deref(), Some("aux"));
    assert_eq!(
        full.like,
        Some(LikeFilter {
            negated: true,
            pattern: "o%".to_string()
        })
    );
    assert_eq!(full.limit.as_ref().map(sexpr), Some("(+ 1 1)".to_string()));
    let temporary = show("SHOW TEMPORARY TABLES LIKE 't%'");
    assert!(temporary.temporary);
    assert_eq!(
        temporary.like,
        Some(LikeFilter {
            negated: false,
            pattern: "t%".to_string()
        })
    );
}

#[test]
fn show_databases_takes_a_pattern_and_a_limit() {
    let Statement::ShowDatabases(show) = one("SHOW DATABASES LIKE 'm%' LIMIT 3") else {
        panic!()
    };
    assert_eq!(
        show.like,
        Some(LikeFilter {
            negated: false,
            pattern: "m%".to_string()
        })
    );
    assert_eq!(show.limit.as_ref().map(sexpr), Some("3".to_string()));
}

#[test]
fn show_create_names_a_table_a_view_or_a_database() {
    let create = |sql| match one(sql) {
        Statement::ShowCreate(object) => object,
        other => panic!("{sql}: {other:?}"),
    };
    // No word means a table.
    assert_eq!(
        create("SHOW CREATE t"),
        object(ObjectKind::Table, false, None, "t")
    );
    assert_eq!(
        create("SHOW CREATE TABLE main.t"),
        object(ObjectKind::Table, false, Some("main"), "t")
    );
    assert_eq!(
        create("SHOW CREATE TEMPORARY TABLE tt"),
        object(ObjectKind::Table, true, None, "tt")
    );
    assert_eq!(
        create("SHOW CREATE TEMPORARY tt"),
        object(ObjectKind::Table, true, None, "tt")
    );
    assert_eq!(
        create("SHOW CREATE VIEW v"),
        object(ObjectKind::View, false, None, "v")
    );
    assert_eq!(
        create("SHOW CREATE DATABASE aux"),
        object(ObjectKind::Database, false, None, "aux")
    );
    // A word with no name after it is the name.
    assert_eq!(
        create("SHOW CREATE TABLE table"),
        object(ObjectKind::Table, false, None, "table")
    );
}

#[test]
fn describe_and_desc_name_a_table() {
    let Statement::Describe(name) = one("DESCRIBE t") else {
        panic!()
    };
    assert_eq!(name, qname(None, "t"));
    let Statement::Describe(name) = one("desc TABLE system.data_parts") else {
        panic!()
    };
    assert_eq!(name, qname(Some("system"), "data_parts"));
    let Statement::Describe(name) = one("DESCRIBE table") else {
        panic!()
    };
    assert_eq!(name, qname(None, "table"));
}

#[test]
fn exists_names_a_table_a_view_or_a_database() {
    let exists = |sql| match one(sql) {
        Statement::Exists(object) => object,
        other => panic!("{sql}: {other:?}"),
    };
    assert_eq!(
        exists("EXISTS t"),
        object(ObjectKind::Table, false, None, "t")
    );
    assert_eq!(
        exists("EXISTS TABLE aux.t"),
        object(ObjectKind::Table, false, Some("aux"), "t")
    );
    assert_eq!(
        exists("EXISTS TEMPORARY TABLE tt"),
        object(ObjectKind::Table, true, None, "tt")
    );
    assert_eq!(
        exists("EXISTS VIEW v"),
        object(ObjectKind::View, false, None, "v")
    );
    assert_eq!(
        exists("EXISTS DATABASE system"),
        object(ObjectKind::Database, false, None, "system")
    );
}

#[test]
fn malformed_introspection_statements_fail_to_parse() {
    for sql in [
        // SHOW TABLES rejects FROM together with TEMPORARY.
        "SHOW TEMPORARY TABLES FROM main",
        "SHOW TEMPORARY DATABASES",
        "SHOW TABLES LIKE name",
        "SHOW COLUMNS FROM t",
        "EXISTS TEMPORARY DATABASE d",
        "SHOW CREATE DATABASE main.d",
    ] {
        assert_eq!(fail_code(sql), ErrorCode::SyntaxError, "{sql}");
    }
    for sql in ["SHOW", "SHOW TABLES FROM", "DESCRIBE", "EXISTS"] {
        assert_eq!(fail_code(sql), ErrorCode::IncompleteInput, "{sql}");
    }
}

#[test]
fn table_names_a_column() {
    // TABLE remains a valid user column name.
    let Statement::Select(select) = one("SELECT table FROM inventory WHERE table = 't'") else {
        panic!()
    };
    let SelectCore::Query {
        where_clause: Some(filter),
        ..
    } = only_core(&select)
    else {
        panic!()
    };
    assert_eq!(sexpr(filter), "(= table 't')");
}

#[test]
fn native_foreign_key_declarations_parse_as_table_constraints() {
    let Statement::CreateTable(table) =
        one("CREATE TABLE t(a Int64, FOREIGN KEY(a) REFERENCES p(id) ON DELETE CASCADE)")
    else {
        panic!()
    };
    let CreateTableBody::Columns { constraints, .. } = table.body else {
        panic!()
    };
    assert_eq!(constraints.len(), 1);
    assert!(matches!(
        constraints[0].kind,
        TableConstraintKind::ForeignKey(_)
    ));
    let Statement::CreateTable(named) =
        one("CREATE TABLE t(a Int64, CONSTRAINT fk FOREIGN KEY(a) REFERENCES p(id))")
    else {
        panic!()
    };
    let CreateTableBody::Columns { constraints, .. } = named.body else {
        panic!()
    };
    assert_eq!(constraints.len(), 1);
    assert_eq!(constraints[0].name.as_deref(), Some("fk"));
    assert!(matches!(
        constraints[0].kind,
        TableConstraintKind::ForeignKey(_)
    ));
    assert_eq!(
        parse("CREATE TABLE t(a Int64 REFERENCES p(id))")
            .unwrap_err()
            .error_code(),
        ErrorCode::SyntaxError
    );
}

#[test]
fn higher_order_lambdas_parse_in_function_arguments() {
    for sql in [
        "array_map(x -> x + 1, [1, 2])",
        "array_map((x, y) -> x + y, [1], [2])",
        "array_fold((acc, x) -> acc + x, [1, 2], 0)",
        "array_map(x -> array_map(y -> x + y, [1]), [2])",
    ] {
        assert!(parse_expr_str(sql).is_ok(), "{sql}");
    }
    for sql in ["array_map(1 -> 1, [1])", "array_map((x, 1) -> x, [1])"] {
        assert_eq!(
            parse_expr_str(sql).unwrap_err().error_code(),
            ErrorCode::SyntaxError,
            "{sql}"
        );
    }
}

#[test]
fn parses_lightweight_update_and_truncate() {
    let Statement::Update(update) =
        one("UPDATE db.t SET n.a = [1], v = v + 1 WHERE id = 2 SETTINGS wait_for_mutations = 2")
    else {
        panic!()
    };
    assert_eq!(update.table.schema.as_deref(), Some("db"));
    assert_eq!(update.table.name, "t");
    assert_eq!(update.assignments.len(), 2);
    assert_eq!(update.assignments[0].0, "n.a");
    assert_eq!(update.settings.len(), 1);

    let Statement::Truncate { table, if_exists } = one("TRUNCATE TABLE IF EXISTS db.t SYNC") else {
        panic!()
    };
    assert_eq!(table.schema.as_deref(), Some("db"));
    assert_eq!(table.name, "t");
    assert!(if_exists);
    assert!(parse("UPDATE OR REPLACE t SET v = 1 WHERE 1").is_err());
    assert!(parse("TRUNCATE t").is_err());
}

#[test]
fn alter_table_replaces_change_table() {
    for sql in [
        "ALTER TABLE t ADD COLUMN c Int64",
        "ALTER TABLE t DROP COLUMN c",
        "ALTER TABLE t RENAME COLUMN a TO b",
        "ALTER TABLE t MODIFY COLUMN c String",
        "ALTER TABLE t MODIFY SETTING index_step = 4096",
        "ALTER TABLE t UPDATE v = 1 WHERE id = 2",
        "ALTER TABLE t DELETE WHERE id = 2",
        "alter table t add column c Int64",
    ] {
        assert!(
            matches!(parse(sql).unwrap().statements[0], Statement::AlterTable(_)),
            "{sql}"
        );
    }
    assert_eq!(
        parse("CHANGE TABLE t ADD COLUMN c Int64")
            .unwrap_err()
            .error_code(),
        ErrorCode::SyntaxError
    );
    // `change` is no longer a reserved keyword and may be used unquoted as an identifier.
    assert!(parse("SELECT change FROM t").is_ok());
    assert!(parse("CREATE TABLE change(change Int64)").is_ok());
}

#[test]
fn ttl_rules_parse_and_format_losslessly() {
    let sql = "CREATE TABLE events(ts DateTime, id UInt64, v Int64 TTL ts + INTERVAL 1 DAY) \
               ENGINE = ColumnStore ORDER BY (id, ts) \
               TTL ts + INTERVAL 1 DAY DELETE WHERE v = 0, \
                   ts + INTERVAL 2 DAY GROUP BY id SET `v` = sum(v), \
                   ts + INTERVAL 3 DAY TO DISK 'cold', \
                   ts + INTERVAL 4 DAY RECOMPRESS CODEC(ZSTD(-3))";
    let Statement::CreateTable(create) = one(sql) else {
        panic!()
    };
    let storage = create.storage.as_ref().unwrap();
    assert_eq!(storage.ttl.len(), 4);
    assert!(matches!(
        storage.ttl[0].action,
        TtlAction::Delete { predicate: Some(_) }
    ));
    assert!(matches!(storage.ttl[1].action, TtlAction::Rollup { .. }));
    assert_eq!(
        storage.ttl[2].action,
        TtlAction::MoveDisk("cold".to_string())
    );
    assert!(matches!(storage.ttl[3].action, TtlAction::Recompress(_)));

    let formatted = crate::format_create_table(&create, crate::Layout::OneLine);
    let Statement::CreateTable(reparsed) = one(&formatted) else {
        panic!()
    };
    assert_eq!(
        formatted,
        crate::format_create_table(&reparsed, crate::Layout::OneLine)
    );

    for (sql, expected) in [
        (
            "ALTER TABLE events MODIFY TTL ts + INTERVAL 1 DAY DELETE",
            "MODIFY TTL ts + to_interval_day(1) DELETE",
        ),
        ("ALTER TABLE events REMOVE TTL", "REMOVE TTL"),
        ("ALTER TABLE events REALIZE TTL", "REALIZE TTL"),
        (
            "ALTER TABLE events MODIFY COLUMN v REMOVE TTL",
            "MODIFY COLUMN v REMOVE TTL",
        ),
    ] {
        let Statement::AlterTable(alter) = one(sql) else {
            panic!()
        };
        let command = crate::format_alter_command(&alter.commands[0]);
        assert_eq!(command, expected);
        let Statement::AlterTable(reparsed) = one(&format!("ALTER TABLE events {command}")) else {
            panic!()
        };
        assert_eq!(command, crate::format_alter_command(&reparsed.commands[0]));
    }
}

#[test]
fn highlight_mask_follows_parser_context() {
    fn marked(sql: &str) -> Vec<&str> {
        let tokens = crate::tokenize(sql).unwrap();
        tokens
            .iter()
            .zip(crate::highlight_keywords(sql))
            .filter_map(|(token, marked)| marked.then_some(token.text(sql)))
            .collect()
    }

    assert_eq!(marked("SHOW TABLES"), ["SHOW", "TABLES"]);
    assert_eq!(marked("SHOW DATABASES"), ["SHOW", "DATABASES"]);
    assert_eq!(marked("SHOW TABLE"), ["SHOW"]);
    assert_eq!(
        marked("CREATE TABLE t (id Int32)"),
        ["CREATE", "TABLE", "Int32"]
    );
    assert_eq!(
        marked("SELECT true, false, null"),
        ["SELECT", "true", "false", "null"]
    );
    assert_eq!(
        marked("SHOW CREATE DICTIONARY d"),
        ["SHOW", "CREATE", "DICTIONARY"]
    );
    assert_eq!(
        marked("TRUNCATE TABLE t SYNC"),
        ["TRUNCATE", "TABLE", "SYNC"]
    );
    assert_eq!(
        marked("OPTIMIZE TABLE t FINAL"),
        ["OPTIMIZE", "TABLE", "FINAL"]
    );
    assert_eq!(
        marked("SELECT * FROM t SETTINGS max_workers = 2"),
        ["SELECT", "FROM", "SETTINGS"]
    );
    assert_eq!(marked("SELECT 1 FORMAT JSON"), ["SELECT", "FORMAT"]);
    assert_eq!(marked("SELECT 1 AS left"), ["SELECT", "AS"]);
}

#[test]
fn prepare_execute_deallocate_and_bind_params() {
    use crate::{QueryParam, Statement, format_expr, parse};

    // Anonymous `?` placeholders number 1..N per top-level statement.
    let ast = parse("SELECT ?, ?; SELECT ?").unwrap();
    assert_eq!(ast.statements.len(), 2);
    let Statement::Select(s1) = &ast.statements[0] else {
        panic!("expected SELECT");
    };
    let SelectBody::Select(SelectCore::Query { columns, .. }) = &s1.body else {
        panic!("expected Query");
    };
    let ResultColumn::Expr { expr: e1, .. } = &columns[0] else {
        panic!("expected expr");
    };
    let ResultColumn::Expr { expr: e2, .. } = &columns[1] else {
        panic!("expected expr");
    };
    assert_eq!(*e1, Expr::Param(QueryParam::Positional(1)));
    assert_eq!(*e2, Expr::Param(QueryParam::Positional(2)));
    assert_eq!(format_expr(e1), "$1");

    let Statement::Select(s2) = &ast.statements[1] else {
        panic!("expected SELECT");
    };
    let SelectBody::Select(SelectCore::Query { columns: c2, .. }) = &s2.body else {
        panic!("expected Query");
    };
    let ResultColumn::Expr { expr: e3, .. } = &c2[0] else {
        panic!("expected expr");
    };
    assert_eq!(*e3, Expr::Param(QueryParam::Positional(1)));

    // Named and typed parameters + formatting.
    let named = parse_expr_str(":user_id").unwrap();
    assert_eq!(
        named,
        Expr::Param(QueryParam::Named {
            name: "user_id".into(),
            type_name: None,
        })
    );
    assert_eq!(format_expr(&named), ":user_id");

    let at_param = parse_expr_str("@tenant").unwrap();
    assert_eq!(
        at_param,
        Expr::Param(QueryParam::Named {
            name: "tenant".into(),
            type_name: None,
        })
    );

    let typed = parse_expr_str("{items:Array(Nullable(Int64))}").unwrap();
    assert_eq!(
        typed,
        Expr::Param(QueryParam::Named {
            name: "items".into(),
            type_name: Some("Array(Nullable(Int64))".into()),
        })
    );
    assert_eq!(format_expr(&typed), "{items:Array(Nullable(Int64))}");

    // PREPARE with declared types.
    let prep = parse_one(
        "PREPARE find_user (Int64, Nullable(String)) AS SELECT * FROM users WHERE id = $1 AND name = $2",
    )
    .unwrap();
    let Statement::Prepare {
        name,
        param_types,
        statement,
    } = prep
    else {
        panic!("expected Prepare");
    };
    assert_eq!(name, "find_user");
    assert_eq!(param_types, vec!["Int64", "Nullable(String)"]);
    assert!(matches!(*statement, Statement::Select(_)));

    // EXECUTE with and without argument list.
    let exec = parse_one("EXECUTE find_user(1, 'ada')").unwrap();
    let Statement::Execute { name, args } = exec else {
        panic!("expected Execute");
    };
    assert_eq!(name, "find_user");
    assert_eq!(args.len(), 2);

    let exec_bare = parse_one("EXECUTE all_rows").unwrap();
    assert_eq!(
        exec_bare,
        Statement::Execute {
            name: "all_rows".into(),
            args: Vec::new(),
        }
    );

    // DEALLOCATE forms.
    assert_eq!(
        parse_one("DEALLOCATE find_user").unwrap(),
        Statement::Deallocate {
            name: Some("find_user".into()),
        }
    );
    assert_eq!(
        parse_one("DEALLOCATE PREPARE find_user").unwrap(),
        Statement::Deallocate {
            name: Some("find_user".into()),
        }
    );
    assert_eq!(
        parse_one("DEALLOCATE ALL").unwrap(),
        Statement::Deallocate { name: None }
    );
    assert_eq!(
        parse_one("DEALLOCATE PREPARE ALL").unwrap(),
        Statement::Deallocate { name: None }
    );

    // Non-reserved keywords remain usable as identifiers.
    assert!(parse("SELECT prepare, execute, deallocate FROM tasks").is_ok());
}

#[test]
fn sequence_ddl_identity_columns_and_insert_overriding() {
    // CREATE SEQUENCE with all options.
    let cs = parse_one(
        "CREATE SEQUENCE IF NOT EXISTS app.order_seq AS UInt64 \
         INCREMENT BY 5 MINVALUE 10 MAXVALUE 1000 START WITH 20 CACHE 16 CYCLE",
    )
    .unwrap();
    let Statement::CreateSequence(seq) = cs else {
        panic!("expected CreateSequence");
    };
    assert!(!seq.temp);
    assert!(seq.if_not_exists);
    assert_eq!(seq.name.schema.as_deref(), Some("app"));
    assert_eq!(seq.name.name, "order_seq");
    assert_eq!(seq.options.data_type.as_deref(), Some("UInt64"));
    assert_eq!(seq.options.increment, Some(5));
    assert_eq!(seq.options.min_value, Some(Some(10)));
    assert_eq!(seq.options.max_value, Some(Some(1000)));
    assert_eq!(seq.options.start, Some(20));
    assert_eq!(seq.options.cache, Some(16));
    assert_eq!(seq.options.cycle, Some(true));
    let formatted = crate::format_create_sequence(&seq, crate::Layout::OneLine);
    let reparsed = parse_one(&formatted).unwrap();
    assert_eq!(Statement::CreateSequence(seq), reparsed);

    // CREATE TEMPORARY SEQUENCE + NO MINVALUE / NO MAXVALUE / NO CYCLE.
    let tcs = parse_one(
        "CREATE TEMPORARY SEQUENCE tmp_seq INCREMENT -1 NO MINVALUE NO MAXVALUE NO CYCLE",
    )
    .unwrap();
    let Statement::CreateSequence(tseq) = tcs else {
        panic!("expected temporary CreateSequence");
    };
    assert!(tseq.temp);
    assert_eq!(tseq.options.increment, Some(-1));
    assert_eq!(tseq.options.min_value, Some(None));
    assert_eq!(tseq.options.max_value, Some(None));
    assert_eq!(tseq.options.cycle, Some(false));

    // ALTER SEQUENCE (strictly ALTER SEQUENCE; CHANGE SEQUENCE must be rejected).
    let alt =
        parse_one("ALTER SEQUENCE IF EXISTS order_seq INCREMENT BY 2 RESTART WITH 50 CACHE 8")
            .unwrap();
    let Statement::AlterSequence(alt_seq) = alt else {
        panic!("expected AlterSequence");
    };
    assert!(alt_seq.if_exists);
    assert_eq!(alt_seq.options.increment, Some(2));
    assert_eq!(alt_seq.options.restart, Some(Some(50)));
    assert_eq!(alt_seq.options.cache, Some(8));
    let alt_formatted = crate::format_alter_sequence(&alt_seq, crate::Layout::OneLine);
    assert_eq!(
        parse_one(&alt_formatted).unwrap(),
        Statement::AlterSequence(alt_seq)
    );
    assert_eq!(
        parse_code("CHANGE SEQUENCE order_seq RESTART WITH 1"),
        ErrorCode::SyntaxError
    );

    // DROP / SHOW CREATE / EXISTS SEQUENCE.
    let drop_seq = parse_one("DROP TEMPORARY SEQUENCE IF EXISTS tmp_seq SYNC").unwrap();
    let Statement::Drop(drop) = drop_seq else {
        panic!("expected Drop");
    };
    assert_eq!(drop.kind, DropKind::Sequence);
    assert!(drop.temporary);
    assert!(drop.if_exists);
    assert!(drop.sync);

    let show_seq = parse_one("SHOW CREATE SEQUENCE order_seq").unwrap();
    assert!(matches!(
        show_seq,
        Statement::ShowCreate(ObjectRef {
            kind: ObjectKind::Sequence,
            ..
        })
    ));
    let exists_seq = parse_one("EXISTS TEMPORARY SEQUENCE tmp_seq").unwrap();
    assert!(matches!(
        exists_seq,
        Statement::Exists(ObjectRef {
            kind: ObjectKind::Sequence,
            temporary: true,
            ..
        })
    ));

    // Column identity / auto-increment / serial syntax.
    let ct = parse_one(
        "CREATE TABLE items (\
            id Int64 GENERATED ALWAYS AS IDENTITY (START WITH 10 INCREMENT BY 2), \
            alt Int32 GENERATED BY DEFAULT AS IDENTITY, \
            ai UInt64 AUTO_INCREMENT, \
            s SERIAL, \
            bs BIGSERIAL, \
            ss SMALLSERIAL\
         ) ENGINE = MemoryStore",
    )
    .unwrap();
    let Statement::CreateTable(ct) = ct else {
        panic!("expected CreateTable");
    };
    let CreateTableBody::Columns { columns: cols, .. } = ct.body else {
        panic!("expected column list");
    };
    assert_eq!(cols.len(), 6);
    assert!(cols[0].constraints.iter().any(|c| matches!(
        &c.kind,
        ColumnConstraintKind::Identity(spec)
            if spec.kind == IdentityKind::Always
                && spec.options.start == Some(10)
                && spec.options.increment == Some(2)
    )));
    assert!(cols[1].constraints.iter().any(|c| matches!(
        &c.kind,
        ColumnConstraintKind::Identity(spec) if spec.kind == IdentityKind::ByDefault
    )));
    assert!(cols[2].constraints.iter().any(|c| matches!(
        &c.kind,
        ColumnConstraintKind::Identity(spec) if spec.kind == IdentityKind::AutoIncrement
    )));

    // INSERT OVERRIDING {SYSTEM | USER} VALUE and DEFAULT cells.
    let ins_sys =
        parse_one("INSERT INTO items (id, alt) OVERRIDING SYSTEM VALUE VALUES (1, DEFAULT)")
            .unwrap();
    let Statement::Insert(ins) = ins_sys else {
        panic!("expected Insert");
    };
    assert_eq!(ins.overriding, Some(InsertOverriding::SystemValue));
    let InsertSource::Values(rows) = &ins.source else {
        panic!("expected Values");
    };
    assert_eq!(rows[0][1], Expr::Default);

    let ins_usr = parse_one("INSERT INTO items (id) OVERRIDING USER VALUE SELECT 99").unwrap();
    let Statement::Insert(ins_u) = ins_usr else {
        panic!("expected Insert");
    };
    assert_eq!(ins_u.overriding, Some(InsertOverriding::UserValue));

    // Non-reserved sequence keywords remain usable as column identifiers.
    assert!(
        parse("SELECT sequence, increment, minvalue, maxvalue, cache, cycle, restart FROM t")
            .is_ok()
    );
}

#[test]
fn grouping_sets_rollup_cube_totals_and_ordered_aggregates() {
    use crate::format::{Layout, format_select};

    // Non-reserved analytical keywords remain usable as column identifiers and aliases.
    assert!(parse("SELECT rollup, cube, grouping, sets, totals, within FROM t AS within").is_ok());

    // GROUPING SETS, ROLLUP, CUBE, composite items, empty set, mixed GROUP BY, and modifiers.
    for sql in [
        "SELECT a, b, count(*) FROM t GROUP BY GROUPING SETS ((a, b), (a), ())",
        "SELECT a, b, count(*) FROM t GROUP BY GROUPING SETS (a, b, ())",
        "SELECT a, b, count(*) FROM t GROUP BY ROLLUP(a, b)",
        "SELECT a, b, c, count(*) FROM t GROUP BY ROLLUP(a, (b, c))",
        "SELECT a, b, count(*) FROM t GROUP BY CUBE(a, b)",
        "SELECT a, b, c, count(*) FROM t GROUP BY a, ROLLUP(b, c)",
        "SELECT count(*) FROM t GROUP BY ()",
        "SELECT (a + b) * 2, count(*) FROM t GROUP BY ROLLUP((a + b) * 2)",
        "SELECT a, b, count(*) FROM t GROUP BY a, b WITH ROLLUP",
        "SELECT a, b, count(*) FROM t GROUP BY a, b WITH CUBE",
        "SELECT a, count(*) FROM t GROUP BY a WITH TOTALS",
        "SELECT a, count(*) FROM t GROUP BY a WITH ROLLUP WITH TOTALS",
        "SELECT a, count(*) FROM t GROUP BY a HAVING count(*) > 1 WITH TOTALS",
        "SELECT group_concat(x, ',' ORDER BY y DESC NULLS FIRST) FROM t",
        "SELECT group_concat(DISTINCT x ORDER BY y ASC, z DESC NULLS LAST) FROM t",
        "SELECT group_array(x) WITHIN GROUP (ORDER BY y DESC) FILTER (WHERE y > 0) FROM t",
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) FROM t",
        "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY x DESC) FROM t",
        "SELECT mode() WITHIN GROUP (ORDER BY x ASC) FROM t",
    ] {
        let stmt = parse_one(sql).unwrap_or_else(|e| panic!("failed to parse `{sql}`: {e}"));
        let Statement::Select(select) = stmt else {
            panic!("expected Select for `{sql}`");
        };
        let formatted = format_select(&select, Layout::OneLine);
        let reparsed = parse_one(&formatted)
            .unwrap_or_else(|e| panic!("failed to reparse `{formatted}` from `{sql}`: {e}"));
        let Statement::Select(select2) = reparsed else {
            panic!("expected Select on reparse");
        };
        assert_eq!(
            format_select(&select2, Layout::OneLine),
            formatted,
            "format roundtrip mismatch for `{sql}`"
        );
    }

    // Verify AST structure of WITHIN GROUP vs in-arg ORDER BY.
    let Statement::Select(sel) =
        parse_one("SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x DESC) FROM t").unwrap()
    else {
        panic!("expected Select");
    };
    let SelectBody::Select(SelectCore::Query { columns, .. }) = &sel.body else {
        panic!("expected Query");
    };
    let ResultColumn::Expr {
        expr:
            Expr::Function {
                name,
                order_by,
                within_group,
                ..
            },
        ..
    } = &columns[0]
    else {
        panic!("expected Function");
    };
    assert_eq!(name, "percentile_cont");
    assert!(*within_group);
    assert_eq!(order_by.len(), 1);
    assert_eq!(order_by[0].order, Some(SortOrder::Desc));

    // Syntax error checks.
    for bad in [
        "SELECT count(*) FROM t GROUP BY ROLLUP()",
        "SELECT count(*) FROM t GROUP BY CUBE()",
        "SELECT count(*) FROM t GROUP BY GROUPING SETS ()",
        "SELECT count(*) FROM t WITH TOTALS",
        "SELECT count(*) FROM t WITH ROLLUP",
        "SELECT a, count(*) FROM t GROUP BY a WITH ROLLUP WITH CUBE",
        "SELECT a, count(*) FROM t GROUP BY a WITH TOTALS WITH TOTALS",
        "SELECT group_concat(x ORDER BY y) WITHIN GROUP (ORDER BY z) FROM t",
    ] {
        assert!(parse(bad).is_err(), "expected parse error for `{bad}`");
    }
}

#[test]
fn analytical_filtering_projections_pivot_unpivot_and_sample() {
    use crate::format::{Layout, format_create_table, format_select};

    // Non-reserved Phase 3B keywords remain usable as column identifiers and bare aliases.
    assert!(
        parse(
            "SELECT qualify, pivot, unpivot, sample, fetch, next, only, include \
             FROM t AS sample"
        )
        .is_ok()
    );
    assert!(parse("SELECT a AS qualify, b fetch, c sample FROM t").is_ok());

    // Round-trip every Phase 3B SELECT construct through parser -> formatter -> parser.
    for sql in [
        "SELECT a, row_number() OVER (PARTITION BY a ORDER BY b) AS rn FROM t QUALIFY rn = 1",
        "SELECT a, sum(b) OVER w AS s FROM t WINDOW w AS (PARTITION BY a) QUALIFY s > 10",
        "SELECT a, sum(b) OVER w AS s FROM t QUALIFY s > 10 WINDOW w AS (PARTITION BY a)",
        "SELECT DISTINCT ON (a) a, b FROM t ORDER BY a, b DESC",
        "SELECT DISTINCT ON (a, b) a, b, c FROM t ORDER BY a ASC NULLS FIRST, b DESC, c",
        "SELECT a, b FROM t ORDER BY a, b LIMIT 2 BY a",
        "SELECT a, b FROM t ORDER BY a, b LIMIT 2 OFFSET 1 BY a, b LIMIT 10 OFFSET 2",
        "SELECT a, b FROM t ORDER BY a, b LIMIT 1, 2 BY a",
        "SELECT a, b FROM t ORDER BY a FETCH FIRST 5 ROWS ONLY",
        "SELECT a, b FROM t ORDER BY a FETCH NEXT ROW ONLY",
        "SELECT a, b FROM t ORDER BY a FETCH FIRST 3 ROWS WITH TIES",
        "SELECT a, b FROM t ORDER BY a OFFSET 2 ROWS FETCH NEXT 4 ROWS WITH TIES",
        "SELECT a, b FROM t ORDER BY a LIMIT 5 WITH TIES",
        "SELECT a, b FROM t ORDER BY a LIMIT 5 OFFSET 2 WITH TIES",
        "SELECT * EXCLUDE (b) FROM t",
        "SELECT * EXCLUDE b FROM t",
        "SELECT * EXCLUDE (b, c) REPLACE (a + 1 AS a) FROM t",
        "SELECT * REPLACE (a * 2 AS a, upper(b) AS b) FROM t",
        "SELECT t.* EXCLUDE (c) REPLACE (a + 1 AS a) FROM t",
        "SELECT * FROM sales PIVOT (sum(amount) FOR quarter IN ('Q1', 'Q2' AS q2)) AS p",
        "SELECT * FROM sales PIVOT (sum(amount) AS total, count(*) AS cnt FOR (region, quarter) IN (('eu', 'Q1') AS eu_q1, ('us', 'Q2')))",
        "SELECT * FROM metrics UNPIVOT (val FOR quarter IN (q1, q2 AS Q2)) AS u",
        "SELECT * FROM metrics UNPIVOT INCLUDE NULLS (val FOR quarter IN (q1, q2))",
        "SELECT * FROM metrics UNPIVOT EXCLUDE NULLS ((v1, v2) FOR period IN ((a1, b1) AS p1, (a2, b2) AS p2))",
        "SELECT count(*) FROM events SAMPLE 0.1",
        "SELECT count(*) FROM events SAMPLE 1.0",
        "SELECT count(*) FROM events SAMPLE 1/10 OFFSET 2/10",
        "SELECT count(*) FROM events SAMPLE 0.25 OFFSET 0.5 AS e",
        "SELECT count(*) FROM events SAMPLE 10000",
    ] {
        let stmt = parse_one(sql).unwrap_or_else(|e| panic!("failed to parse `{sql}`: {e}"));
        let Statement::Select(select) = stmt else {
            panic!("expected Select for `{sql}`");
        };
        let formatted = format_select(&select, Layout::OneLine);
        let reparsed = parse_one(&formatted)
            .unwrap_or_else(|e| panic!("failed to reparse `{formatted}` from `{sql}`: {e}"));
        let Statement::Select(select2) = reparsed else {
            panic!("expected Select on reparse");
        };
        assert_eq!(
            format_select(&select2, Layout::OneLine),
            formatted,
            "format roundtrip mismatch for `{sql}`"
        );
    }

    // CREATE TABLE ... SAMPLE BY round-trip.
    for ddl in [
        "CREATE TABLE events (id UInt64, v Int64) ENGINE = ColumnStore ORDER BY id SAMPLE BY id",
        "CREATE TABLE events (ts DateTime, id UInt64, v Int64) ENGINE = ColumnStore PRIMARY KEY (id) ORDER BY (id, ts) SAMPLE BY city_hash64(id)",
    ] {
        let stmt = parse_one(ddl).unwrap_or_else(|e| panic!("failed to parse `{ddl}`: {e}"));
        let Statement::CreateTable(ct) = stmt else {
            panic!("expected CreateTable for `{ddl}`");
        };
        assert!(
            ct.storage
                .as_ref()
                .and_then(|s| s.sample_by.as_ref())
                .is_some()
        );
        let formatted = format_create_table(&ct, Layout::OneLine);
        let Statement::CreateTable(ct2) = parse_one(&formatted)
            .unwrap_or_else(|e| panic!("failed to reparse `{formatted}`: {e}"))
        else {
            panic!("expected CreateTable on reparse");
        };
        assert_eq!(format_create_table(&ct2, Layout::OneLine), formatted);
    }

    // Syntax error checks.
    for bad in [
        "SELECT DISTINCT ON () a FROM t",
        "SELECT * EXCLUDE () FROM t",
        "SELECT * REPLACE () FROM t",
        "SELECT * REPLACE (a + 1) FROM t",
        "SELECT a FROM t ORDER BY a FETCH FIRST 5 ROWS",
        "SELECT a FROM t ORDER BY a LIMIT 2 BY",
        "SELECT * FROM t PIVOT (FOR q IN ('a'))",
        "SELECT * FROM t PIVOT (sum(x) FOR q IN ())",
        "SELECT * FROM t UNPIVOT (v FOR k IN ())",
        "SELECT * FROM t SAMPLE",
        "SELECT * FROM t SAMPLE 1/0",
    ] {
        assert!(parse(bad).is_err(), "expected parse error for `{bad}`");
    }
}

#[test]
fn phase_3c_analytical_joins_windows_operators_roundtrip() {
    use crate::format::{Layout, format_create_table, format_select};

    for sql in [
        // ASOF JOIN variants
        "SELECT * FROM a ASOF JOIN b ON a.k = b.k AND a.ts >= b.ts",
        "SELECT * FROM a ASOF LEFT JOIN b ON a.k = b.k AND a.ts > b.ts",
        "SELECT * FROM a LEFT ASOF JOIN b ON a.k = b.k AND a.ts <= b.ts",
        "SELECT * FROM a INNER ASOF JOIN b USING (k, ts)",
        // RIGHT SEMI / RIGHT ANTI
        "SELECT b.id FROM a RIGHT SEMI JOIN b ON a.id = b.id",
        "SELECT b.id FROM a RIGHT ANTI JOIN b ON a.id = b.id",
        // LATERAL subqueries and table functions
        "SELECT t.id, sub.y FROM t CROSS JOIN LATERAL (SELECT t.x + 1 AS y) AS sub",
        "SELECT t.id, sub.y FROM t LEFT JOIN LATERAL (SELECT u.v AS y FROM u WHERE u.k = t.k) AS sub ON true",
        "SELECT t.id, sub.y FROM t, LATERAL (SELECT t.x AS y) AS sub",
        "SELECT t.id, n.number FROM t CROSS JOIN LATERAL numbers(t.n) AS n",
        // ARRAY JOIN / LEFT ARRAY JOIN
        "SELECT id, tags FROM t ARRAY JOIN tags",
        "SELECT id, tag FROM t ARRAY JOIN tags AS tag",
        "SELECT id, a, b FROM t LEFT ARRAY JOIN arr1 AS a, arr2 AS b",
        "SELECT id, x, y FROM t ARRAY JOIN xs AS x LEFT ARRAY JOIN ys AS y",
        // Window EXCLUDE and IGNORE/RESPECT NULLS
        "SELECT sum(x) OVER (ORDER BY k ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) FROM t",
        "SELECT sum(x) OVER (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE GROUP) FROM t",
        "SELECT sum(x) OVER (ORDER BY k GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE TIES) FROM t",
        "SELECT sum(x) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE NO OTHERS) FROM t",
        "SELECT first_value(x) IGNORE NULLS OVER (ORDER BY k) FROM t",
        "SELECT last_value(x) RESPECT NULLS OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM t",
        "SELECT nth_value(x, 2) IGNORE NULLS OVER (ORDER BY k) FROM t",
        "SELECT lag(x, -1, 0) IGNORE NULLS OVER (ORDER BY k) FROM t",
        "SELECT lead(x, -2) RESPECT NULLS OVER (ORDER BY k) FROM t",
        // Bitwise, exponentiation, integer division & coexistence with JSON `.^`
        "SELECT a & b | c ^ d, ~a, a << 2, b >> 1, a // b, a ** b FROM t",
        "SELECT j.^sub, a ^ b FROM t",
        // Recursive CTE UNION DISTINCT
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION DISTINCT SELECT n + 1 FROM r WHERE n < 5) SELECT n FROM r",
        // Non-reserved keywords remain valid identifiers
        "SELECT array, asof, lateral, respect FROM lateral",
    ] {
        let stmt = parse_one(sql).unwrap_or_else(|e| panic!("failed to parse `{sql}`: {e}"));
        let Statement::Select(select) = stmt else {
            panic!("expected Select for `{sql}`");
        };
        let formatted = format_select(&select, Layout::OneLine);
        let reparsed = parse_one(&formatted)
            .unwrap_or_else(|e| panic!("failed to reparse `{formatted}` from `{sql}`: {e}"));
        let Statement::Select(select2) = reparsed else {
            panic!("expected Select on reparse");
        };
        assert_eq!(
            format_select(&select2, Layout::OneLine),
            formatted,
            "format roundtrip mismatch for `{sql}`"
        );
    }

    // Operator precedence: ~ > ^/** (right-assoc) > * / // % > + - > << >> > & > | > comparisons
    assert_eq!(se("a | b & c"), "(| a (& b c))");
    assert_eq!(se("2 ^ 3 ^ 2"), "(^ 2 (^ 3 2))");
    assert_eq!(se("2 ** 3 ** 2"), "(^ 2 (^ 3 2))");
    assert_eq!(se("a * b ^ c"), "(* a (^ b c))");
    assert_eq!(se("a + b // c"), "(+ a (// b c))");
    assert_eq!(se("a & b << 2"), "(& a (<< b 2))");
    assert_eq!(se("~a & b"), "(& (bitnot a) b)");
    assert_eq!(se("a & 1 = 0"), "(= (& a 1) 0)");
    assert_eq!(se("a + 1 << 2"), "(<< (+ a 1) 2)");

    // Column-level COLLATE in CREATE TABLE and ALTER TABLE round-trip.
    for ddl in [
        "CREATE TABLE words (id Int64, w String COLLATE 'de') ENGINE = MemoryStore",
        "CREATE TABLE words (w Nullable(String) DEFAULT 'a' COLLATE 'en-u-ks-level1') ENGINE = MemoryStore",
    ] {
        let stmt = parse_one(ddl).unwrap_or_else(|e| panic!("failed to parse `{ddl}`: {e}"));
        let Statement::CreateTable(ct) = stmt else {
            panic!("expected CreateTable for `{ddl}`");
        };
        let formatted = format_create_table(&ct, Layout::OneLine);
        let Statement::CreateTable(ct2) = parse_one(&formatted)
            .unwrap_or_else(|e| panic!("failed to reparse `{formatted}` from `{ddl}`: {e}"))
        else {
            panic!("expected CreateTable on reparse");
        };
        assert_eq!(format_create_table(&ct2, Layout::OneLine), formatted);
    }

    assert!(parse("ALTER TABLE words MODIFY COLUMN w COLLATE 'sv'").is_ok());

    // Invalid column COLLATE locale fails at parse time with UNSUPPORTED_COLLATION_LOCALE.
    let err = parse("CREATE TABLE words (w String COLLATE 'xx') ENGINE = MemoryStore").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnsupportedCollationLocale);
}

#[test]
fn with_fill_interpolate_and_locf_roundtrip() {
    for sql in [
        "SELECT x, v FROM t ORDER BY x ASC WITH FILL FROM 1 TO 10 STEP 2",
        "SELECT ts, v FROM t ORDER BY ts WITH FILL FROM '2024-01-01 00:00:00' TO '2024-01-02 00:00:00' STEP INTERVAL 1 HOUR STALENESS INTERVAL 3 HOUR",
        "SELECT g, ts, v FROM t ORDER BY g ASC, ts DESC WITH FILL STEP -INTERVAL 10 SECOND INTERPOLATE",
        "SELECT ts, a, b, c FROM t ORDER BY ts WITH FILL STEP 1 INTERPOLATE (a, b AS LOCF, c AS c + 1)",
        "SELECT ts, v FROM t ORDER BY ts WITH FILL STEP 1 INTERPOLATE (v AS LOCF(v)) LIMIT 5",
        // Non-reserved keywords remain valid identifiers.
        "SELECT fill, step, staleness, interpolate, locf FROM fill",
    ] {
        let stmt = parse_one(sql).unwrap_or_else(|e| panic!("failed to parse `{sql}`: {e}"));
        let Statement::Select(select) = stmt else {
            panic!("expected Select for `{sql}`");
        };
        let formatted = crate::format_select(&select, crate::Layout::OneLine);
        let Statement::Select(select2) = parse_one(&formatted)
            .unwrap_or_else(|e| panic!("failed to reparse `{formatted}` from `{sql}`: {e}"))
        else {
            panic!("expected Select on reparse");
        };
        assert_eq!(
            crate::format_select(&select2, crate::Layout::OneLine),
            formatted,
            "format roundtrip mismatch for `{sql}`"
        );
    }

    assert!(parse("SELECT x FROM t ORDER BY x INTERPOLATE (x)").is_err());
    assert!(parse("SELECT x FROM t ORDER BY x WITH FILL INTERPOLATE ()").is_err());
    assert!(parse("SELECT x FROM t ORDER BY x WITH FILL FROM 1 FROM 2").is_err());
    assert!(parse("SELECT x FROM t ORDER BY x WITH FILL STEP 1 STEP 2").is_err());
}

#[test]
fn modern_dml_roundtrip_and_errors() {
    use crate::format::{Layout, format_statement};

    // Non-reserved Phase 5 keywords remain valid column identifiers and aliases.
    assert!(parse("SELECT merge, matched, conflict, nothing, excluded FROM t AS merge").is_ok());

    for sql in [
        "INSERT INTO t DEFAULT VALUES",
        "INSERT INTO t DEFAULT VALUES RETURNING *",
        "INSERT INTO t (a, b) VALUES (1, 2) ON CONFLICT DO NOTHING",
        "INSERT INTO t (a, b) VALUES (1, 2) ON CONFLICT (a) DO NOTHING RETURNING a, b",
        "INSERT INTO t (a, b) VALUES (1, 2) ON CONFLICT (a) DO UPDATE SET b = excluded.b WHERE t.b < excluded.b RETURNING a, b AS new_b",
        "REPLACE INTO t (a, b) VALUES (1, 2)",
        "REPLACE INTO t (a, b) VALUES (1, 2) RETURNING *",
        "REPLACE INTO t DEFAULT VALUES RETURNING *",
        "UPDATE t SET b = 10",
        "UPDATE t SET b = DEFAULT WHERE a = 1 RETURNING a, b",
        "UPDATE t AS tgt SET b = s.b FROM src AS s WHERE tgt.a = s.a RETURNING tgt.*",
        "WITH c AS (SELECT 1 AS a, 99 AS b) UPDATE t SET b = c.b FROM c WHERE t.a = c.a RETURNING t.a, t.b",
        "DELETE FROM t",
        "DELETE FROM t WHERE a = 1 RETURNING *",
        "DELETE FROM t AS tgt USING src AS s WHERE tgt.a = s.a RETURNING tgt.a, s.b",
        "WITH c AS (SELECT 1 AS a) DELETE FROM t USING c WHERE t.a = c.a RETURNING a",
        "MERGE INTO t AS tgt USING s AS src ON tgt.a = src.a WHEN MATCHED AND src.b > 0 THEN UPDATE SET b = src.b WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT (a, b) VALUES (src.a, src.b) WHEN NOT MATCHED BY SOURCE THEN DO NOTHING RETURNING tgt.a, tgt.b",
        "WITH c AS (SELECT 1 AS a, 2 AS b) MERGE INTO t USING c ON t.a = c.a WHEN NOT MATCHED BY TARGET THEN INSERT DEFAULT VALUES WHEN NOT MATCHED BY SOURCE AND t.b = 0 THEN DELETE",
    ] {
        let stmt = parse_one(sql).unwrap_or_else(|e| panic!("failed to parse `{sql}`: {e}"));
        let formatted = format_statement(&stmt, Layout::OneLine)
            .unwrap_or_else(|| panic!("format_statement returned None for `{sql}`"));
        let reparsed = parse_one(&formatted)
            .unwrap_or_else(|e| panic!("failed to reparse `{formatted}` from `{sql}`: {e}"));
        assert_eq!(
            format_statement(&reparsed, Layout::OneLine),
            Some(formatted),
            "format roundtrip mismatch for `{sql}`"
        );
    }

    // REPLACE without INTO also parses.
    let Statement::Insert(rep) = parse_one("REPLACE t (a, b) VALUES (1, 2)").unwrap() else {
        panic!("expected Insert for REPLACE");
    };
    assert!(rep.replace);

    // Syntax error checks.
    for bad in [
        "INSERT INTO t (a) DEFAULT VALUES",
        "REPLACE INTO t VALUES (1) ON CONFLICT DO NOTHING",
        "INSERT INTO t VALUES (1) ON CONFLICT DO UPDATE",
        "MERGE INTO t USING s ON t.a = s.a",
        "MERGE INTO t USING s WHEN MATCHED THEN DELETE",
        "UPDATE t SET",
    ] {
        assert!(parse(bad).is_err(), "expected parse error for `{bad}`");
    }
}

#[test]
fn phase6_materialized_views_and_temporary_views_roundtrip() {
    use crate::{Layout, format_statement};
    for sql in [
        "CREATE TEMPORARY VIEW tv AS SELECT 1 AS a",
        "CREATE OR REPLACE TEMPORARY VIEW tv (x) AS SELECT 2",
        "CREATE OR REPLACE VIEW v AS SELECT 1 AS a",
        "CREATE MATERIALIZED VIEW mv TO dst AS SELECT id, v FROM src",
        "CREATE MATERIALIZED VIEW IF NOT EXISTS mv ENGINE = MemoryStore POPULATE AS SELECT id, v FROM src",
        "CREATE OR REPLACE MATERIALIZED VIEW mv (id Int64, total Int64) ENGINE = ColumnStore ORDER BY id AS SELECT id, sum(v) FROM src GROUP BY id",
        "CREATE MATERIALIZED VIEW mv REFRESH EVERY 5 MINUTE OFFSET 10 SECOND REPLACE AS SELECT count() FROM src",
        "CREATE MATERIALIZED VIEW mv TO dst REFRESH AFTER 30 SECOND APPEND AS SELECT id FROM src",
        "CREATE MATERIALIZED VIEW mv WITH NO DATA AS SELECT id FROM src",
        "CREATE MATERIALIZED VIEW mv AS SELECT id FROM src WITH DATA",
        "REFRESH MATERIALIZED VIEW mv",
        "REFRESH MATERIALIZED VIEW CONCURRENTLY db.mv",
        "REFRESH MATERIALIZED VIEW mv WITH NO DATA",
    ] {
        let stmt = parse_one(sql).unwrap_or_else(|e| panic!("failed to parse `{sql}`: {e}"));
        let formatted = format_statement(&stmt, Layout::OneLine)
            .unwrap_or_else(|| panic!("expected formatter output for `{sql}`"));
        let reparsed = parse_one(&formatted)
            .unwrap_or_else(|e| panic!("failed to reparse `{formatted}`: {e}"));
        assert_eq!(
            format_statement(&reparsed, Layout::OneLine),
            Some(formatted),
            "format roundtrip mismatch for `{sql}`"
        );
    }

    // DROP / SHOW CREATE / EXISTS / SYSTEM PAUSE|RESUME REFRESH.
    for sql in [
        "DROP TEMPORARY VIEW IF EXISTS tv",
        "DROP MATERIALIZED VIEW IF EXISTS db.mv SYNC",
        "SHOW CREATE MATERIALIZED VIEW db.mv",
        "EXISTS MATERIALIZED VIEW db.mv",
        "SYSTEM PAUSE REFRESH",
        "SYSTEM PAUSE REFRESH db.mv",
        "SYSTEM RESUME REFRESH",
        "SYSTEM RESUME REFRESH db.mv",
    ] {
        assert!(parse_one(sql).is_ok(), "expected `{sql}` to parse");
    }

    // Invalid combinations.
    for bad in [
        "CREATE OR REPLACE VIEW IF NOT EXISTS v AS SELECT 1",
        "CREATE OR REPLACE MATERIALIZED VIEW IF NOT EXISTS mv AS SELECT 1",
        "CREATE TEMPORARY MATERIALIZED VIEW mv AS SELECT 1",
        "DROP TEMPORARY MATERIALIZED VIEW mv",
        "CREATE MATERIALIZED VIEW mv REFRESH EVERY 0 SECOND AS SELECT 1",
        "CREATE MATERIALIZED VIEW mv WITH DATA AS SELECT 1 WITH NO DATA",
        "REFRESH VIEW mv",
    ] {
        assert!(parse(bad).is_err(), "expected parse error for `{bad}`");
    }
}

#[test]
fn insert_settings_parse_format_and_prefix_fallback() {
    use crate::{Layout, StatementPrefix, format_statement, parse_statement_prefix};

    let Statement::Insert(pre) =
        one("INSERT INTO t SETTINGS async_insert = 1, wait_for_async_insert = 0 VALUES (1, 'a')")
    else {
        panic!("expected Insert");
    };
    assert_eq!(pre.settings.len(), 2);
    assert_eq!(pre.settings[0].name, "async_insert");
    assert_eq!(pre.settings[1].name, "wait_for_async_insert");

    let Statement::Insert(post) = one("INSERT INTO t VALUES (1, 'a') SETTINGS async_insert = 1")
    else {
        panic!("expected Insert");
    };
    assert_eq!(post.settings.len(), 1);
    assert_eq!(post.settings[0].name, "async_insert");

    let Statement::Insert(fmt_stmt) =
        one("INSERT INTO t (a, b) SETTINGS async_insert = 1 FORMAT JSONEachRow")
    else {
        panic!("expected Insert");
    };
    assert_eq!(fmt_stmt.settings.len(), 1);
    assert_eq!(
        format_statement(&Statement::Insert(fmt_stmt.clone()), Layout::OneLine),
        Some("INSERT INTO t (a, b) SETTINGS async_insert = 1 FORMAT JSONEachRow".into())
    );

    // Trailing SETTINGS after VALUES must fall back to the full SQL parser in `parse_statement_prefix`.
    let Some(StatementPrefix::Statement {
        statement,
        formatted_insert,
        ..
    }) =
        parse_statement_prefix("INSERT INTO t VALUES (1, 'a') SETTINGS async_insert = 1;").unwrap()
    else {
        panic!("expected StatementPrefix::Statement");
    };
    assert!(formatted_insert.is_none());
    let Statement::Insert(ins) = statement else {
        panic!("expected Insert");
    };
    assert_eq!(ins.settings.len(), 1);
    assert_eq!(ins.settings[0].name, "async_insert");

    // Pre-source SETTINGS with FORMAT preserves the prefix and parses inline payload.
    let Some(StatementPrefix::Statement {
        statement,
        formatted_insert: Some(fi),
        ..
    }) = parse_statement_prefix(
        "INSERT INTO t (a, b) SETTINGS async_insert = 1 FORMAT json_lines\n{\"a\":1,\"b\":\"x\"}",
    )
    .unwrap()
    else {
        panic!("expected formatted insert");
    };
    assert_eq!(fi.format, "json_lines");
    assert_eq!(fi.prefix, "INSERT INTO t (a, b) SETTINGS async_insert = 1");
    assert_eq!(fi.data, "{\"a\":1,\"b\":\"x\"}");
    let Statement::Insert(ins) = statement else {
        panic!("expected Insert");
    };
    assert_eq!(ins.settings.len(), 1);

    // Round-trip formatting for VALUES, DEFAULT VALUES, SELECT, and FORMAT with SETTINGS.
    for sql in [
        "INSERT INTO t VALUES (1, 'a') SETTINGS async_insert = 1, wait_for_async_insert = 0",
        "INSERT INTO t DEFAULT VALUES SETTINGS async_insert = 1",
        "INSERT INTO t SETTINGS async_insert = 1 DEFAULT VALUES",
        "INSERT INTO t SELECT 1 SETTINGS async_insert = 1",
        "INSERT INTO t (a, b) SETTINGS async_insert = 1 FORMAT json_lines",
    ] {
        let stmt = one(sql);
        let formatted = format_statement(&stmt, Layout::OneLine).unwrap();
        let reparsed = one(&formatted);
        assert_eq!(
            format_statement(&reparsed, Layout::OneLine),
            Some(formatted)
        );
    }

    // Specifying SETTINGS in both positions is a syntax error.
    assert_eq!(
        parse_code(
            "INSERT INTO t SETTINGS async_insert = 1 VALUES (1) SETTINGS wait_for_async_insert = 0"
        ),
        ErrorCode::SyntaxError
    );
}

#[test]
fn extract_from_syntax_and_fallback() {
    use crate::{Layout, format_statement};

    // SQL-standard `EXTRACT(<field> FROM <expr>)` desugars to `date_part('<field>', <expr>)`.
    for (sql, expected_field) in [
        ("EXTRACT(YEAR FROM dt)", "year"),
        ("EXTRACT(EPOCH FROM dt)", "epoch"),
        ("extract(Month FROM dt)", "month"),
        ("EXTRACT(TIMEZONE_HOUR FROM dt)", "timezone_hour"),
    ] {
        let expr = parse_expr_str(sql).unwrap();
        match &expr {
            Expr::Function {
                name,
                params,
                distinct,
                args: FunctionArgs::List(args),
                order_by,
                within_group,
                null_treatment,
                filter,
                over,
            } => {
                assert_eq!(name, "date_part");
                assert!(params.is_empty());
                assert!(!*distinct);
                assert!(order_by.is_empty());
                assert!(!*within_group);
                assert!(null_treatment.is_none());
                assert!(filter.is_none());
                assert!(over.is_none());
                assert_eq!(args.len(), 2);
                assert_eq!(args[0], Expr::Literal(Literal::Text(expected_field.into())));
                assert_eq!(
                    args[1],
                    Expr::Column {
                        schema: None,
                        table: None,
                        name: "dt".into(),
                    }
                );
            }
            other => panic!("expected Function for `{sql}`, got {other:?}"),
        }
    }

    // Comma form `extract('month', dt)` parses as a normal function call.
    let comma_expr = parse_expr_str("extract('month', dt)").unwrap();
    assert!(matches!(
        comma_expr,
        Expr::Function {
            ref name,
            args: FunctionArgs::List(ref args),
            ..
        } if name == "extract" && args.len() == 2
    ));

    // Bare `extract` remains a valid column identifier (not a reserved keyword).
    let Statement::Select(sel) = one("SELECT extract FROM t") else {
        panic!("expected Select");
    };
    let SelectBody::Select(SelectCore::Query { columns, .. }) = &sel.body else {
        panic!("expected Query");
    };
    assert!(matches!(
        &columns[0],
        ResultColumn::Expr {
            expr: Expr::Column {
                schema: None,
                table: None,
                name,
            },
            alias: None,
        } if name == "extract"
    ));

    // Canonical formatting round-trip of `EXTRACT(YEAR FROM dt)`.
    let stmt = one("SELECT EXTRACT(YEAR FROM dt) FROM t");
    let formatted = format_statement(&stmt, Layout::OneLine).unwrap();
    assert_eq!(formatted, "SELECT date_part('year', dt) FROM t");
    let reparsed = one(&formatted);
    assert_eq!(
        format_statement(&reparsed, Layout::OneLine),
        Some(formatted)
    );
}

#[test]
fn table_function_column_aliases_parse_and_round_trip() {
    use crate::{Layout, format_statement};

    let Statement::Select(sel) = one("SELECT u.val FROM unnest([1, 2]) AS u(val)") else {
        panic!("expected Select");
    };
    let SelectBody::Select(SelectCore::Query {
        from:
            Some(JoinTree::Table(TableOrSubquery::TableFunction {
                name,
                alias,
                column_aliases,
                lateral,
                ..
            })),
        ..
    }) = &sel.body
    else {
        panic!("expected TableFunction in FROM");
    };
    assert_eq!(name.name, "unnest");
    assert_eq!(alias.as_deref(), Some("u"));
    assert_eq!(column_aliases, &vec!["val".to_owned()]);
    assert!(!lateral);

    // Canonical formatting round-trip for non-lateral and LATERAL table functions with column aliases.
    for (input, expected) in [
        (
            "SELECT u.val FROM unnest([1, 2]) AS u(val)",
            "SELECT u.val FROM unnest([1, 2]) AS u(val)",
        ),
        (
            "SELECT u.a, u.b FROM t, LATERAL unnest([1, 2]) AS u(a, b)",
            "SELECT u.a, u.b FROM t, LATERAL unnest([1, 2]) AS u(a, b)",
        ),
        (
            "SELECT u.val FROM unnest([1, 2]) u(val)",
            "SELECT u.val FROM unnest([1, 2]) AS u(val)",
        ),
    ] {
        let stmt = one(input);
        let formatted = format_statement(&stmt, Layout::OneLine).unwrap();
        assert_eq!(formatted, expected);
        let reparsed = one(&formatted);
        assert_eq!(
            format_statement(&reparsed, Layout::OneLine),
            Some(formatted)
        );
    }
}

#[test]
fn final_table_modifier_parses_and_round_trips() {
    use crate::{Layout, format_statement};

    // Canonical formatting and round-tripping across all valid orders of FINAL, alias, and SAMPLE.
    for (input, expected) in [
        ("SELECT * FROM t FINAL", "SELECT * FROM t FINAL"),
        ("SELECT * FROM db.t FINAL", "SELECT * FROM db.t FINAL"),
        ("SELECT * FROM t FINAL AS a", "SELECT * FROM t FINAL AS a"),
        ("SELECT * FROM t FINAL a", "SELECT * FROM t FINAL AS a"),
        ("SELECT * FROM t AS a FINAL", "SELECT * FROM t FINAL AS a"),
        ("SELECT * FROM t a FINAL", "SELECT * FROM t FINAL AS a"),
        (
            "SELECT * FROM t FINAL SAMPLE 0.1",
            "SELECT * FROM t FINAL SAMPLE 0.1",
        ),
        (
            "SELECT * FROM t SAMPLE 0.1 FINAL",
            "SELECT * FROM t FINAL SAMPLE 0.1",
        ),
        (
            "SELECT * FROM t FINAL AS a JOIN u FINAL AS b ON a.id = b.id",
            "SELECT * FROM t FINAL AS a INNER JOIN u FINAL AS b ON a.id = b.id",
        ),
        (
            "SELECT * FROM t AS final FINAL",
            "SELECT * FROM t FINAL AS final",
        ),
    ] {
        let stmt = one(input);
        let formatted = format_statement(&stmt, Layout::OneLine).unwrap();
        assert_eq!(formatted, expected, "{input}");
        let reparsed = one(&formatted);
        assert_eq!(
            format_statement(&reparsed, Layout::OneLine),
            Some(formatted),
            "{input}"
        );
    }

    // Verify AST fields directly for FINAL + alias + SAMPLE.
    let Statement::Select(sel) = one("SELECT * FROM db.t AS a SAMPLE 0.25 FINAL") else {
        panic!("expected Select");
    };
    let SelectBody::Select(SelectCore::Query {
        from:
            Some(JoinTree::Table(TableOrSubquery::Table {
                name,
                alias,
                sample,
                final_,
            })),
        ..
    }) = &sel.body
    else {
        panic!("expected Table in FROM");
    };
    assert_eq!(name.schema.as_deref(), Some("db"));
    assert_eq!(name.name, "t");
    assert_eq!(alias.as_deref(), Some("a"));
    assert!(sample.is_some());
    assert!(*final_);

    // Regression checks: `final` stays a non-reserved identifier in DDL, SELECT list, and aliases.
    let Statement::CreateTable(ct) = one("CREATE TABLE t (final Int64)") else {
        panic!("expected CreateTable");
    };
    let CreateTableBody::Columns { columns, .. } = &ct.body else {
        panic!("expected Columns body");
    };
    assert_eq!(columns[0].name, "final");

    let Statement::Select(sel) = one("SELECT final FROM t") else {
        panic!("expected Select");
    };
    let SelectBody::Select(SelectCore::Query { columns, .. }) = &sel.body else {
        panic!("expected Query");
    };
    assert!(matches!(
        &columns[0],
        ResultColumn::Expr {
            expr: Expr::Column {
                schema: None,
                table: None,
                name,
            },
            alias: None,
        } if name == "final"
    ));

    let Statement::Select(sel) = one("SELECT a final FROM t") else {
        panic!("expected Select");
    };
    let SelectBody::Select(SelectCore::Query { columns, .. }) = &sel.body else {
        panic!("expected Query");
    };
    assert!(matches!(
        &columns[0],
        ResultColumn::Expr {
            expr: Expr::Column { name, .. },
            alias: Some(al),
        } if name == "a" && al == "final"
    ));

    let Statement::Select(sel) = one("SELECT * FROM t AS final") else {
        panic!("expected Select");
    };
    let SelectBody::Select(SelectCore::Query {
        from: Some(JoinTree::Table(TableOrSubquery::Table { alias, final_, .. })),
        ..
    }) = &sel.body
    else {
        panic!("expected Table in FROM");
    };
    assert_eq!(alias.as_deref(), Some("final"));
    assert!(!*final_);

    // Duplicate FINAL or duplicate SAMPLE is a syntax error.
    for bad in [
        "SELECT * FROM t FINAL FINAL",
        "SELECT * FROM t FINAL SAMPLE 0.1 FINAL",
        "SELECT * FROM t SAMPLE 0.1 SAMPLE 0.2",
        "SELECT * FROM t SAMPLE 0.1 FINAL SAMPLE 0.2",
    ] {
        let err = parse_one(bad).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::SyntaxError, "{bad}: {err}");
    }
}

#[test]
fn system_rolling_upgrade_and_drain_parse_and_round_trip() {
    use crate::{Layout, format_statement};

    assert_eq!(
        one("SYSTEM UPGRADE CLUSTER FINALIZE"),
        Statement::System {
            action: SystemAction::UpgradeClusterFinalize { target: None },
            table: None,
        }
    );
    assert_eq!(
        one("SYSTEM UPGRADE CLUSTER FINALIZE TO '0.50'"),
        Statement::System {
            action: SystemAction::UpgradeClusterFinalize {
                target: Some("0.50".to_string()),
            },
            table: None,
        }
    );
    assert_eq!(
        one("SYSTEM DRAIN"),
        Statement::System {
            action: SystemAction::Drain,
            table: None,
        }
    );

    for (input, expected) in [
        (
            "system upgrade cluster finalize",
            "SYSTEM UPGRADE CLUSTER FINALIZE",
        ),
        (
            "system upgrade cluster finalize to '0.50'",
            "SYSTEM UPGRADE CLUSTER FINALIZE TO '0.50'",
        ),
        ("system drain", "SYSTEM DRAIN"),
    ] {
        let stmt = one(input);
        let formatted = format_statement(&stmt, Layout::OneLine).unwrap();
        assert_eq!(formatted, expected, "{input}");
        assert_eq!(one(&formatted), stmt, "{input}");
    }

    for bad in [
        "SYSTEM UPGRADE",
        "SYSTEM UPGRADE CLUSTER",
        "SYSTEM UPGRADE CLUSTER FINALIZE TO",
        "SYSTEM UPGRADE CLUSTER FINALIZE TO 50",
        "SYSTEM DRAIN NOW",
    ] {
        let err = parse_one(bad).unwrap_err();
        assert!(
            matches!(
                err.error_code(),
                ErrorCode::SyntaxError | ErrorCode::IncompleteInput
            ),
            "{bad}: {err}"
        );
    }
}
