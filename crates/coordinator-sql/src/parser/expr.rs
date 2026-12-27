/*!
 * Pratt expression parser with native postfix casts, subscripts, subcolumns, and
 * window specifications. Binding resolves function names and argument types.
 */

use crate::ast_expr::{
    BinaryOp, ElementStep, Expr, FrameBound, FrameExclude, FrameUnits, FunctionArgs, InRhs,
    LikeKind, Literal, NullTreatment, NumberLiteral, NumberValue, OverClause, QueryParam, UnaryOp,
    WindowFrame, WindowSpec,
};
use crate::ast_select::OrderingTerm;
use crate::keyword::Keyword;
use crate::parser::{MAX_EXPR_DEPTH, MAX_PARSE_DEPTH, Parser};
use crate::token::{ParamToken, TokenKind};
use coordinator_types::{IntervalKind, Result};

/** Binding power of `->`, below every binary operator and right-associative. */
const PREC_LAMBDA: u8 = 5;
/** Binding power of `OR`, the loosest binary operator. */
const PREC_OR: u8 = 10;
/** Binding power of `AND`. */
const PREC_AND: u8 = 20;
/**
 * Operand power of prefix `NOT`: its operand absorbs every tighter operator, so
 * `NOT a = b` is `NOT (a = b)` while `NOT a AND b` is `(NOT a) AND b`.
 */
const PREC_NOT: u8 = 30;
/**
 * Equality, NULL predicates, DISTINCT comparisons, IN, LIKE, REGEXP and BETWEEN.
 */
const PREC_EQ: u8 = 40;
/** `< <= > >=`. */
const PREC_CMP: u8 = 50;
/** Bitwise OR `|`. */
const PREC_BIT_OR: u8 = 54;
/** Bitwise AND `&`. */
const PREC_BIT_AND: u8 = 58;
/** Bitwise shifts `<< >>`. */
const PREC_BIT_SHIFT: u8 = 62;
/** Binary `+ -`. */
const PREC_ADD: u8 = 70;
/** `* / // %`. */
const PREC_MUL: u8 = 80;
/** Exponentiation `^` and `**` (right-associative). */
const PREC_POW: u8 = 85;
/** String concatenation with `||`. */
const PREC_CONCAT: u8 = 90;
/** Operand power of prefix `+ -`, the tightest level. */
const PREC_UNARY: u8 = 110;

/** Build an [`Expr::Binary`] node. */
fn binop(op: BinaryOp, left: Expr, right: Expr) -> Expr {
    Expr::Binary {
        op,
        left: Box::new(left),
        right: Box::new(right),
    }
}

/** Build an [`Expr::Unary`] node. */
fn unary(op: UnaryOp, expr: Expr) -> Expr {
    Expr::Unary {
        op,
        expr: Box::new(expr),
    }
}

impl<'a> Parser<'a> {
    /**
     * Parse a full expression.
     *
     * # Errors
     *
     * Returns `SYNTAX_ERROR` (or `INCOMPLETE_INPUT`) when no expression starts here or an
     * operand or operator tail is malformed, and `SQL_LIMIT_EXCEEDED` when a nesting or
     * fold limit is exceeded.
     */
    pub(crate) fn parse_expr(&mut self) -> Result<Expr> {
        self.parse_expr_bp(0)
    }

    /**
     * Precedence-climbing core: parse an expression whose operators all bind
     * tighter than `min_bp`. This is the expression-recursion head, so it guards
     * nesting depth (see `MAX_PARSE_DEPTH`) before descending.
     *
     * # Errors
     *
     * Returns `SQL_LIMIT_EXCEEDED` when the nesting limit is hit or more than 1000
     * operators fold at one level, and `SYNTAX_ERROR` (or `INCOMPLETE_INPUT`) when the
     * expression is malformed.
     */
    fn parse_expr_bp(&mut self, min_bp: u8) -> Result<Expr> {
        self.enter()?;
        let r = self.parse_expr_bp_inner(min_bp);
        self.leave();
        r
    }

    /**
     * The body of [`Parser::parse_expr_bp`], run inside its depth guard: a prefix
     * expression, then every infix/postfix operator binding tighter than `min_bp`.
     *
     * # Errors
     *
     * Returns a parse error when an operand is malformed, and `SQL_LIMIT_EXCEEDED`
     * (`expression tree is too large`) when one level folds more than 1000 operators.
     */
    fn parse_expr_bp_inner(&mut self, min_bp: u8) -> Result<Expr> {
        let mut lhs = self.parse_prefix()?;
        // Each iteration folds one left-associative operator onto `lhs`, growing a
        // loop-built left-nested chain that the parse-recursion depth guard never
        // sees (its enter/leave is balanced by the RHS parse). Bound flat chains
        // before they create trees too tall for downstream recursive consumers.
        let mut folds: u32 = 0;
        while let Some(lbp) = self.peek_infix_bp() {
            if lbp <= min_bp {
                break;
            }
            folds += 1;
            self.enforce_max(folds, MAX_EXPR_DEPTH, "expression tree is too large")?;
            lhs = self.parse_infix(lhs, lbp)?;
        }
        Ok(lhs)
    }

    /**
     * A prefix operator (`~ + - NOT`) applied to its operand, or an atom.
     *
     * # Errors
     *
     * Returns a parse error when the operand or atom is
     * malformed.
     */
    fn parse_prefix(&mut self) -> Result<Expr> {
        match self.kind() {
            TokenKind::Minus => {
                let start = self.bump();
                // A `-` right before a number is part of the literal (the engine):
                // `-1` is the literal -1, typed `Int8`, while `-(1)` negates the `UInt8`
                // literal 1. The postfix operators then apply to the whole literal, so
                // `-1::String` casts the text `-1`.
                if let Some(number) = self.take_number(true) {
                    return self.parse_postfix(Expr::Literal(Literal::Number(number)), start);
                }
                Ok(unary(UnaryOp::Negative, self.parse_expr_bp(PREC_UNARY)?))
            }
            TokenKind::Plus => {
                self.bump();
                Ok(unary(UnaryOp::Positive, self.parse_expr_bp(PREC_UNARY)?))
            }
            TokenKind::Tilde => {
                self.bump();
                Ok(unary(UnaryOp::BitNot, self.parse_expr_bp(PREC_UNARY)?))
            }
            TokenKind::Keyword(Keyword::Not) => {
                self.bump();
                Ok(unary(UnaryOp::Not, self.parse_expr_bp(PREC_NOT)?))
            }
            _ => self.parse_atom(),
        }
    }

    /**
     * The binding power of the current token *if* it acts as an infix/postfix
     * operator, else `None`.
     */
    fn peek_infix_bp(&self) -> Option<u8> {
        match self.kind() {
            TokenKind::Arrow => Some(PREC_LAMBDA),
            TokenKind::Concat => Some(PREC_CONCAT),
            TokenKind::DoubleStar | TokenKind::Caret => Some(PREC_POW),
            TokenKind::Star | TokenKind::Slash | TokenKind::DoubleSlash | TokenKind::Percent => {
                Some(PREC_MUL)
            }
            TokenKind::Plus | TokenKind::Minus => Some(PREC_ADD),
            TokenKind::Shl | TokenKind::Shr => Some(PREC_BIT_SHIFT),
            TokenKind::Amp => Some(PREC_BIT_AND),
            TokenKind::Pipe => Some(PREC_BIT_OR),
            TokenKind::Lt | TokenKind::LtEq | TokenKind::Gt | TokenKind::GtEq => Some(PREC_CMP),
            TokenKind::Eq | TokenKind::Ne | TokenKind::NullSafeEq => Some(PREC_EQ),
            TokenKind::Keyword(k) => match k {
                // At the outermost level of a column `DEFAULT`, `COLLATE` and `NOT NULL`
                // are the column's, so they end the expression.
                Keyword::Collate | Keyword::Not if self.at_column_default_end(*k) => None,
                // `COLLATE 'de'` is the locale of an `ORDER BY` term, which comes after
                // the term's expression, not an operator of it.
                Keyword::Collate if matches!(self.kind_at(1), TokenKind::Str(_)) => None,
                Keyword::Or => Some(PREC_OR),
                Keyword::And => Some(PREC_AND),
                Keyword::Collate => None,
                Keyword::Is
                | Keyword::In
                | Keyword::Like
                | Keyword::Glob
                | Keyword::Match
                | Keyword::Regexp
                | Keyword::Between
                | Keyword::Not => Some(PREC_EQ),
                _ => None,
            },
            _ => None,
        }
    }

    /**
     * Whether the keyword `k` at the cursor ends the unparenthesized column `DEFAULT`
     * expression being read: a `COLLATE` or a `NOT NULL` at its outermost level, which
     * are the column's collation and modifier (see `Parser::column_default`).
     */
    fn at_column_default_end(&self, k: Keyword) -> bool {
        self.column_default == Some(self.nesting)
            && (k == Keyword::Collate || self.kw_at(1) == Some(Keyword::Null))
    }

    /**
     * Consume the current infix/postfix operator and fold it with `lhs`. `lbp` is the
     * operator's binding power from `peek_infix_bp`; plain binary operators parse
     * their right operand at it, so equal-precedence operators associate left.
     *
     * # Errors
     *
     * Returns a parse error when the right operand or
     * the operator's tail (`IS ...`, `NOT ...`, `IN ...`, `BETWEEN ...`) is malformed.
     */
    fn parse_infix(&mut self, lhs: Expr, lbp: u8) -> Result<Expr> {
        if self.check(&TokenKind::Arrow) {
            let parameters = match &lhs {
                Expr::Column {
                    schema: None,
                    table: None,
                    name,
                } => vec![name.clone()],
                Expr::Parenthesized(items) => items
                    .iter()
                    .map(|item| match item {
                        Expr::Column {
                            schema: None,
                            table: None,
                            name,
                        } => Ok(name.clone()),
                        _ => self.error("lambda parameters must be identifiers"),
                    })
                    .collect::<Result<Vec<_>>>()?,
                _ => return self.error("lambda parameters must be identifiers"),
            };
            for (i, parameter) in parameters.iter().enumerate() {
                if parameters[..i].contains(parameter) {
                    return self.error("duplicate lambda parameter");
                }
            }
            self.bump();
            let body = self.parse_expr_bp(lbp - 1)?;
            return Ok(Expr::Lambda {
                parameters,
                body: Box::new(body),
            });
        }
        if let Some(kw) = self.kw() {
            match kw {
                Keyword::Collate => {
                    return self.error("COLLATE requires a locale string in ORDER BY");
                }
                Keyword::Is => return self.parse_is(lhs),
                Keyword::Not => return self.parse_not_infix(lhs),
                Keyword::In => return self.parse_in(lhs, false),
                Keyword::Like => return self.parse_like(lhs, false, LikeKind::Like),
                Keyword::Glob => return self.error("GLOB is not supported"),
                Keyword::Regexp => return self.parse_like(lhs, false, LikeKind::Regexp),
                Keyword::Match => return self.error("MATCH operator is not supported"),
                Keyword::Between => return self.parse_between(lhs, false),
                Keyword::And => {
                    self.bump();
                    let rhs = self.parse_expr_bp(lbp)?;
                    return Ok(binop(BinaryOp::And, lhs, rhs));
                }
                Keyword::Or => {
                    self.bump();
                    let rhs = self.parse_expr_bp(lbp)?;
                    return Ok(binop(BinaryOp::Or, lhs, rhs));
                }
                _ => {}
            }
        }
        let op = match self.kind() {
            TokenKind::Concat => BinaryOp::Concat,
            TokenKind::Star => BinaryOp::Mul,
            TokenKind::Slash => BinaryOp::Div,
            TokenKind::DoubleSlash => BinaryOp::IntDiv,
            TokenKind::Percent => BinaryOp::Mod,
            TokenKind::DoubleStar | TokenKind::Caret => BinaryOp::Pow,
            TokenKind::Plus => BinaryOp::Add,
            TokenKind::Minus => BinaryOp::Sub,
            TokenKind::Shl => BinaryOp::Shl,
            TokenKind::Shr => BinaryOp::Shr,
            TokenKind::Amp => BinaryOp::BitAnd,
            TokenKind::Pipe => BinaryOp::BitOr,
            TokenKind::Lt => BinaryOp::Lt,
            TokenKind::LtEq => BinaryOp::Le,
            TokenKind::Gt => BinaryOp::Gt,
            TokenKind::GtEq => BinaryOp::Ge,
            TokenKind::Eq => BinaryOp::Eq,
            TokenKind::Ne => BinaryOp::Ne,
            TokenKind::NullSafeEq => BinaryOp::Is,
            _ => return self.error("expected a binary operator"),
        };
        self.bump();
        let rhs_bp = if op == BinaryOp::Pow { lbp - 1 } else { lbp };
        let rhs = self.parse_expr_bp(rhs_bp)?;
        Ok(binop(op, lhs, rhs))
    }

    /**
     * NULL/Boolean tests and native `IS [NOT] DISTINCT FROM` comparisons. The latter
     * fold to [`BinaryOp::Is`] (not distinct) or [`BinaryOp::IsNot`] (distinct).
     *
     * # Errors
     *
     * Returns a parse error when `DISTINCT` is not
     * followed by `FROM` or the right operand is malformed.
     */
    fn parse_is(&mut self, lhs: Expr) -> Result<Expr> {
        self.expect_kw(Keyword::Is)?;
        let negated = self.eat_kw(Keyword::Not);
        if self.eat_kw(Keyword::Distinct) {
            self.expect_kw(Keyword::From)?;
            let rhs = self.parse_expr_bp(PREC_EQ)?;
            return Ok(binop(
                if negated {
                    BinaryOp::Is
                } else {
                    BinaryOp::IsNot
                },
                lhs,
                rhs,
            ));
        }
        if self.eat_kw(Keyword::Null) {
            return Ok(if negated {
                Expr::NotNull(Box::new(lhs))
            } else {
                Expr::IsNull(Box::new(lhs))
            });
        }
        if self.at_ident_eq("true") || self.at_ident_eq("false") {
            let rhs = self.parse_expr_bp(PREC_EQ)?;
            return Ok(binop(
                if negated {
                    BinaryOp::IsNot
                } else {
                    BinaryOp::Is
                },
                lhs,
                rhs,
            ));
        }
        self.error("expected NULL, TRUE, FALSE or DISTINCT FROM after IS")
    }

    /**
     * The infix `NOT IN`, `NOT LIKE` and `NOT BETWEEN` forms.
     *
     * # Errors
     *
     * Returns a parse error when `NOT` is followed by
     * an unsupported operator, or the expression is malformed.
     */
    fn parse_not_infix(&mut self, lhs: Expr) -> Result<Expr> {
        self.expect_kw(Keyword::Not)?;
        match self.kw() {
            Some(Keyword::In) => self.parse_in(lhs, true),
            Some(Keyword::Like) => self.parse_like(lhs, true, LikeKind::Like),
            Some(Keyword::Glob) | Some(Keyword::Regexp) | Some(Keyword::Match) => {
                self.error("unsupported NOT operator")
            }
            Some(Keyword::Between) => self.parse_between(lhs, true),
            _ => self.error("expected NULL, IN, LIKE, GLOB, MATCH, REGEXP or BETWEEN after NOT"),
        }
    }

    /**
     * A LIKE or REGEXP expression, with the operator keyword at the cursor and
     * `kind` selecting its matcher.
     *
     * # Errors
     *
     * Returns a parse error when the pattern or the
     * escape expression is malformed.
     */
    fn parse_like(&mut self, lhs: Expr, negated: bool, kind: LikeKind) -> Result<Expr> {
        self.bump(); // the pattern-match keyword
        let rhs = self.parse_expr_bp(PREC_EQ)?;
        let escape = if self.eat_kw(Keyword::Escape) {
            Some(Box::new(self.parse_expr_bp(PREC_EQ)?))
        } else {
            None
        };
        Ok(Expr::Like {
            negated,
            kind,
            lhs: Box::new(lhs),
            rhs: Box::new(rhs),
            escape,
        })
    }

    /**
     * `expr [NOT] BETWEEN low AND high`. `low`/`high` parse at the operator's own
     * precedence, so the `AND` between them is not absorbed into `low` and a trailing
     * boolean `AND` is left for the outer expression.
     *
     * # Errors
     *
     * Returns a parse error when the `AND` is missing
     * or a bound is malformed.
     */
    fn parse_between(&mut self, lhs: Expr, negated: bool) -> Result<Expr> {
        self.expect_kw(Keyword::Between)?;
        let low = self.parse_expr_bp(PREC_EQ)?;
        self.expect_kw(Keyword::And)?;
        let high = self.parse_expr_bp(PREC_EQ)?;
        Ok(Expr::Between {
            negated,
            expr: Box::new(lhs),
            low: Box::new(low),
            high: Box::new(high),
        })
    }

    /**
     * `expr [NOT] IN (...)` — a list (possibly empty), a subquery, or a table /
     * table-function.
     *
     * # Errors
     *
     * Returns a parse error for a missing `)`, a bad
     * table name, or a malformed element, subquery, or argument.
     */
    fn parse_in(&mut self, lhs: Expr, negated: bool) -> Result<Expr> {
        self.expect_kw(Keyword::In)?;
        if self.eat(&TokenKind::LParen) {
            if self.eat(&TokenKind::RParen) {
                return Ok(Expr::In {
                    negated,
                    expr: Box::new(lhs),
                    rhs: InRhs::List(Vec::new()),
                });
            }
            if self.at_select_start() || self.at_query_operand(false) {
                let sel = self.parse_select()?;
                self.expect(&TokenKind::RParen, "')' after IN subquery")?;
                return Ok(Expr::In {
                    negated,
                    expr: Box::new(lhs),
                    rhs: InRhs::Select(Box::new(sel)),
                });
            }
            let mut list = vec![self.parse_expr()?];
            while self.eat(&TokenKind::Comma) {
                list.push(self.parse_expr()?);
            }
            self.expect(&TokenKind::RParen, "')' after IN list")?;
            return Ok(Expr::In {
                negated,
                expr: Box::new(lhs),
                rhs: InRhs::List(list),
            });
        }
        let name = self.parse_qualified_name()?;
        if self.check(&TokenKind::LParen) {
            if name.schema.is_some() {
                return self.error("A scalar function name cannot be database-qualified");
            }
            let call = self.parse_function_call(name.name)?;
            // The formatter spells an empty IN list as tuple(), the native empty set.
            // Preserve that AST shape when reading metadata back.
            if matches!(&call, Expr::Function { name, distinct: false, args: FunctionArgs::Empty, order_by, within_group: false, null_treatment: None, filter: None, over: None, params: _ } if name == "tuple" && order_by.is_empty())
            {
                return Ok(Expr::In {
                    negated,
                    expr: Box::new(lhs),
                    rhs: InRhs::List(Vec::new()),
                });
            }
            return Ok(Expr::In {
                negated,
                expr: Box::new(lhs),
                rhs: InRhs::List(vec![call]),
            });
        }
        Ok(Expr::In {
            negated,
            expr: Box::new(lhs),
            rhs: InRhs::Table {
                name,
                args: Vec::new(),
            },
        })
    }

    // --- atoms ---------------------------------------------------------------

    /**
     * A primary expression followed by its postfix operators (see
     * [`Parser::parse_postfix`]).
     *
     * # Errors
     *
     * Returns a parse error `expected an expression` when no expression starts here,
     * or when the primary or a postfix operator is malformed.
     */
    fn parse_atom(&mut self) -> Result<Expr> {
        let start = self.pos;
        let primary = self.parse_primary()?;
        self.parse_postfix(primary, start)
    }

    /**
     * A primary expression: a literal, a bind parameter, an array literal, a
     * parenthesized expression, tuple, or subquery, a name or function call, or a
     * keyword-led form.
     *
     * # Errors
     *
     * Returns a parse error `expected an expression` when no expression starts here, or
     * when the chosen form is malformed.
     */
    fn parse_primary(&mut self) -> Result<Expr> {
        match self.kind().clone() {
            TokenKind::Number(_) => {
                let number = self
                    .take_number(false)
                    .expect("the current token is a number");
                Ok(Expr::Literal(Literal::Number(number)))
            }
            TokenKind::Str(s) => {
                self.bump();
                Ok(Expr::Literal(Literal::Text(s)))
            }
            TokenKind::Blob(b) => {
                self.bump();
                Ok(Expr::Literal(Literal::Blob(b)))
            }
            TokenKind::Param(param) => {
                self.bump();
                let query_param = match param {
                    ParamToken::Anonymous => {
                        self.next_anon_param = self.next_anon_param.saturating_add(1);
                        QueryParam::Positional(self.next_anon_param)
                    }
                    ParamToken::Positional(index) => QueryParam::Positional(index),
                    ParamToken::Named(name) => QueryParam::Named {
                        name,
                        type_name: None,
                    },
                    ParamToken::TypedNamed { name, type_name } => QueryParam::Named {
                        name,
                        type_name: Some(type_name),
                    },
                };
                Ok(Expr::Param(query_param))
            }
            TokenKind::LParen => self.parse_paren_expr(),
            TokenKind::LBracket => self.parse_array(),
            TokenKind::Ident | TokenKind::QuotedIdent { .. } => self.parse_identifier_expr(),
            TokenKind::Keyword(kw) => self.parse_keyword_atom(kw),
            _ => self.error("expected an expression"),
        }
    }

    /**
     * The postfix operators after `expr`, which began at token `start`, applied left to
     * right: `[index]`, a step after a dot (`.name`, `.N`, `.:Type`, `.^name`), `.(e)`,
     * and `::type`. A dot followed by none of those (`t.*`) is left for the caller.
     *
     * `.(e)` is the engine's `tuple_element(expr, e)`, the element at the position or of
     * the name the constant `e` computes: `t.(1 + 1)`, `t.(concat('', 'y'))`.
     *
     * `::` on a literal (a number, or an array or tuple of literals) casts its source
     * text from `start`: `[1, 2]::Array(UInt8)` reads the text
     * `[1, 2]` as the type. A lone string or blob literal is cast as itself.
     *
     * # Errors
     *
     * Returns a parse error for a malformed index, a missing `]`, a malformed name after
     * `.:` or `.^`, an element position beyond `u64`, or a malformed type after `::`.
     */
    fn parse_postfix(&mut self, mut expr: Expr, start: usize) -> Result<Expr> {
        let mut folds = 0u32;
        loop {
            match self.kind() {
                TokenKind::LBracket => {
                    self.bump();
                    let index = self.parse_expr()?;
                    self.expect(&TokenKind::RBracket, "']' after the index")?;
                    expr = Expr::Subscript {
                        expr: Box::new(expr),
                        index: Box::new(index),
                    };
                }
                TokenKind::Dot if *self.kind_at(1) == TokenKind::LParen => {
                    self.bump();
                    self.bump();
                    let element = self.parse_expr()?;
                    self.expect(&TokenKind::RParen, "')' after the element")?;
                    expr = Expr::Function {
                        name: "tuple_element".to_string(),
                        params: vec![],
                        distinct: false,
                        args: FunctionArgs::List(vec![expr, element]),
                        order_by: Vec::new(),
                        within_group: false,
                        null_treatment: None,
                        filter: None,
                        over: None,
                    };
                }
                TokenKind::Dot => {
                    let Some(step) = self.parse_element_step()? else {
                        break;
                    };
                    expr = Expr::Element {
                        expr: Box::new(expr),
                        step,
                    };
                }
                TokenKind::DoubleColon => {
                    let operand = self.cast_operand(expr, start);
                    self.bump();
                    let type_name = self.parse_type_name()?;
                    expr = Expr::Cast {
                        expr: Box::new(operand),
                        type_name,
                    };
                }
                _ => break,
            }
            folds += 1;
            self.enforce_max(folds, MAX_EXPR_DEPTH, "expression tree is too large")?;
        }
        Ok(expr)
    }

    /**
     * The step after the [`TokenKind::Dot`] at the cursor, or `None`, consuming
     * nothing, when no step follows the dot.
     *
     * # Errors
     *
     * Returns a parse error when `.:` or `.^` is not followed by a name, or a position
     * does not fit `u64`.
     */
    fn parse_element_step(&mut self) -> Result<Option<ElementStep>> {
        let step = match self.kind_at(1) {
            TokenKind::Number(NumberValue::UInt64(n)) => ElementStep::Index(*n),
            TokenKind::Number(_) => {
                return self.error_at(self.pos + 1, "tuple element position out of range");
            }
            TokenKind::Colon => {
                self.pos += 2;
                return Ok(Some(ElementStep::Typed(self.parse_ident()?)));
            }
            TokenKind::Caret => {
                self.pos += 2;
                return Ok(Some(ElementStep::SubObject(self.parse_ident()?)));
            }
            TokenKind::Ident | TokenKind::QuotedIdent { .. } | TokenKind::Keyword(_) => {
                self.bump();
                return Ok(Some(ElementStep::Name(self.parse_dot_name()?)));
            }
            _ => return Ok(None),
        };
        self.pos += 2;
        Ok(Some(step))
    }

    /**
     * What `::` casts: the source text of `expr`, which spans the tokens from `start`
     * to the cursor, when `expr` is a literal of numbers and strings (`-1`, `1e3`,
     * `[1, 'a']`, `(1, 2)`), and `expr` itself otherwise. A lone string or blob token
     * is cast as its value, and a literal holding `NULL`, `TRUE`, or an expression is
     * cast as a value too.
     */
    fn cast_operand(&self, expr: Expr, start: usize) -> Expr {
        let one_string = start + 1 == self.pos
            && matches!(expr, Expr::Literal(Literal::Text(_) | Literal::Blob(_)));
        if one_string || !is_text_literal(&expr) {
            return expr;
        }
        let text = &self.src[self.tokens[start].start..self.tokens[self.pos - 1].end];
        Expr::Literal(Literal::Text(text.to_string()))
    }

    /**
     * The number token at the cursor as a literal, consumed; `None`, consuming
     * nothing, when the cursor is not on a number. `negative` folds in the `-` just
     * before the number.
     */
    pub(crate) fn take_number(&mut self, negative: bool) -> Option<NumberLiteral> {
        let TokenKind::Number(value) = *self.kind() else {
            return None;
        };
        let text = self.tokens[self.pos].text(self.src);
        let number = if negative {
            NumberLiteral {
                text: format!("-{text}"),
                value: value.negated(),
            }
        } else {
            NumberLiteral {
                text: text.to_string(),
                value,
            }
        };
        self.bump();
        Some(number)
    }

    /**
     * An expression that starts with keyword `kw` (the current token): `NULL`, a
     * `CURRENT_*` value, `CASE`, `CAST`, `EXISTS`, or a non-reserved keyword used
     * as a name.
     *
     * # Errors
     *
     * Returns a parse error for a reserved keyword that
     * starts no expression, or a malformed form.
     */
    fn parse_keyword_atom(&mut self, kw: Keyword) -> Result<Expr> {
        match kw {
            Keyword::Null if matches!(self.kind_at(1), TokenKind::LParen) => {
                self.parse_identifier_expr()
            }
            Keyword::Null => {
                self.bump();
                Ok(Expr::Literal(Literal::Null))
            }
            Keyword::CurrentDate => {
                self.bump();
                Ok(Expr::Literal(Literal::CurrentDate))
            }
            Keyword::CurrentTimestamp => {
                self.bump();
                Ok(Expr::Literal(Literal::CurrentTimestamp))
            }
            Keyword::Case => self.parse_case(),
            Keyword::Cast => self.parse_cast(),
            Keyword::Exists => {
                self.bump();
                self.expect(&TokenKind::LParen, "'(' after EXISTS")?;
                let sel = self.parse_select()?;
                self.expect(&TokenKind::RParen, "')' after EXISTS subquery")?;
                Ok(Expr::Exists {
                    negated: false,
                    select: Box::new(sel),
                })
            }
            Keyword::Values => self.parse_identifier_expr(),
            _ if kw.can_be_identifier() => self.parse_identifier_expr(),
            _ => self.error("expected an expression"),
        }
    }

    /**
     * A name in expression position: a column reference (possibly qualified), a
     * function call, the bare boolean literals `TRUE` / `FALSE`, or an `INTERVAL`.
     *
     * Only a dot followed by a name continues the column reference, up to three names;
     * any other step (`t.1`, `a.b.c.d`) is left to [`Parser::parse_postfix`].
     *
     * # Errors
     *
     * Returns a parse error when the current token is not an identifier, a call is
     * malformed, or an `INTERVAL` string is not `'n unit'` pairs.
     */
    fn parse_identifier_expr(&mut self) -> Result<Expr> {
        // The boolean literals are *unquoted* identifiers only (a quoted "true" is a
        // column name). The unquoted word is always the literal; quote a column with
        // that name to reference it.
        let was_unquoted = matches!(self.kind(), TokenKind::Ident);
        if was_unquoted
            && self.at_ident_eq("interval")
            && let Some(interval) = self.try_parse_interval()?
        {
            return Ok(interval);
        }
        let first = if matches!(self.kw(), Some(Keyword::Values | Keyword::Null)) {
            let name = self.tokens[self.pos].text(self.src).to_owned();
            self.bump();
            name
        } else {
            self.parse_ident()?
        };

        if self.check(&TokenKind::LParen) {
            return self.parse_function_call(first);
        }
        if self.at_dot_name() {
            self.bump();
            let second = self.parse_dot_name()?;
            if self.at_dot_name() {
                self.bump();
                let third = self.parse_dot_name()?;
                return Ok(Expr::Column {
                    schema: Some(first),
                    table: Some(second),
                    name: third,
                });
            }
            return Ok(Expr::Column {
                schema: None,
                table: Some(first),
                name: second,
            });
        }
        if was_unquoted {
            if first.eq_ignore_ascii_case("true") {
                self.mark_keyword(self.pos - 1);
                return Ok(Expr::Literal(Literal::True));
            }
            if first.eq_ignore_ascii_case("false") {
                self.mark_keyword(self.pos - 1);
                return Ok(Expr::Literal(Literal::False));
            }
        }
        Ok(Expr::Column {
            schema: None,
            table: None,
            name: first,
        })
    }

    /** Whether the cursor is on a `.` followed by a name, which may be any keyword. */
    fn at_dot_name(&self) -> bool {
        self.check(&TokenKind::Dot)
            && matches!(
                self.kind_at(1),
                TokenKind::Ident | TokenKind::QuotedIdent { .. } | TokenKind::Keyword(_)
            )
    }

    /**
     * `INTERVAL expr unit` or `INTERVAL 'n unit [n unit ...]'` at the unquoted word
     * `interval` under the cursor, or `None`, consuming nothing, when what follows is
     * neither: `interval` is then a name, as the engine reads `interval + 1`.
     *
     * The string form holds number and unit pairs, read with the SQL number rules
     * (`'-1 day'`, `'1.5 hours'`); one pair is one interval, and several are a tuple of
     * intervals.
     *
     * # Errors
     *
     * Returns a parse error only for a string after `INTERVAL`, with no unit after it,
     * that is not such pairs: `INTERVAL '1 fortnight'`.
     */
    fn try_parse_interval(&mut self) -> Result<Option<Expr>> {
        let cp = self.checkpoint();
        self.bump(); // INTERVAL
        let string_at = self.pos;
        let expr = match self.parse_expr() {
            Ok(expr) => expr,
            Err(_) => {
                self.restore(cp);
                return Ok(None);
            }
        };
        if let Some(unit) = self.interval_unit_at(self.pos) {
            self.bump();
            return Ok(Some(Expr::Interval {
                expr: Box::new(expr),
                unit,
            }));
        }
        match &expr {
            Expr::Literal(Literal::Text(text)) if string_at + 1 == self.pos => {
                self.parse_interval_text(text, string_at).map(Some)
            }
            _ => {
                self.restore(cp);
                Ok(None)
            }
        }
    }

    /**
     * The intervals of the text of an `INTERVAL '...'` string, whose token is at
     * `string_at`: one `[-]number unit` pair is an interval, several are a tuple.
     *
     * # Errors
     *
     * Returns a parse error at the string when the text is not such pairs.
     */
    fn parse_interval_text(&self, text: &str, string_at: usize) -> Result<Expr> {
        let malformed = || {
            self.error_at(
                string_at,
                "expected 'number unit' pairs in the INTERVAL string",
            )
        };
        let Ok(mut inner) = Parser::new(text) else {
            return malformed();
        };
        let mut parts = Vec::new();
        while !inner.at_eof() {
            let negative = inner.eat(&TokenKind::Minus);
            let Some(number) = inner.take_number(negative) else {
                return malformed();
            };
            let Some(unit) = inner.interval_unit_at(inner.pos) else {
                return malformed();
            };
            inner.bump();
            parts.push(Expr::Interval {
                expr: Box::new(Expr::Literal(Literal::Number(number))),
                unit,
            });
        }
        match parts.len() {
            0 => malformed(),
            1 => Ok(parts.pop().expect("one part")),
            _ => Ok(Expr::Parenthesized(parts)),
        }
    }

    /**
     * The interval unit the unquoted word at token `at` names, in any case: the
     * singular and plural names, `SQL_TSI_` names, and the short forms the engine
     * accepts (`NS`, `MS`, `S`/`SS`, `MI`/`N`, `H`/`HH`, `D`/`DD`, `WK`/`WW`,
     * `M`/`MM`, `Q`/`QQ`, `YY`/`YYYY`).
     */
    fn interval_unit_at(&self, at: usize) -> Option<IntervalKind> {
        let token = self.tokens.get(at)?;
        if token.kind != TokenKind::Ident {
            return None;
        }
        interval_unit(token.text(self.src))
    }

    /**
     * The rest of a call to function `name` (already consumed): `(*)`, `()`, or
     * `([DISTINCT|ALL] args)`, then optional `FILTER (WHERE ...)` and
     * `OVER ...`.
     *
     * # Errors
     *
     * Returns a parse error for a missing parenthesis or a
     * malformed argument, ordering, filter, or window.
     */
    fn parse_function_call(&mut self, mut name: String) -> Result<Expr> {
        // SQL-standard `EXTRACT(<field> FROM <expr>)` desugars to `date_part('<field>', <expr>)`.
        // Comma-form `extract('year', dt)` and bare column `extract` stay unaffected.
        if name.eq_ignore_ascii_case("extract") {
            let cp = self.checkpoint();
            if self.eat(&TokenKind::LParen)
                && matches!(self.kind(), TokenKind::Ident | TokenKind::Keyword(_))
                && self.kw_at(1) == Some(Keyword::From)
            {
                let field = self.tokens[self.pos].text(self.src).to_ascii_lowercase();
                self.bump(); // field
                self.bump(); // FROM
                let expr = self.parse_expr()?;
                self.expect(&TokenKind::RParen, "')' after EXTRACT(...)")?;
                return Ok(Expr::Function {
                    name: "date_part".to_owned(),
                    params: Vec::new(),
                    distinct: false,
                    args: FunctionArgs::List(vec![Expr::Literal(Literal::Text(field)), expr]),
                    order_by: Vec::new(),
                    within_group: false,
                    null_treatment: None,
                    filter: None,
                    over: None,
                });
            }
            self.restore(cp);
        }
        // TRIM spellings are normalized by the engine's SQL parser before function lookup.
        if ["trim", "trim_left", "trim_right"]
            .iter()
            .any(|trim| name.eq_ignore_ascii_case(trim))
        {
            name.make_ascii_lowercase();
        }
        let (mut distinct, args, mut order_by) = self.parse_function_arguments()?;
        let mut params = Vec::new();
        let args = if self.check(&TokenKind::LParen) {
            if distinct {
                return self.error("DISTINCT cannot open an aggregate parameter list");
            }
            if !order_by.is_empty() {
                return self.error("ORDER BY cannot appear inside an aggregate parameter list");
            }
            let FunctionArgs::List(items) = args else {
                return self.error("aggregate parameters must be literals");
            };
            params = items
                .into_iter()
                .map(|item| match item {
                    Expr::Literal(ref literal)
                        if matches!(
                            literal,
                            Literal::Number(_)
                                | Literal::Text(_)
                                | Literal::True
                                | Literal::False
                                | Literal::Null
                        ) =>
                    {
                        Ok(literal.clone())
                    }
                    _ => self
                        .error("aggregate parameters must be numbers, strings, booleans, or NULL"),
                })
                .collect::<Result<Vec<_>>>()?;
            let (inner_distinct, inner_args, inner_order) = self.parse_function_arguments()?;
            distinct = inner_distinct;
            order_by = inner_order;
            inner_args
        } else {
            args
        };

        let within_group =
            if self.check_kw(Keyword::Within) && self.kw_at(1) == Some(Keyword::Group) {
                self.bump(); // WITHIN
                self.bump(); // GROUP
                self.expect(&TokenKind::LParen, "'(' after WITHIN GROUP")?;
                self.expect_kw(Keyword::Order)?;
                self.expect_kw(Keyword::By)?;
                let terms = self.parse_ordering_terms()?;
                self.expect(&TokenKind::RParen, "')' after WITHIN GROUP (ORDER BY ...)")?;
                if !order_by.is_empty() {
                    return self.error(
                        "cannot specify both in-argument ORDER BY and WITHIN GROUP (ORDER BY ...)",
                    );
                }
                order_by = terms;
                true
            } else {
                false
            };

        let null_treatment =
            if self.check_kw(Keyword::Ignore) && self.kw_at(1) == Some(Keyword::Nulls) {
                self.bump();
                self.bump();
                Some(NullTreatment::IgnoreNulls)
            } else if self.check_kw(Keyword::Respect) && self.kw_at(1) == Some(Keyword::Nulls) {
                self.bump();
                self.bump();
                Some(NullTreatment::RespectNulls)
            } else {
                None
            };

        let filter = if self.eat_kw(Keyword::Filter) {
            self.expect(&TokenKind::LParen, "'(' after FILTER")?;
            self.expect_kw(Keyword::Where)?;
            let e = self.parse_expr()?;
            self.expect(&TokenKind::RParen, "')' after FILTER clause")?;
            Some(Box::new(e))
        } else {
            None
        };
        let over = if self.eat_kw(Keyword::Over) {
            Some(self.parse_over_clause()?)
        } else {
            None
        };
        Ok(Expr::Function {
            name,
            params,
            distinct,
            args,
            order_by,
            within_group,
            null_treatment,
            filter,
            over,
        })
    }

    /** Parse `(*)`, `()`, or `([DISTINCT|ALL] args [ORDER BY ...])` after a function name. */
    fn parse_function_arguments(&mut self) -> Result<(bool, FunctionArgs, Vec<OrderingTerm>)> {
        self.expect(&TokenKind::LParen, "'(' in function call")?;
        let (distinct, args, order_by) = if self.eat(&TokenKind::Star) {
            (false, FunctionArgs::Star, Vec::new())
        } else if self.check(&TokenKind::RParen) {
            (false, FunctionArgs::Empty, Vec::new())
        } else {
            let distinct = self.eat_kw(Keyword::Distinct);
            if !distinct {
                self.eat_kw(Keyword::All);
            }
            let mut list = vec![self.parse_expr()?];
            while self.eat(&TokenKind::Comma) {
                list.push(self.parse_expr()?);
            }
            let order_by = if self.eat_kw2(Keyword::Order, Keyword::By) {
                self.parse_ordering_terms()?
            } else {
                Vec::new()
            };
            (distinct, FunctionArgs::List(list), order_by)
        };
        self.expect(&TokenKind::RParen, "')' after function arguments")?;
        Ok((distinct, args, order_by))
    }

    /**
     * The operand of `OVER`: an inline `(window-defn)` or a window name.
     *
     * # Errors
     *
     * Returns a parse error when neither form parses.
     */
    fn parse_over_clause(&mut self) -> Result<OverClause> {
        if self.check(&TokenKind::LParen) {
            Ok(OverClause::Spec(self.parse_window_spec()?))
        } else {
            Ok(OverClause::WindowName(self.parse_ident()?))
        }
    }

    /**
     * `( [base-window] [PARTITION BY ...] [ORDER BY ...] [frame] )`.
     *
     * # Errors
     *
     * Returns a parse error for a missing parenthesis
     * or `BY`, or a malformed term or frame.
     */
    pub(crate) fn parse_window_spec(&mut self) -> Result<WindowSpec> {
        self.expect(&TokenKind::LParen, "'(' for window definition")?;
        // A leading base-window name, unless the next token starts a known clause.
        let base = if self.at_ident()
            && !matches!(
                self.kw(),
                Some(
                    Keyword::Partition
                        | Keyword::Order
                        | Keyword::Range
                        | Keyword::Rows
                        | Keyword::Groups
                )
            ) {
            Some(self.parse_ident()?)
        } else {
            None
        };
        let partition_by = if self.eat_kw(Keyword::Partition) {
            self.expect_kw(Keyword::By)?;
            let mut v = vec![self.parse_expr()?];
            while self.eat(&TokenKind::Comma) {
                v.push(self.parse_expr()?);
            }
            v
        } else {
            Vec::new()
        };
        let order_by = if self.eat_kw(Keyword::Order) {
            self.expect_kw(Keyword::By)?;
            self.parse_ordering_terms()?
        } else {
            Vec::new()
        };
        let frame = if matches!(
            self.kw(),
            Some(Keyword::Range | Keyword::Rows | Keyword::Groups)
        ) {
            Some(self.parse_window_frame()?)
        } else {
            None
        };
        self.expect(&TokenKind::RParen, "')' after window definition")?;
        Ok(WindowSpec {
            base,
            partition_by,
            order_by,
            frame,
        })
    }

    /**
     * `{RANGE|ROWS|GROUPS} {bound | BETWEEN bound AND bound}`.
     *
     * # Errors
     *
     * Returns a parse error for a missing unit or `AND`, or
     * a malformed bound or exclusion.
     */
    fn parse_window_frame(&mut self) -> Result<WindowFrame> {
        let units = if self.eat_kw(Keyword::Range) {
            FrameUnits::Range
        } else if self.eat_kw(Keyword::Rows) {
            FrameUnits::Rows
        } else if self.eat_kw(Keyword::Groups) {
            FrameUnits::Groups
        } else {
            return self.error("expected RANGE, ROWS or GROUPS in window frame");
        };
        let (start, end) = if self.eat_kw(Keyword::Between) {
            let s = self.parse_frame_bound()?;
            self.expect_kw(Keyword::And)?;
            let e = self.parse_frame_bound()?;
            (s, Some(e))
        } else {
            (self.parse_frame_bound()?, None)
        };
        let exclude = if self.eat_kw(Keyword::Exclude) {
            if self.eat_kw(Keyword::Current) {
                self.expect_kw(Keyword::Row)?;
                Some(FrameExclude::CurrentRow)
            } else if self.eat_kw(Keyword::Group) {
                Some(FrameExclude::Group)
            } else if self.eat_kw(Keyword::Ties) {
                Some(FrameExclude::Ties)
            } else if self.eat_kw(Keyword::No) {
                self.expect_kw(Keyword::Others)?;
                Some(FrameExclude::NoOthers)
            } else {
                return self.error("expected CURRENT ROW, GROUP, TIES, or NO OTHERS after EXCLUDE");
            }
        } else {
            None
        };
        Ok(WindowFrame {
            units,
            start,
            end,
            exclude,
        })
    }

    /**
     * One frame bound: `UNBOUNDED {PRECEDING|FOLLOWING}`, `CURRENT ROW`, or
     * `expr {PRECEDING|FOLLOWING}`.
     *
     * # Errors
     *
     * Returns a parse error when the bound is incomplete or
     * malformed.
     */
    fn parse_frame_bound(&mut self) -> Result<FrameBound> {
        if self.eat_kw(Keyword::Unbounded) {
            if self.eat_kw(Keyword::Preceding) {
                return Ok(FrameBound::UnboundedPreceding);
            }
            if self.eat_kw(Keyword::Following) {
                return Ok(FrameBound::UnboundedFollowing);
            }
            return self.error("expected PRECEDING or FOLLOWING after UNBOUNDED");
        }
        if self.eat_kw(Keyword::Current) {
            self.expect_kw(Keyword::Row)?;
            return Ok(FrameBound::CurrentRow);
        }
        let e = self.parse_expr()?;
        if self.eat_kw(Keyword::Preceding) {
            return Ok(FrameBound::Preceding(Box::new(e)));
        }
        if self.eat_kw(Keyword::Following) {
            return Ok(FrameBound::Following(Box::new(e)));
        }
        self.error("expected PRECEDING or FOLLOWING in window frame bound")
    }

    /**
     * `CASE [operand] WHEN ... THEN ... [ELSE ...] END`.
     *
     * # Errors
     *
     * Returns a parse error when there is no `WHEN` branch,
     * a `THEN` or `END` is missing, or an operand is malformed.
     */
    fn parse_case(&mut self) -> Result<Expr> {
        self.expect_kw(Keyword::Case)?;
        let operand = if !self.check_kw(Keyword::When) {
            Some(Box::new(self.parse_expr()?))
        } else {
            None
        };
        let mut whens = Vec::new();
        while self.eat_kw(Keyword::When) {
            let cond = self.parse_expr()?;
            self.expect_kw(Keyword::Then)?;
            let res = self.parse_expr()?;
            whens.push((cond, res));
        }
        if whens.is_empty() {
            return self.error("CASE requires at least one WHEN branch");
        }
        let else_expr = if self.eat_kw(Keyword::Else) {
            Some(Box::new(self.parse_expr()?))
        } else {
            None
        };
        self.expect_kw(Keyword::End)?;
        Ok(Expr::Case {
            operand,
            whens,
            else_expr,
        })
    }

    /**
     * `CAST(expr AS type-name)`, or the engine's `CAST(expr, type)`, whose type is the
     * text of the constant `String` `type`. A string literal there is the type name
     * itself; any other expression (`concat('UInt', '8')`) is the call `CAST(expr, type)`,
     * which the binder converts once it has computed the name.
     *
     * # Errors
     *
     * Returns a parse error for a missing parenthesis, neither `AS` nor `,` after the
     * expression, a bad expression, or a bad type name.
     */
    fn parse_cast(&mut self) -> Result<Expr> {
        self.expect_kw(Keyword::Cast)?;
        self.expect(&TokenKind::LParen, "'(' after CAST")?;
        let e = self.parse_expr()?;
        let type_name = if self.eat_kw(Keyword::As) {
            self.parse_type_name()?
        } else if self.eat(&TokenKind::Comma) {
            if !(matches!(self.kind(), TokenKind::Str(_)) && *self.kind_at(1) == TokenKind::RParen)
            {
                let ty = self.parse_expr()?;
                self.expect(&TokenKind::RParen, "')' after CAST(...)")?;
                return Ok(Expr::Function {
                    name: "CAST".to_string(),
                    params: vec![],
                    distinct: false,
                    args: FunctionArgs::List(vec![e, ty]),
                    order_by: Vec::new(),
                    within_group: false,
                    null_treatment: None,
                    filter: None,
                    over: None,
                });
            }
            self.parse_string_literal()?
        } else {
            return self.error("expected AS or ',' in CAST");
        };
        self.expect(&TokenKind::RParen, "')' after CAST(...)")?;
        Ok(Expr::Cast {
            expr: Box::new(e),
            type_name,
        })
    }

    /**
     * `(subquery)`, a parenthesized expression, or a tuple: `(a, b, ...)`, `(a,)`, or
     * `()`. A single parenthesized expression without a trailing comma is returned as
     * itself, not wrapped; a trailing comma after the last element is allowed.
     *
     * # Errors
     *
     * Returns a parse error for a missing `)` or a malformed element or subquery.
     */
    fn parse_paren_expr(&mut self) -> Result<Expr> {
        self.expect(&TokenKind::LParen, "'('")?;
        if self.at_select_start() || self.at_query_operand(false) {
            let sel = self.parse_select()?;
            self.expect(&TokenKind::RParen, "')' after subquery")?;
            return Ok(Expr::Subquery(Box::new(sel)));
        }
        if self.eat(&TokenKind::RParen) {
            return Ok(Expr::Parenthesized(Vec::new()));
        }
        let mut list = vec![self.parse_expr()?];
        let mut tuple = false;
        while self.eat(&TokenKind::Comma) {
            tuple = true;
            if self.check(&TokenKind::RParen) {
                break;
            }
            list.push(self.parse_expr()?);
        }
        self.expect(&TokenKind::RParen, "')'")?;
        if tuple {
            Ok(Expr::Parenthesized(list))
        } else {
            Ok(list.pop().expect("one element"))
        }
    }

    /**
     * An array literal `[a, b, ...]`, possibly empty.
     *
     * # Errors
     *
     * Returns a parse error for a missing `]` or a malformed element.
     */
    fn parse_array(&mut self) -> Result<Expr> {
        self.expect(&TokenKind::LBracket, "'['")?;
        let mut list = Vec::new();
        if !self.eat(&TokenKind::RBracket) {
            loop {
                let expr = match self.kind() {
                    TokenKind::Number(_)
                        if matches!(self.kind_at(1), TokenKind::Comma | TokenKind::RBracket) =>
                    {
                        let number = self
                            .take_number(false)
                            .expect("the current token is a number");
                        Expr::Literal(Literal::Number(number))
                    }
                    TokenKind::Minus
                        if matches!(self.kind_at(1), TokenKind::Number(_))
                            && matches!(
                                self.kind_at(2),
                                TokenKind::Comma | TokenKind::RBracket
                            ) =>
                    {
                        self.bump();
                        let number = self.take_number(true).expect("the next token is a number");
                        Expr::Literal(Literal::Number(number))
                    }
                    _ => self.parse_expr()?,
                };
                list.push(expr);
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
            self.expect(&TokenKind::RBracket, "']' after the array elements")?;
        }
        Ok(Expr::Array(list))
    }

    // --- small shared helpers ------------------------------------------------

    /**
     * Consume a string-literal token, returning its decoded text.
     *
     * # Errors
     *
     * Returns a parse error when the current token is
     * not a string literal.
     */
    pub(crate) fn parse_string_literal(&mut self) -> Result<String> {
        match self.kind().clone() {
            TokenKind::Str(s) => {
                self.bump();
                Ok(s)
            }
            _ => self.error("expected a string literal"),
        }
    }

    /** Whether the current keyword begins a query (`SELECT` / `VALUES` / `WITH`). */
    pub(crate) fn at_select_start(&self) -> bool {
        matches!(
            self.kw(),
            Some(Keyword::Select | Keyword::Values | Keyword::With)
        )
    }

    /**
     * Whether the cursor, just inside a `(`, is on a parenthesized query that is the
     * first operand of a set operator: `((SELECT 1) UNION ALL (SELECT 2))`. Only that
     * operator tells such a query from an expression or a join whose first part is a
     * parenthesized subquery (`((SELECT 1) + 1)`, `((SELECT 1) AS a JOIN t)`).
     *
     * # Arguments
     *
     * * `or_close` - Also accept the query followed by the `)` that closes the outer
     *   parenthesis (`((SELECT 1))`), where a `FROM` source reads it as a query.
     */
    pub(crate) fn at_query_operand(&self, or_close: bool) -> bool {
        match self.paren_query_end(0) {
            Some(end) => {
                self.set_operator_at(end)
                    || (or_close && matches!(self.kind_at(end), TokenKind::RParen))
            }
            None => false,
        }
    }

    /**
     * The offset, from the cursor, just past the `)` that closes the `(` at offset `off`,
     * when that parenthesis holds a query: a `SELECT`, `VALUES`, or `WITH` right inside
     * it, or nested parentheses around one where each inner group is followed by a set
     * operator or the `)` of the group around it. `None` for any other token or group.
     *
     * A run of parentheses longer than the parse depth limit is no query here; parsing
     * it reports the limit.
     */
    pub(crate) fn paren_query_end(&self, off: usize) -> Option<usize> {
        let mut run = 0;
        while matches!(self.kind_at(off + run), TokenKind::LParen) {
            run += 1;
            if run > MAX_PARSE_DEPTH as usize {
                return None;
            }
        }
        if run == 0
            || !matches!(
                self.kw_at(off + run),
                Some(Keyword::Select | Keyword::Values | Keyword::With)
            )
        {
            return None;
        }
        // From the innermost group outwards: each one inside another must end where a
        // set operator or the outer group's `)` follows.
        let mut end = 0;
        for level in (0..run).rev() {
            end = self.paren_group_end(off + level)?;
            if level > 0
                && !(self.set_operator_at(end) || matches!(self.kind_at(end), TokenKind::RParen))
            {
                return None;
            }
        }
        Some(end)
    }

    /**
     * The offset just past the `)` matching the `(` at offset `off`, or `None` when the
     * input ends first.
     */
    fn paren_group_end(&self, off: usize) -> Option<usize> {
        let mut depth = 0usize;
        let mut i = off;
        loop {
            match self.kind_at(i) {
                TokenKind::LParen => depth += 1,
                TokenKind::RParen => {
                    depth -= 1;
                    if depth == 0 {
                        return Some(i + 1);
                    }
                }
                TokenKind::Eof => return None,
                _ => {}
            }
            i += 1;
        }
    }

    /** Whether the token at offset `off` is `UNION`, `EXCEPT`, or `INTERSECT`. */
    fn set_operator_at(&self, off: usize) -> bool {
        matches!(
            self.kw_at(off),
            Some(Keyword::Union | Keyword::Except | Keyword::Intersect)
        )
    }

    /**
     * A type name in a column definition, `CAST(... AS ...)`, or after `::`, read as
     * The engine reads it: one word, with the extra words only of the multi-word SQL
     * names (`DOUBLE PRECISION`, `CHAR VARYING`, `NATIONAL CHARACTER LARGE OBJECT`,
     * `INT UNSIGNED`, ...), then an optional parenthesized argument list (see
     * [`Parser::parse_type_arguments`]), and after the list of an integer name an
     * optional `SIGNED` or `UNSIGNED` (`INT(11) UNSIGNED`). A word is an identifier, a
     * non-reserved keyword, or `SET` in its written case, or a quoted word's decoded
     * text, and the words of a multi-word name are joined by single spaces. Reading one word is what
     * lets the next part of the statement follow: `x::Int32 y` is `x::Int32` named `y`,
     * and `a Int32 GENERATED ALWAYS AS (1)` is a column of type `Int32`.
     *
     * # Errors
     *
     * Returns a parse error when no type name follows or its argument list is
     * malformed.
     */
    pub(crate) fn parse_type_name(&mut self) -> Result<String> {
        if !self.at_type_word() {
            return self.error("expected a type name");
        }
        let mut name = if matches!(self.kind(), TokenKind::Keyword(Keyword::Set)) {
            let word = self.tokens[self.pos].text(self.src).to_string();
            self.bump();
            word
        } else {
            self.parse_ident()?
        };
        self.mark_keyword(self.pos - 1);
        let first = name.to_ascii_uppercase();
        let suffixes: &[&[&str]] = match first.as_str() {
            "NATIONAL" => &[
                &["CHARACTER", "LARGE", "OBJECT"],
                &["CHARACTER", "VARYING"],
                &["CHAR", "VARYING"],
                &["CHARACTER"],
                &["CHAR"],
            ],
            "BINARY" | "CHARACTER" | "CHAR" | "NCHAR" => &[&["LARGE", "OBJECT"], &["VARYING"]],
            "DOUBLE" => &[&["PRECISION"]],
            _ if is_integer_type_name(&first) => &[&["SIGNED"], &["UNSIGNED"]],
            _ => &[],
        };
        if let Some(words) = suffixes.iter().find(|words| {
            words.iter().enumerate().all(|(i, word)| {
                let token = &self.tokens[(self.pos + i).min(self.tokens.len() - 1)];
                token.kind == TokenKind::Ident && token.text(self.src).eq_ignore_ascii_case(word)
            })
        }) {
            for _ in 0..words.len() {
                name.push(' ');
                name.push_str(self.tokens[self.pos].text(self.src));
                self.mark_keyword(self.pos);
                self.bump();
            }
        } else if self.parse_type_arguments(&mut name)? && is_integer_type_name(&first) {
            self.parse_sign_modifier(&mut name);
        }
        Ok(name)
    }

    /**
     * Append the parenthesized argument list at the cursor, if there is one, to the
     * type name `name`, rebuilt from its tokens: `Decimal(10, 2)` gives
     * `Decimal(10,2)`, `Enum8('a' = 1)` gives `Enum8('a'=1)`, and
     * `Tuple(a Nullable(Int8), b String)` gives `Tuple(a Nullable(Int8),b String)`.
     * Comments and spacing are dropped, except one space between two adjacent words
     * or literals. A number is written as its value, in decimal, a `+` before it is
     * dropped, and a string or quoted name is quoted again, as `'...'` and `` `...` ``
     * with `\` doubled, so the type parser reads back the same text the SQL lexer
     * read.
     *
     * # Returns
     *
     * Whether there was an argument list.
     *
     * # Errors
     *
     * Returns a parse error when the list is not closed before the end of the
     * statement, or holds a token no type argument has (`*`, `;`, ...).
     */
    fn parse_type_arguments(&mut self, name: &mut String) -> Result<bool> {
        if !self.check(&TokenKind::LParen) {
            return Ok(false);
        }
        let mut depth = 0usize;
        // Whether the last token written ends a word or a literal, so that the next one
        // needs a space before it.
        let mut after_word = false;
        loop {
            let token = &self.tokens[self.pos];
            let word = match &token.kind {
                TokenKind::LParen => {
                    depth += 1;
                    name.push('(');
                    after_word = false;
                    None
                }
                TokenKind::RParen => {
                    depth -= 1;
                    name.push(')');
                    after_word = true;
                    if depth == 0 {
                        self.bump();
                        return Ok(true);
                    }
                    None
                }
                TokenKind::Comma | TokenKind::Eq | TokenKind::Dot | TokenKind::Minus => {
                    name.push_str(token.text(self.src));
                    after_word = false;
                    None
                }
                TokenKind::Plus if matches!(self.kind_at(1), TokenKind::Number(_)) => None,
                TokenKind::Number(NumberValue::UInt64(v)) => Some(v.to_string()),
                TokenKind::Number(NumberValue::Float64(v)) => Some(v.to_string()),
                TokenKind::Str(text) => Some(quote_type_text(text, '\'')),
                TokenKind::QuotedIdent { value, .. } => Some(quote_type_text(value, '`')),
                TokenKind::Ident | TokenKind::Keyword(_) => Some(token.text(self.src).to_string()),
                _ => return self.error("expected ')' in type name"),
            };
            if let Some(word) = word {
                if after_word {
                    name.push(' ');
                }
                name.push_str(&word);
                after_word = true;
            }
            self.bump();
        }
    }

    /** Append a `SIGNED` or `UNSIGNED` word at the cursor to `name`, consuming it. */
    fn parse_sign_modifier(&mut self, name: &mut String) {
        if self.at_ident_eq("signed") || self.at_ident_eq("unsigned") {
            name.push(' ');
            name.push_str(self.tokens[self.pos].text(self.src));
            self.bump();
        }
    }

    /**
     * A token that can be part of a type name: an identifier, a non-reserved keyword,
     * or `SET`, the one reserved word that is also a type name (the engine's alias of
     * `UInt64`). No column definition or type is followed by `SET`, so reading it as a
     * type takes nothing from the statements that use the keyword.
     */
    pub(crate) fn at_type_word(&self) -> bool {
        match self.kind() {
            TokenKind::Ident | TokenKind::QuotedIdent { .. } | TokenKind::Keyword(Keyword::Set) => {
                true
            }
            TokenKind::Keyword(kw) => kw.can_be_identifier(),
            _ => false,
        }
    }
}

/**
 * Whether `e` is a literal that `::` casts as source text: a number, a string, or a
 * blob, or an array or tuple of only those.
 */
fn is_text_literal(e: &Expr) -> bool {
    match e {
        Expr::Literal(Literal::Number(_) | Literal::Text(_) | Literal::Blob(_)) => true,
        Expr::Array(items) | Expr::Parenthesized(items) => items.iter().all(is_text_literal),
        _ => false,
    }
}

/**
 * `text` in `quote` quotes for a type name: the quote and `\` doubled, so that the
 * type parser, which reads the engine's backslash escapes, reads back `text` itself.
 */
fn quote_type_text(text: &str, quote: char) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push(quote);
    for c in text.chars() {
        if c == quote || c == '\\' {
            out.push(c);
        }
        out.push(c);
    }
    out.push(quote);
    out
}

/**
 * Whether `upper`, an upper-case type name, is an integer name that takes a
 * MySQL display width and `SIGNED` / `UNSIGNED`, as the engine lists them.
 */
fn is_integer_type_name(upper: &str) -> bool {
    matches!(
        upper,
        "INT8"
            | "INT16"
            | "INT32"
            | "INT64"
            | "INT128"
            | "INT256"
            | "UINT8"
            | "UINT16"
            | "UINT32"
            | "UINT64"
            | "UINT128"
            | "UINT256"
            | "TINYINT"
            | "SMALLINT"
            | "MEDIUMINT"
            | "INT"
            | "INTEGER"
            | "BIGINT"
            | "INT1"
    )
}

/**
 * The interval unit `word` names, in any case, as the engine accepts it after
 * `INTERVAL n`: the singular and plural names, the `SQL_TSI_` names, and the short
 * forms.
 */
pub(super) fn interval_unit(word: &str) -> Option<IntervalKind> {
    const UNITS: [(IntervalKind, &[&str]); 11] = [
        (
            IntervalKind::Nanosecond,
            &["NANOSECOND", "NANOSECONDS", "SQL_TSI_NANOSECOND", "NS"],
        ),
        (
            IntervalKind::Microsecond,
            &["MICROSECOND", "MICROSECONDS", "SQL_TSI_MICROSECOND"],
        ),
        (
            IntervalKind::Millisecond,
            &["MILLISECOND", "MILLISECONDS", "SQL_TSI_MILLISECOND", "MS"],
        ),
        (
            IntervalKind::Second,
            &["SECOND", "SECONDS", "SQL_TSI_SECOND", "SS", "S"],
        ),
        (
            IntervalKind::Minute,
            &["MINUTE", "MINUTES", "SQL_TSI_MINUTE", "MI", "N"],
        ),
        (
            IntervalKind::Hour,
            &["HOUR", "HOURS", "SQL_TSI_HOUR", "HH", "H"],
        ),
        (
            IntervalKind::Day,
            &["DAY", "DAYS", "SQL_TSI_DAY", "DD", "D"],
        ),
        (
            IntervalKind::Week,
            &["WEEK", "WEEKS", "SQL_TSI_WEEK", "WK", "WW"],
        ),
        (
            IntervalKind::Month,
            &["MONTH", "MONTHS", "SQL_TSI_MONTH", "MM", "M"],
        ),
        (
            IntervalKind::Quarter,
            &["QUARTER", "QUARTERS", "SQL_TSI_QUARTER", "QQ", "Q"],
        ),
        (
            IntervalKind::Year,
            &["YEAR", "YEARS", "SQL_TSI_YEAR", "YYYY", "YY"],
        ),
    ];
    UNITS
        .iter()
        .find(|(_, names)| names.iter().any(|n| n.eq_ignore_ascii_case(word)))
        .map(|(kind, _)| *kind)
}
