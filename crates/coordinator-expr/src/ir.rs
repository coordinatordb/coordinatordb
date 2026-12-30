/*!
 * The compiled expression IR: [`EvalExpr`] and its helper types.
 *
 * Every decision that depends on types is made when the binder builds the tree: a
 * column is a register index, an operator carries the kernel planned for its operand
 * types (a [`Dispatch`] over the `coordinator-types` kernel sources), a `CAST` carries
 * its [`Caster`], and a function call carries the kernel its function bound for its
 * argument types. A row therefore runs kernels and never looks at a type. The values
 * are [`Value`]s, which hold no type of their own: the binder keeps each expression's
 * [`DataType`](coordinator_types::DataType) beside the tree.
 *
 * `EvalExpr` derives `Clone` (cheap: `Box`/`Arc`/`Vec` clones) and `Debug`, but not
 * `PartialEq`: a kernel behind `dyn` is not comparable. [`same_expression`] compares the
 * planned expression structure explicitly where common-expression reuse needs it.
 */

use std::sync::Arc;

use coordinator_types::{
    ArithSource, ArithmeticOp, Caster, Collation, CompareSource, ComparisonOp, DataType, Dispatch,
    LikeSource, LogicSource, LogicalOp, Subcolumn, UnaryOp, UnarySource, Value,
};

use crate::function::{HigherOrderKernel, ScalarFunction, ScalarKernel};

/**
 * Identifies a subquery whose plan the executor holds; the evaluator calls back
 * through [`crate::EvalContext`] with this id rather than embedding the subplan
 * (which would drag the plan/exec crates into this AST-free crate). The binder
 * assigns the ids; this crate only passes them through.
 */
pub type SubqueryId = usize;

/** Which pattern-matching operator a [`EvalExpr::Like`] node is. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LikeKind {
    /** `LIKE`: `%`/`_` wildcards, case-sensitive, optional `ESCAPE`. */
    Like,
}

/** Which `CURRENT_*` keyword a [`EvalExpr::Now`] node reads, in the session time zone (UTC). */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NowKind {
    /** `CURRENT_DATE`: a `Date`, the days since 1970-01-01. */
    Date,
    /** `CURRENT_TIME`: a `Time`, the seconds since midnight. */
    Time,
    /** `CURRENT_TIMESTAMP`: a `DateTime`, the seconds since the epoch. */
    Timestamp,
}

/** A lambda body compiled in a child scope after its outer captured registers. */
#[derive(Debug, Clone)]
pub struct BoundLambda {
    pub body: EvalExpr,
    pub parameters: usize,
    pub parameter_base: usize,
    pub return_type: DataType,
    /** Whether the body reads captured registers rather than only its parameters. */
    pub captures: bool,
    /** Whether evaluating the body cannot read a clock, RNG, or subquery. */
    pub deterministic: bool,
}

/**
 * One `WHEN … THEN …` arm of a [`EvalExpr::Case`].
 *
 * `cmp` distinguishes the two CASE forms: `Some(call)` is a simple CASE, where `when`
 * is compared with the CASE operand by the `=` kernel `call` (operand first); `None`
 * is a searched CASE, where `when` is a condition, true by
 * [`truth`](coordinator_types::truth). The binder has converted every `then` to the
 * CASE's result type.
 */
#[derive(Debug, Clone)]
pub struct CaseWhen {
    /** The value compared with the CASE operand, or the condition of a searched CASE. */
    pub when: EvalExpr,
    /** For a simple CASE, the `=` of the operand with `when`. */
    pub cmp: Option<Arc<Dispatch<CompareSource>>>,
    /** The result when this arm matches. */
    pub then: EvalExpr,
}

/**
 * The constant part of an `IN` list, planned once: the values converted to the
 * subject's type `ty` (without `Nullable`), sorted in `ty`'s order under `collation`
 * with repeats and NULLs removed, so a row finds its subject by binary search.
 */
#[derive(Debug, Clone)]
pub struct InSet {
    /** The type the subject and the values compare in. */
    pub ty: DataType,
    /** The collation strings compare under. */
    pub collation: Collation,
    /** The values, sorted and distinct. */
    pub values: Arc<[Value]>,
}

/**
 * A bound, ready-to-evaluate scalar expression.
 *
 * The evaluator ([`crate::eval()`]) walks this tree once per row. Sub-expressions are
 * boxed; lists are `Vec`s; kernels are `Arc` handles. Unless a variant says otherwise,
 * the node's kernel decides what a NULL operand gives.
 *
 * # Examples
 *
 * The binder's output for `a + 1 > 2` over an `Int64` column `a` in register 0:
 *
 * ```
 * use std::sync::Arc;
 *
 * use coordinator_expr::{eval, EvalContext, EvalExpr, FnContext, SubqueryId};
 * use coordinator_types::{
 *     ArgType, ArithSource, ArithmeticOp, Collation, CompareSource, ComparisonOp, DataType, Result, Value,
 * };
 *
 * # struct Ctx;
 * # impl FnContext for Ctx {
 * #     fn now_unix_millis(&self) -> i64 { 0 }
 * #     fn random_i64(&mut self) -> i64 { 0 }
 * #     fn fill_random(&mut self, _buf: &mut [u8]) {}
 * # }
 * # impl EvalContext for Ctx {
 * #     fn eval_scalar_subquery(&mut self, _: SubqueryId, _: &[Value]) -> Result<Value> { unreachable!() }
 * #     fn eval_exists(&mut self, _: SubqueryId, _: &[Value]) -> Result<bool> { unreachable!() }
 * #     fn eval_in_subquery(&mut self, _: SubqueryId, _: &Value, _: &[Value]) -> Result<Option<bool>> {
 * #         unreachable!()
 * #     }
 * # }
 * # fn main() -> Result<()> {
 * let (int64, uint8) = (DataType::Int64, DataType::UInt8);
 * let plus = ArithSource::dispatch(ArithmeticOp::Plus, ArgType::column(&int64), ArgType::constant(&uint8))?;
 * let sum_type = plus.result_type().clone(); // Int64
 * let sum = EvalExpr::Arith {
 *     op: ArithmeticOp::Plus,
 *     call: Arc::new(plus),
 *     left: Box::new(EvalExpr::Column(0)),
 *     right: Box::new(EvalExpr::Literal(Value::UInt64(1))),
 * };
 * let greater =
 *     CompareSource::dispatch(ComparisonOp::Greater, Collation::Binary, ArgType::column(&sum_type), ArgType::constant(&uint8))?;
 * let expr = EvalExpr::Compare {
 *     op: ComparisonOp::Greater,
 *     null_safe: false,
 *     call: Arc::new(greater),
 *     left: Box::new(sum),
 *     right: Box::new(EvalExpr::Literal(Value::UInt64(2))),
 * };
 * assert_eq!(eval(&expr, &[Value::Int64(5)], &mut Ctx)?, Value::UInt64(1));
 * assert_eq!(eval(&expr, &[Value::Int64(1)], &mut Ctx)?, Value::UInt64(0));
 * # Ok(())
 * # }
 * ```
 */
#[derive(Debug, Clone)]
pub enum EvalExpr {
    /** A constant value. */
    Literal(Value),
    /** Read register slot `usize` from the current row (`regs[i]`). */
    Column(usize),
    /** `CURRENT_DATE` / `CURRENT_TIME` / `CURRENT_TIMESTAMP`. */
    Now(NowKind),
    /** A unary arithmetic or bitwise operator (`-x`, `~x`) by its planned kernel. */
    Unary {
        op: UnaryOp,
        call: Arc<Dispatch<UnarySource>>,
        operand: Box<EvalExpr>,
    },
    /** A binary arithmetic or bitwise operator (`+ - * / % & | << >>`) by its planned kernel. */
    Arith {
        op: ArithmeticOp,
        call: Arc<Dispatch<ArithSource>>,
        left: Box<EvalExpr>,
        right: Box<EvalExpr>,
    },
    /**
     * `left || right`: the bytes of two strings joined, NULL when either is NULL. The
     * binder has converted both operands to `String`.
     */
    Concat {
        left: Box<EvalExpr>,
        right: Box<EvalExpr>,
    },
    /**
     * A comparison by its planned kernel. `null_safe` is `IS` (`op` is `Equals`) and
     * `IS NOT` (`NotEquals`): NULL is the same as NULL and differs from every other
     * value, so the result is never NULL; `call` compares two values that are not NULL.
     */
    Compare {
        /** The comparison operator, which `call` was planned for. */
        op: ComparisonOp,
        /** `true` for `IS`/`IS NOT`. */
        null_safe: bool,
        /** The comparison kernel over the operand types. */
        call: Arc<Dispatch<CompareSource>>,
        /** Left operand. */
        left: Box<EvalExpr>,
        /** Right operand. */
        right: Box<EvalExpr>,
    },
    /**
     * Three-valued `AND`: false when an operand is false (the right one is not
     * evaluated when the left one is), else NULL when an operand is NULL, else true.
     */
    And(Box<EvalExpr>, Box<EvalExpr>),
    /** Three-valued `OR`: the mirror of [`EvalExpr::And`], true deciding. */
    Or(Box<EvalExpr>, Box<EvalExpr>),
    /** `NOT x` or `xor(...)` by its planned kernel. */
    Logic {
        op: LogicalOp,
        call: Arc<Dispatch<LogicSource>>,
        args: Vec<EvalExpr>,
    },
    /** `x IS NULL`: 1 or 0, never NULL. */
    IsNull(Box<EvalExpr>),
    /** `x IS NOT NULL`: 1 or 0, never NULL. */
    NotNull(Box<EvalExpr>),
    /**
     * `subject [NOT] BETWEEN low AND high`: `subject >= low AND subject <= high` in
     * three-valued logic, negated by `NOT`, with `subject` evaluated once.
     */
    Between {
        /** `true` for `NOT BETWEEN`. */
        negated: bool,
        /** The value tested. */
        subject: Box<EvalExpr>,
        /** Inclusive lower bound. */
        low: Box<EvalExpr>,
        /** Inclusive upper bound. */
        high: Box<EvalExpr>,
        /** `subject >= low`. */
        ge: Arc<Dispatch<CompareSource>>,
        /** `subject <= high`. */
        le: Arc<Dispatch<CompareSource>>,
    },
    /**
     * `subject [NOT] IN (...)`, the engine's `in` with `transform_null_in = 0`: NULL
     * for a NULL subject, else whether the subject equals one of the values. The
     * constant values are planned into `set`; each of `items` is converted to the
     * subject's type at run time (a NULL, or a value the type cannot hold, matches
     * nothing).
     */
    InList {
        /** The bound predicate type, including nullability of the subject. */
        return_type: DataType,
        negated: bool,
        subject: Box<EvalExpr>,
        set: InSet,
        items: Vec<EvalExpr>,
    },
    /**
     * `subject [NOT] IN (subquery id)`, evaluated by
     * [`crate::EvalContext::eval_in_subquery`], whose plan holds the subquery's values
     * in the subject's type.
     */
    InSubquery {
        negated: bool,
        subject: Box<EvalExpr>,
        id: SubqueryId,
    },
    /**
     * `(subjects…) [NOT] IN (subquery)` — a row-value IN-subquery probe, evaluated by
     * [`crate::EvalContext::eval_in_subquery_row`]; `subjects` has the subquery's width.
     */
    InSubqueryRow {
        /** `true` for `NOT IN`. */
        negated: bool,
        /** The left-hand tuple, one expression per element. */
        subjects: Vec<EvalExpr>,
        /** The subquery producing the candidate rows. */
        id: SubqueryId,
    },
    /** `[NOT] EXISTS (subquery id)`; never NULL. */
    Exists { negated: bool, id: SubqueryId },
    /** `(subquery)` used as a scalar (first row, first column; NULL if no rows). */
    ScalarSubquery(SubqueryId),
    /**
     * `COALESCE(items…)` — the first argument that is not NULL, short-circuiting. The
     * binder has converted every item to the result type.
     */
    Coalesce(Vec<EvalExpr>),
    /** `NULLIF(left, right)` — NULL when `call` (`left = right`) is true, else `left`. */
    NullIf {
        left: Box<EvalExpr>,
        right: Box<EvalExpr>,
        call: Arc<Dispatch<CompareSource>>,
    },
    /**
     * A `CASE` expression (simple if `operand` is `Some`, else searched): the `then`
     * of the first matching arm in `whens`, else `else_expr`, else NULL.
     */
    Case {
        /** The common type of the result branches, including an implicit NULL. */
        return_type: DataType,
        operand: Option<Box<EvalExpr>>,
        whens: Vec<CaseWhen>,
        else_expr: Option<Box<EvalExpr>>,
    },
    /** A conversion of `operand` by its planned [`Caster`] (`CAST`, and the binder's implicit conversions). */
    Cast {
        caster: Arc<Caster>,
        operand: Box<EvalExpr>,
    },
    /**
     * A pattern match: `call`, planned from the subject
     * and pattern types, reads the subject's text (a string's bytes, an `Enum`'s element
     * name, the member a `Variant` or `Dynamic` value holds) and applies the NULL rules;
     * the matcher of `kind` decides. NULL when the escape is NULL.
     */
    Like {
        prepared: Option<Arc<crate::LikePattern>>,
        /** The planned `like` or `notLike` call; `call.source().negated` selects negation. */
        call: Arc<Dispatch<LikeSource>>,
        /** Which matcher to use. */
        kind: LikeKind,
        /** The text being matched. */
        subject: Box<EvalExpr>,
        /** The pattern. */
        pattern: Box<EvalExpr>,
        /** The `ESCAPE` character expression; only `LIKE` carries one. */
        escape: Option<Box<EvalExpr>>,
    },
    /**
     * A scalar function call: `args` are evaluated left to right and passed to
     * `kernel`, which the function bound for the argument types and which decides its
     * own NULL handling. `func` is the function itself, for what the planner asks of it
     * ([`ScalarFunction::deterministic`]).
     */
    Func {
        func: Arc<dyn ScalarFunction>,
        kernel: Arc<dyn ScalarKernel>,
        args: Vec<EvalExpr>,
    },
    /** A scalar call with deferred, typed lambda arguments. */
    HigherOrderFunc {
        func: Arc<dyn ScalarFunction>,
        kernel: Arc<dyn HigherOrderKernel>,
        return_type: DataType,
        args: Vec<EvalExpr>,
        lambdas: Vec<BoundLambda>,
    },
    /** An array of the elements' values; the binder has converted each to the element type. */
    Array(Vec<EvalExpr>),
    /** A tuple of the elements' values. */
    Tuple(Vec<EvalExpr>),
    /** A map of the (key, value) pairs; the binder has converted each to the map's key and value types. */
    Map(Vec<(EvalExpr, EvalExpr)>),
    /**
     * The subcolumn `sub` of `operand`'s value (`a.size0`, `n.null`, `m.keys`, `j.a.b`),
     * resolved by the binder against the operand's type.
     */
    Subcolumn {
        sub: Arc<Subcolumn>,
        operand: Box<EvalExpr>,
    },
}

/**
 * Whether two planned expressions have the same structure and planned types. Function
 * identity is compared by its registry handle; kernels are compared through their input
 * and output types, so independently bound copies of one expression can share a computed
 * column without conflating different calls.
 */
pub fn same_expression(left: &EvalExpr, right: &EvalExpr) -> bool {
    use EvalExpr as E;
    let same = same_expression;
    let same_opt = |left: Option<&E>, right: Option<&E>| match (left, right) {
        (Some(left), Some(right)) => same(left, right),
        (None, None) => true,
        _ => false,
    };
    let same_items = |left: &[E], right: &[E]| {
        left.len() == right.len() && left.iter().zip(right).all(|(a, b)| same(a, b))
    };
    match (left, right) {
        (E::Literal(a), E::Literal(b)) => a == b,
        (E::Column(a), E::Column(b)) => a == b,
        (E::Now(a), E::Now(b)) => a == b,
        (
            E::Unary {
                op: aop,
                call: ac,
                operand: a,
            },
            E::Unary {
                op: bop,
                call: bc,
                operand: b,
            },
        ) => aop == bop && same_dispatch(ac, bc) && same(a, b),
        (
            E::Arith {
                op: aop,
                call: ac,
                left: al,
                right: ar,
            },
            E::Arith {
                op: bop,
                call: bc,
                left: bl,
                right: br,
            },
        ) => aop == bop && same_dispatch(ac, bc) && same(al, bl) && same(ar, br),
        (
            E::Concat {
                left: al,
                right: ar,
            },
            E::Concat {
                left: bl,
                right: br,
            },
        )
        | (E::And(al, ar), E::And(bl, br))
        | (E::Or(al, ar), E::Or(bl, br)) => same(al, bl) && same(ar, br),
        (
            E::Compare {
                op: aop,
                null_safe: an,
                call: ac,
                left: al,
                right: ar,
            },
            E::Compare {
                op: bop,
                null_safe: bn,
                call: bc,
                left: bl,
                right: br,
            },
        ) => aop == bop && an == bn && same_dispatch(ac, bc) && same(al, bl) && same(ar, br),
        (
            E::Logic {
                op: aop,
                call: ac,
                args: aa,
            },
            E::Logic {
                op: bop,
                call: bc,
                args: ba,
            },
        ) => aop == bop && same_dispatch(ac, bc) && same_items(aa, ba),
        (E::IsNull(a), E::IsNull(b)) | (E::NotNull(a), E::NotNull(b)) => same(a, b),
        (
            E::Between {
                negated: an,
                subject: a,
                low: al,
                high: ah,
                ge: ag,
                le: ale,
            },
            E::Between {
                negated: bn,
                subject: b,
                low: bl,
                high: bh,
                ge: bg,
                le: ble,
            },
        ) => {
            an == bn
                && same_dispatch(ag, bg)
                && same_dispatch(ale, ble)
                && same(a, b)
                && same(al, bl)
                && same(ah, bh)
        }
        (
            E::InList {
                return_type: at,
                negated: an,
                subject: a,
                set: a_set,
                items: ai,
            },
            E::InList {
                return_type: bt,
                negated: bn,
                subject: b,
                set: b_set,
                items: bi,
            },
        ) => {
            at == bt
                && an == bn
                && a_set.ty == b_set.ty
                && a_set.collation == b_set.collation
                && a_set.values == b_set.values
                && same(a, b)
                && same_items(ai, bi)
        }
        (
            E::InSubquery {
                negated: an,
                subject: a,
                id: ai,
            },
            E::InSubquery {
                negated: bn,
                subject: b,
                id: bi,
            },
        ) => an == bn && ai == bi && same(a, b),
        (
            E::InSubqueryRow {
                negated: an,
                subjects: a,
                id: ai,
            },
            E::InSubqueryRow {
                negated: bn,
                subjects: b,
                id: bi,
            },
        ) => an == bn && ai == bi && same_items(a, b),
        (E::Exists { negated: an, id: a }, E::Exists { negated: bn, id: b }) => an == bn && a == b,
        (E::ScalarSubquery(a), E::ScalarSubquery(b)) => a == b,
        (E::Coalesce(a), E::Coalesce(b))
        | (E::Array(a), E::Array(b))
        | (E::Tuple(a), E::Tuple(b)) => same_items(a, b),
        (
            E::NullIf {
                left: al,
                right: ar,
                call: ac,
            },
            E::NullIf {
                left: bl,
                right: br,
                call: bc,
            },
        ) => same_dispatch(ac, bc) && same(al, bl) && same(ar, br),
        (
            E::Case {
                return_type: at,
                operand: ao,
                whens: aw,
                else_expr: ae,
            },
            E::Case {
                return_type: bt,
                operand: bo,
                whens: bw,
                else_expr: be,
            },
        ) => {
            at == bt
                && same_opt(ao.as_deref(), bo.as_deref())
                && same_opt(ae.as_deref(), be.as_deref())
                && aw.len() == bw.len()
                && aw.iter().zip(bw).all(|(a, b)| {
                    same(&a.when, &b.when)
                        && same(&a.then, &b.then)
                        && match (&a.cmp, &b.cmp) {
                            (Some(a), Some(b)) => same_dispatch(a, b),
                            (None, None) => true,
                            _ => false,
                        }
                })
        }
        (
            E::Cast {
                caster: ac,
                operand: a,
            },
            E::Cast {
                caster: bc,
                operand: b,
            },
        ) => {
            ac.from_type() == bc.from_type()
                && ac.result_type() == bc.result_type()
                && ac.mode() == bc.mode()
                && same(a, b)
        }
        (
            E::Like {
                call: ac,
                kind: ak,
                subject: a,
                pattern: ap,
                escape: ae,
                ..
            },
            E::Like {
                call: bc,
                kind: bk,
                subject: b,
                pattern: bp,
                escape: be,
                ..
            },
        ) => {
            ak == bk
                && same_dispatch(ac, bc)
                && same(a, b)
                && same(ap, bp)
                && same_opt(ae.as_deref(), be.as_deref())
        }
        (
            E::Func {
                func: af,
                kernel: ak,
                args: aa,
            },
            E::Func {
                func: bf,
                kernel: bk,
                args: ba,
            },
        ) => {
            Arc::ptr_eq(af, bf)
                && match (ak.signature(), bk.signature()) {
                    (Some((an, at, ac)), Some((bn, bt, bc))) => {
                        an.eq_ignore_ascii_case(bn) && at == bt && ac == bc
                    }
                    _ => Arc::ptr_eq(ak, bk),
                }
                && same_items(aa, ba)
        }
        (
            E::HigherOrderFunc {
                func: af,
                args: aa,
                lambdas: al,
                kernel: ak,
                return_type: at,
            },
            E::HigherOrderFunc {
                func: bf,
                args: ba,
                lambdas: bl,
                kernel: bk,
                return_type: bt,
            },
        ) => {
            at == bt
                && Arc::ptr_eq(af, bf)
                && match (ak.signature(), bk.signature()) {
                    (Some((an, at, ac)), Some((bn, bt, bc))) => {
                        an.eq_ignore_ascii_case(bn) && at == bt && ac == bc
                    }
                    _ => Arc::ptr_eq(ak, bk),
                }
                && same_items(aa, ba)
                && al.len() == bl.len()
                && al.iter().zip(bl).all(|(a, b)| {
                    a.parameters == b.parameters
                        && a.parameter_base == b.parameter_base
                        && a.return_type == b.return_type
                        && a.captures == b.captures
                        && a.deterministic == b.deterministic
                        && same(&a.body, &b.body)
                })
        }
        (E::Map(a), E::Map(b)) => {
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .all(|((ak, av), (bk, bv))| same(ak, bk) && same(av, bv))
        }
        (
            E::Subcolumn {
                sub: a_sub,
                operand: a,
            },
            E::Subcolumn {
                sub: b_sub,
                operand: b,
            },
        ) => a_sub == b_sub && same(a, b),
        _ => false,
    }
}

/** Compare the type-specific plan of two built-in operator dispatches. */
fn same_dispatch<S: coordinator_types::KernelSource + PartialEq>(
    left: &Dispatch<S>,
    right: &Dispatch<S>,
) -> bool {
    left.source() == right.source()
        && left.arg_types() == right.arg_types()
        && left.result_type() == right.result_type()
}

/**
 * Visit every outer register reference in `expr`, skipping lambda parameter registers.
 *
 * Non-capturing lambdas reference only their own parameters and are skipped; capturing
 * lambdas only expose outer registers strictly below `parameter_base`.
 */
pub fn visit_column_refs(expr: &EvalExpr, visit: &mut impl FnMut(usize)) {
    visit_column_refs_below(expr, usize::MAX, visit);
}

fn visit_column_refs_below(expr: &EvalExpr, limit: usize, visit: &mut impl FnMut(usize)) {
    use EvalExpr as E;
    let mut walk = |child: &E| visit_column_refs_below(child, limit, visit);
    match expr {
        E::Column(index) => {
            if *index < limit {
                visit(*index);
            }
        }
        E::Literal(_) | E::Now(_) | E::ScalarSubquery(_) | E::Exists { .. } => {}
        E::Unary { operand, .. }
        | E::Cast { operand, .. }
        | E::Subcolumn { operand, .. }
        | E::IsNull(operand)
        | E::NotNull(operand) => walk(operand),
        E::Arith { left, right, .. }
        | E::Concat { left, right }
        | E::Compare { left, right, .. }
        | E::NullIf { left, right, .. }
        | E::And(left, right)
        | E::Or(left, right) => {
            walk(left);
            walk(right);
        }
        E::Logic { args, .. } | E::Coalesce(args) | E::Array(args) | E::Tuple(args) => {
            for arg in args {
                walk(arg);
            }
        }
        E::Between {
            subject, low, high, ..
        } => {
            walk(subject);
            walk(low);
            walk(high);
        }
        E::InList { subject, items, .. } => {
            walk(subject);
            for item in items {
                walk(item);
            }
        }
        E::InSubquery { subject, .. } => walk(subject),
        E::InSubqueryRow { subjects, .. } => {
            for subject in subjects {
                walk(subject);
            }
        }
        E::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            if let Some(operand) = operand {
                walk(operand);
            }
            for when in whens {
                walk(&when.when);
                walk(&when.then);
            }
            if let Some(otherwise) = else_expr {
                walk(otherwise);
            }
        }
        E::Like {
            subject,
            pattern,
            escape,
            ..
        } => {
            walk(subject);
            walk(pattern);
            if let Some(escape) = escape {
                walk(escape);
            }
        }
        E::Func { args, .. } => {
            for arg in args {
                walk(arg);
            }
        }
        E::HigherOrderFunc { args, lambdas, .. } => {
            for arg in args {
                walk(arg);
            }
            for lambda in lambdas {
                if lambda.captures {
                    visit_column_refs_below(&lambda.body, limit.min(lambda.parameter_base), visit);
                }
            }
        }
        E::Map(entries) => {
            for (key, value) in entries {
                walk(key);
                walk(value);
            }
        }
    }
}

/** Collect every outer register an expression reads, skipping lambda parameter registers. */
pub fn column_refs(expr: &EvalExpr) -> Vec<usize> {
    let mut refs = Vec::new();
    visit_column_refs(expr, &mut |index| refs.push(index));
    refs
}

/** Collect scalar subquery IDs referenced by an expression, including nested branches. */
pub fn scalar_subquery_refs(expr: &EvalExpr) -> Vec<SubqueryId> {
    fn visit(expr: &EvalExpr, out: &mut Vec<SubqueryId>) {
        use EvalExpr as E;
        match expr {
            E::ScalarSubquery(id) => out.push(*id),
            E::Literal(_) | E::Column(_) | E::Now(_) | E::Exists { .. } => {}
            E::Unary { operand, .. }
            | E::IsNull(operand)
            | E::NotNull(operand)
            | E::Cast { operand, .. }
            | E::Subcolumn { operand, .. } => visit(operand, out),
            E::Arith { left, right, .. }
            | E::Concat { left, right }
            | E::Compare { left, right, .. }
            | E::NullIf { left, right, .. }
            | E::And(left, right)
            | E::Or(left, right) => {
                visit(left, out);
                visit(right, out);
            }
            E::Logic { args, .. } | E::Coalesce(args) | E::Array(args) | E::Tuple(args) => {
                for arg in args {
                    visit(arg, out);
                }
            }
            E::Between {
                subject, low, high, ..
            } => {
                visit(subject, out);
                visit(low, out);
                visit(high, out);
            }
            E::InList { subject, items, .. } => {
                visit(subject, out);
                for item in items {
                    visit(item, out);
                }
            }
            E::InSubquery { subject, .. } => visit(subject, out),
            E::InSubqueryRow { subjects, .. } => {
                for subject in subjects {
                    visit(subject, out);
                }
            }
            E::Case {
                operand,
                whens,
                else_expr,
                ..
            } => {
                if let Some(operand) = operand {
                    visit(operand, out);
                }
                for arm in whens {
                    visit(&arm.when, out);
                    visit(&arm.then, out);
                }
                if let Some(otherwise) = else_expr {
                    visit(otherwise, out);
                }
            }
            E::Like {
                subject,
                pattern,
                escape,
                ..
            } => {
                visit(subject, out);
                visit(pattern, out);
                if let Some(escape) = escape {
                    visit(escape, out);
                }
            }
            E::Func { args, .. } | E::HigherOrderFunc { args, .. } => {
                for arg in args {
                    visit(arg, out);
                }
                if let E::HigherOrderFunc { lambdas, .. } = expr {
                    for lambda in lambdas {
                        visit(&lambda.body, out);
                    }
                }
            }
            E::Map(entries) => {
                for (key, value) in entries {
                    visit(key, out);
                    visit(value, out);
                }
            }
        }
    }

    let mut ids = Vec::new();
    visit(expr, &mut ids);
    ids.sort_unstable();
    ids.dedup();
    ids
}

/** Collect every subquery ID (`ScalarSubquery`, `Exists`, `InSubquery`, `InSubqueryRow`) referenced by `expr`. */
pub fn subquery_refs(expr: &EvalExpr) -> Vec<SubqueryId> {
    fn visit(expr: &EvalExpr, out: &mut Vec<SubqueryId>) {
        use EvalExpr as E;
        match expr {
            E::ScalarSubquery(id) | E::Exists { id, .. } => out.push(*id),
            E::InSubquery { subject, id, .. } => {
                out.push(*id);
                visit(subject, out);
            }
            E::InSubqueryRow { subjects, id, .. } => {
                out.push(*id);
                for subject in subjects {
                    visit(subject, out);
                }
            }
            E::Literal(_) | E::Column(_) | E::Now(_) => {}
            E::Unary { operand, .. }
            | E::IsNull(operand)
            | E::NotNull(operand)
            | E::Cast { operand, .. }
            | E::Subcolumn { operand, .. } => visit(operand, out),
            E::Arith { left, right, .. }
            | E::Concat { left, right }
            | E::Compare { left, right, .. }
            | E::NullIf { left, right, .. }
            | E::And(left, right)
            | E::Or(left, right) => {
                visit(left, out);
                visit(right, out);
            }
            E::Logic { args, .. } | E::Coalesce(args) | E::Array(args) | E::Tuple(args) => {
                for arg in args {
                    visit(arg, out);
                }
            }
            E::Between {
                subject, low, high, ..
            } => {
                visit(subject, out);
                visit(low, out);
                visit(high, out);
            }
            E::InList { subject, items, .. } => {
                visit(subject, out);
                for item in items {
                    visit(item, out);
                }
            }
            E::Case {
                operand,
                whens,
                else_expr,
                ..
            } => {
                if let Some(operand) = operand {
                    visit(operand, out);
                }
                for arm in whens {
                    visit(&arm.when, out);
                    visit(&arm.then, out);
                }
                if let Some(otherwise) = else_expr {
                    visit(otherwise, out);
                }
            }
            E::Like {
                subject,
                pattern,
                escape,
                ..
            } => {
                visit(subject, out);
                visit(pattern, out);
                if let Some(escape) = escape {
                    visit(escape, out);
                }
            }
            E::Func { args, .. } | E::HigherOrderFunc { args, .. } => {
                for arg in args {
                    visit(arg, out);
                }
                if let E::HigherOrderFunc { lambdas, .. } = expr {
                    for lambda in lambdas {
                        visit(&lambda.body, out);
                    }
                }
            }
            E::Map(entries) => {
                for (key, value) in entries {
                    visit(key, out);
                    visit(value, out);
                }
            }
        }
    }

    let mut ids = Vec::new();
    visit(expr, &mut ids);
    ids.sort_unstable();
    ids.dedup();
    ids
}

/**
 * Move the selected outer register references by `amount`, leaving every other column and
 * every lambda parameter untouched (re-anchoring capturing lambdas when outer widths change).
 */
pub fn shift_columns(expr: &mut EvalExpr, columns: &[usize], amount: usize) {
    if amount == 0 || columns.is_empty() {
        return;
    }
    replace_columns(expr, &mut |index| {
        columns
            .contains(&index)
            .then(|| EvalExpr::Column(index.wrapping_add(amount)))
    });
}

/**
 * Substitute outer register references in an expression, leaving lambda parameter
 * registers intact.
 *
 * Non-capturing lambdas reference only their own rebased parameters and are skipped.
 * Capturing lambdas substitute only outer registers strictly below `parameter_base` and
 * re-anchor `parameter_base` (plus parameter slots and nested capturing lambda bases)
 * whenever a substitution changes the required captured prefix width.
 */
pub fn replace_columns(expr: &mut EvalExpr, replace: &mut impl FnMut(usize) -> Option<EvalExpr>) {
    use EvalExpr as E;
    let mut shift = |expr: &mut E| replace_columns(expr, replace);
    match expr {
        E::Column(index) => {
            if let Some(value) = replace(*index) {
                *expr = value;
            }
        }
        E::Literal(_) | E::Now(_) | E::ScalarSubquery(_) | E::Exists { .. } => {}
        E::Unary { operand, .. }
        | E::Cast { operand, .. }
        | E::Subcolumn { operand, .. }
        | E::IsNull(operand)
        | E::NotNull(operand) => shift(operand),
        E::Arith { left, right, .. }
        | E::Concat { left, right }
        | E::Compare { left, right, .. }
        | E::NullIf { left, right, .. }
        | E::And(left, right)
        | E::Or(left, right) => {
            shift(left);
            shift(right);
        }
        E::Logic { args, .. } | E::Coalesce(args) | E::Array(args) | E::Tuple(args) => {
            for arg in args {
                shift(arg);
            }
        }
        E::Between {
            subject, low, high, ..
        } => {
            shift(subject);
            shift(low);
            shift(high);
        }
        E::InList { subject, items, .. } => {
            shift(subject);
            for item in items {
                shift(item);
            }
        }
        E::InSubquery { subject, .. } => shift(subject),
        E::InSubqueryRow { subjects, .. } => {
            for subject in subjects {
                shift(subject);
            }
        }
        E::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            if let Some(operand) = operand {
                shift(operand);
            }
            for when in whens {
                shift(&mut when.when);
                shift(&mut when.then);
            }
            if let Some(otherwise) = else_expr {
                shift(otherwise);
            }
        }
        E::Like {
            subject,
            pattern,
            escape,
            ..
        } => {
            shift(subject);
            shift(pattern);
            if let Some(escape) = escape {
                shift(escape);
            }
        }
        E::Func { args, .. } => {
            for arg in args {
                shift(arg);
            }
        }
        E::HigherOrderFunc { args, lambdas, .. } => {
            for arg in args {
                shift(arg);
            }
            for lambda in lambdas {
                if !lambda.captures {
                    continue;
                }
                let old_base = lambda.parameter_base;
                let mut slots = Vec::new();
                let mut required_base = 0usize;
                collect_lambda_replacements(
                    &mut lambda.body,
                    old_base,
                    replace,
                    &mut slots,
                    &mut required_base,
                );
                if slots.is_empty() {
                    continue;
                }
                let new_base = required_base;
                let delta = new_base as isize - old_base as isize;
                let sentinel_start = usize::MAX - slots.len() + 1;
                finish_lambda_replace(
                    &mut lambda.body,
                    old_base,
                    delta,
                    sentinel_start,
                    &mut slots,
                );
                lambda.parameter_base = new_base;
                if new_base == 0 {
                    lambda.captures = false;
                }
            }
        }
        E::Map(entries) => {
            for (key, value) in entries {
                shift(key);
                shift(value);
            }
        }
    }
}

/** Minimum outer row width needed to evaluate `expr` (including top-level capturing lambdas). */
fn required_outer_width(expr: &EvalExpr) -> usize {
    fn walk(expr: &EvalExpr, limit: usize, width: &mut usize) {
        use EvalExpr as E;
        match expr {
            E::Column(index) => {
                if *index < limit {
                    *width = (*width).max(*index + 1);
                }
            }
            E::Literal(_) | E::Now(_) | E::ScalarSubquery(_) | E::Exists { .. } => {}
            E::Unary { operand, .. }
            | E::Cast { operand, .. }
            | E::Subcolumn { operand, .. }
            | E::IsNull(operand)
            | E::NotNull(operand) => walk(operand, limit, width),
            E::Arith { left, right, .. }
            | E::Concat { left, right }
            | E::Compare { left, right, .. }
            | E::NullIf { left, right, .. }
            | E::And(left, right)
            | E::Or(left, right) => {
                walk(left, limit, width);
                walk(right, limit, width);
            }
            E::Logic { args, .. } | E::Coalesce(args) | E::Array(args) | E::Tuple(args) => {
                for arg in args {
                    walk(arg, limit, width);
                }
            }
            E::Between {
                subject, low, high, ..
            } => {
                walk(subject, limit, width);
                walk(low, limit, width);
                walk(high, limit, width);
            }
            E::InList { subject, items, .. } => {
                walk(subject, limit, width);
                for item in items {
                    walk(item, limit, width);
                }
            }
            E::InSubquery { subject, .. } => walk(subject, limit, width),
            E::InSubqueryRow { subjects, .. } => {
                for subject in subjects {
                    walk(subject, limit, width);
                }
            }
            E::Case {
                operand,
                whens,
                else_expr,
                ..
            } => {
                if let Some(operand) = operand {
                    walk(operand, limit, width);
                }
                for when in whens {
                    walk(&when.when, limit, width);
                    walk(&when.then, limit, width);
                }
                if let Some(otherwise) = else_expr {
                    walk(otherwise, limit, width);
                }
            }
            E::Like {
                subject,
                pattern,
                escape,
                ..
            } => {
                walk(subject, limit, width);
                walk(pattern, limit, width);
                if let Some(escape) = escape {
                    walk(escape, limit, width);
                }
            }
            E::Func { args, .. } => {
                for arg in args {
                    walk(arg, limit, width);
                }
            }
            E::HigherOrderFunc { args, lambdas, .. } => {
                for arg in args {
                    walk(arg, limit, width);
                }
                for lambda in lambdas {
                    if lambda.captures {
                        if limit == usize::MAX {
                            *width = (*width).max(lambda.parameter_base);
                        }
                        walk(&lambda.body, limit.min(lambda.parameter_base), width);
                    }
                }
            }
            E::Map(entries) => {
                for (key, value) in entries {
                    walk(key, limit, width);
                    walk(value, limit, width);
                }
            }
        }
    }

    let mut width = 0usize;
    walk(expr, usize::MAX, &mut width);
    width
}

/**
 * Collect replacements for outer registers strictly below `limit` inside a capturing
 * lambda body, storing each replacement in `slots` behind a high sentinel index so the
 * subsequent shift pass cannot confuse newly inserted registers with lambda parameters.
 */
fn collect_lambda_replacements(
    expr: &mut EvalExpr,
    limit: usize,
    replace: &mut impl FnMut(usize) -> Option<EvalExpr>,
    slots: &mut Vec<Option<EvalExpr>>,
    required_base: &mut usize,
) {
    use EvalExpr as E;
    match expr {
        E::Column(index) => {
            if *index < limit {
                if let Some(replacement) = replace(*index) {
                    *required_base = (*required_base).max(required_outer_width(&replacement));
                    let slot = slots.len();
                    slots.push(Some(replacement));
                    *index = usize::MAX - slot;
                } else {
                    *required_base = (*required_base).max(*index + 1);
                }
            }
        }
        E::Literal(_) | E::Now(_) | E::ScalarSubquery(_) | E::Exists { .. } => {}
        E::Unary { operand, .. }
        | E::Cast { operand, .. }
        | E::Subcolumn { operand, .. }
        | E::IsNull(operand)
        | E::NotNull(operand) => {
            collect_lambda_replacements(operand, limit, replace, slots, required_base);
        }
        E::Arith { left, right, .. }
        | E::Concat { left, right }
        | E::Compare { left, right, .. }
        | E::NullIf { left, right, .. }
        | E::And(left, right)
        | E::Or(left, right) => {
            collect_lambda_replacements(left, limit, replace, slots, required_base);
            collect_lambda_replacements(right, limit, replace, slots, required_base);
        }
        E::Logic { args, .. } | E::Coalesce(args) | E::Array(args) | E::Tuple(args) => {
            for arg in args {
                collect_lambda_replacements(arg, limit, replace, slots, required_base);
            }
        }
        E::Between {
            subject, low, high, ..
        } => {
            collect_lambda_replacements(subject, limit, replace, slots, required_base);
            collect_lambda_replacements(low, limit, replace, slots, required_base);
            collect_lambda_replacements(high, limit, replace, slots, required_base);
        }
        E::InList { subject, items, .. } => {
            collect_lambda_replacements(subject, limit, replace, slots, required_base);
            for item in items {
                collect_lambda_replacements(item, limit, replace, slots, required_base);
            }
        }
        E::InSubquery { subject, .. } => {
            collect_lambda_replacements(subject, limit, replace, slots, required_base);
        }
        E::InSubqueryRow { subjects, .. } => {
            for subject in subjects {
                collect_lambda_replacements(subject, limit, replace, slots, required_base);
            }
        }
        E::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            if let Some(operand) = operand {
                collect_lambda_replacements(operand, limit, replace, slots, required_base);
            }
            for when in whens {
                collect_lambda_replacements(&mut when.when, limit, replace, slots, required_base);
                collect_lambda_replacements(&mut when.then, limit, replace, slots, required_base);
            }
            if let Some(otherwise) = else_expr {
                collect_lambda_replacements(otherwise, limit, replace, slots, required_base);
            }
        }
        E::Like {
            subject,
            pattern,
            escape,
            ..
        } => {
            collect_lambda_replacements(subject, limit, replace, slots, required_base);
            collect_lambda_replacements(pattern, limit, replace, slots, required_base);
            if let Some(escape) = escape {
                collect_lambda_replacements(escape, limit, replace, slots, required_base);
            }
        }
        E::Func { args, .. } => {
            for arg in args {
                collect_lambda_replacements(arg, limit, replace, slots, required_base);
            }
        }
        E::HigherOrderFunc { args, lambdas, .. } => {
            for arg in args {
                collect_lambda_replacements(arg, limit, replace, slots, required_base);
            }
            for lambda in lambdas {
                if lambda.captures {
                    collect_lambda_replacements(
                        &mut lambda.body,
                        limit.min(lambda.parameter_base),
                        replace,
                        slots,
                        required_base,
                    );
                }
            }
        }
        E::Map(entries) => {
            for (key, value) in entries {
                collect_lambda_replacements(key, limit, replace, slots, required_base);
                collect_lambda_replacements(value, limit, replace, slots, required_base);
            }
        }
    }
}

/**
 * Shift lambda parameter registers (`>= old_base`) and nested capturing lambda bases by
 * `delta`, while materializing placeholder slots (`>= sentinel_start`) in one pass.
 */
fn finish_lambda_replace(
    expr: &mut EvalExpr,
    old_base: usize,
    delta: isize,
    sentinel_start: usize,
    slots: &mut [Option<EvalExpr>],
) {
    use EvalExpr as E;
    match expr {
        E::Column(index) => {
            if *index >= sentinel_start {
                let slot = usize::MAX - *index;
                *expr = slots[slot]
                    .take()
                    .expect("lambda replacement placeholder visited once");
            } else if *index >= old_base {
                *index = (*index as isize + delta) as usize;
            }
        }
        E::Literal(_) | E::Now(_) | E::ScalarSubquery(_) | E::Exists { .. } => {}
        E::Unary { operand, .. }
        | E::Cast { operand, .. }
        | E::Subcolumn { operand, .. }
        | E::IsNull(operand)
        | E::NotNull(operand) => {
            finish_lambda_replace(operand, old_base, delta, sentinel_start, slots);
        }
        E::Arith { left, right, .. }
        | E::Concat { left, right }
        | E::Compare { left, right, .. }
        | E::NullIf { left, right, .. }
        | E::And(left, right)
        | E::Or(left, right) => {
            finish_lambda_replace(left, old_base, delta, sentinel_start, slots);
            finish_lambda_replace(right, old_base, delta, sentinel_start, slots);
        }
        E::Logic { args, .. } | E::Coalesce(args) | E::Array(args) | E::Tuple(args) => {
            for arg in args {
                finish_lambda_replace(arg, old_base, delta, sentinel_start, slots);
            }
        }
        E::Between {
            subject, low, high, ..
        } => {
            finish_lambda_replace(subject, old_base, delta, sentinel_start, slots);
            finish_lambda_replace(low, old_base, delta, sentinel_start, slots);
            finish_lambda_replace(high, old_base, delta, sentinel_start, slots);
        }
        E::InList { subject, items, .. } => {
            finish_lambda_replace(subject, old_base, delta, sentinel_start, slots);
            for item in items {
                finish_lambda_replace(item, old_base, delta, sentinel_start, slots);
            }
        }
        E::InSubquery { subject, .. } => {
            finish_lambda_replace(subject, old_base, delta, sentinel_start, slots);
        }
        E::InSubqueryRow { subjects, .. } => {
            for subject in subjects {
                finish_lambda_replace(subject, old_base, delta, sentinel_start, slots);
            }
        }
        E::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            if let Some(operand) = operand {
                finish_lambda_replace(operand, old_base, delta, sentinel_start, slots);
            }
            for when in whens {
                finish_lambda_replace(&mut when.when, old_base, delta, sentinel_start, slots);
                finish_lambda_replace(&mut when.then, old_base, delta, sentinel_start, slots);
            }
            if let Some(otherwise) = else_expr {
                finish_lambda_replace(otherwise, old_base, delta, sentinel_start, slots);
            }
        }
        E::Like {
            subject,
            pattern,
            escape,
            ..
        } => {
            finish_lambda_replace(subject, old_base, delta, sentinel_start, slots);
            finish_lambda_replace(pattern, old_base, delta, sentinel_start, slots);
            if let Some(escape) = escape {
                finish_lambda_replace(escape, old_base, delta, sentinel_start, slots);
            }
        }
        E::Func { args, .. } => {
            for arg in args {
                finish_lambda_replace(arg, old_base, delta, sentinel_start, slots);
            }
        }
        E::HigherOrderFunc { args, lambdas, .. } => {
            for arg in args {
                finish_lambda_replace(arg, old_base, delta, sentinel_start, slots);
            }
            for lambda in lambdas {
                if lambda.captures {
                    lambda.parameter_base = (lambda.parameter_base as isize + delta) as usize;
                    finish_lambda_replace(&mut lambda.body, old_base, delta, sentinel_start, slots);
                }
            }
        }
        E::Map(entries) => {
            for (key, value) in entries {
                finish_lambda_replace(key, old_base, delta, sentinel_start, slots);
                finish_lambda_replace(value, old_base, delta, sentinel_start, slots);
            }
        }
    }
}

/**
 * Recursively rewrite matching sub-expressions in place.
 *
 * When `replace` returns `Some(replacement)`, the matched node is replaced directly
 * without recursing into `replacement`.
 */
pub fn replace_expr(expr: &mut EvalExpr, replace: &mut impl FnMut(&EvalExpr) -> Option<EvalExpr>) {
    if let Some(replacement) = replace(expr) {
        *expr = replacement;
        return;
    }
    use EvalExpr as E;
    let mut visit = |child: &mut E| replace_expr(child, replace);
    match expr {
        E::Column(_) | E::Literal(_) | E::Now(_) | E::ScalarSubquery(_) | E::Exists { .. } => {}
        E::Unary { operand, .. }
        | E::Cast { operand, .. }
        | E::Subcolumn { operand, .. }
        | E::IsNull(operand)
        | E::NotNull(operand) => visit(operand),
        E::Arith { left, right, .. }
        | E::Concat { left, right }
        | E::Compare { left, right, .. }
        | E::NullIf { left, right, .. }
        | E::And(left, right)
        | E::Or(left, right) => {
            visit(left);
            visit(right);
        }
        E::Logic { args, .. } | E::Coalesce(args) | E::Array(args) | E::Tuple(args) => {
            for arg in args {
                visit(arg);
            }
        }
        E::Between {
            subject, low, high, ..
        } => {
            visit(subject);
            visit(low);
            visit(high);
        }
        E::InList { subject, items, .. } => {
            visit(subject);
            for item in items {
                visit(item);
            }
        }
        E::InSubquery { subject, .. } => visit(subject),
        E::InSubqueryRow { subjects, .. } => {
            for subject in subjects {
                visit(subject);
            }
        }
        E::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            if let Some(operand) = operand {
                visit(operand);
            }
            for when in whens {
                visit(&mut when.when);
                visit(&mut when.then);
            }
            if let Some(otherwise) = else_expr {
                visit(otherwise);
            }
        }
        E::Like {
            subject,
            pattern,
            escape,
            ..
        } => {
            visit(subject);
            visit(pattern);
            if let Some(escape) = escape {
                visit(escape);
            }
        }
        E::Func { args, .. } => {
            for arg in args {
                visit(arg);
            }
        }
        E::HigherOrderFunc { args, lambdas, .. } => {
            for arg in args {
                visit(arg);
            }
            for lambda in lambdas {
                visit(&mut lambda.body);
            }
        }
        E::Map(entries) => {
            for (key, value) in entries {
                visit(key);
                visit(value);
            }
        }
    }
}

// Compile-time contract: the compiled IR must stay `Send + Sync` so a prepared
// statement can be shared immutably across query worker threads (each thread holds its
// own `&mut EvalContext`; the evaluator has no shared writable state). Adding a
// non-`Sync` field (an `Rc`, a `Cell`, or a `dyn Trait` lacking `Send + Sync`) would
// silently drop the auto-trait and break that sharing — this turns that mistake into a
// compile error right here. The closure is never called; coercing it to `fn()` is what
// forces its body (and thus the bounds) to type-check.
const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<EvalExpr>();
    assert_send_sync::<CaseWhen>();
    assert_send_sync::<InSet>();
};
