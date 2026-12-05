/*!
 * The static types of bound expressions: [`Bound`] pairs a compiled [`EvalExpr`]
 * with its the engine [`DataType`], computed bottom-up while the binder lowers the
 * expression, with whether its value is the same for every row and, for a constant
 * whose value the planner knows (a literal, or a conversion of one), that value.
 *
 * A type rule that fails fails the binding: a statement whose expressions are not
 * well typed does not plan.
 */

use coordinator_expr::EvalExpr;
use coordinator_types::{ArgType, DataType, Value};

/**
 * A bound expression: the compiled expression the executor evaluates, its static
 * type, whether its value is the same for every row of the statement (a literal, or a
 * deterministic function of constants), and the value itself when the planner knows
 * it. The type rules of some functions read the constness (a constant argument does
 * not make a result `LowCardinality`) or the value (`to_datetime(x, 'UTC')` takes its
 * zone from it).
 *
 * # Examples
 *
 * ```
 * use coordinator_plan::Bound;
 * use coordinator_types::{DataType, Value};
 *
 * let one = Bound::known(Value::UInt64(1), DataType::UInt8);
 * assert!(one.constant);
 * assert_eq!(one.ty.to_string(), "UInt8");
 * assert_eq!(one.arg().value, Some(&Value::UInt64(1)));
 * ```
 */
#[derive(Debug, Clone)]
pub struct Bound {
    /** The compiled expression. */
    pub expr: EvalExpr,
    /** Its static type. */
    pub ty: DataType,
    /** Whether its value is the same for every row of the statement. */
    pub constant: bool,
    /** The value of a constant the planner knows; `None` otherwise. */
    pub value: Option<Value>,
}

impl Bound {
    /** A bound expression whose value may differ between rows. */
    pub fn new(expr: EvalExpr, ty: DataType) -> Bound {
        Bound {
            expr,
            ty,
            constant: false,
            value: None,
        }
    }

    /** A bound constant of the type `ty` whose value the planner does not compute. */
    pub fn constant(expr: EvalExpr, ty: DataType) -> Bound {
        Bound {
            expr,
            ty,
            constant: true,
            value: None,
        }
    }

    /** The constant `value` of the type `ty`, as a literal. */
    pub fn known(value: Value, ty: DataType) -> Bound {
        Bound {
            expr: EvalExpr::Literal(value.clone()),
            ty,
            constant: true,
            value: Some(value),
        }
    }

    /** The bound expression `expr` of the type `ty`, constant when `constant`. */
    pub fn with_constness(expr: EvalExpr, ty: DataType, constant: bool) -> Bound {
        Bound {
            expr,
            ty,
            constant,
            value: None,
        }
    }

    /** This expression as an argument of a type rule: its type, constness, and known value. */
    pub fn arg(&self) -> ArgType<'_> {
        ArgType {
            ty: &self.ty,
            constant: self.constant,
            value: self.value.as_ref(),
        }
    }
}

/** The arguments of a type rule over `args`, in order (see [`Bound::arg`]). */
pub(crate) fn arg_types(args: &[Bound]) -> Vec<ArgType<'_>> {
    args.iter().map(Bound::arg).collect()
}

/** Whether every one of `args` is constant (true for none). */
pub(crate) fn all_constant<'b>(args: impl IntoIterator<Item = &'b Bound>) -> bool {
    args.into_iter().all(|a| a.constant)
}

/** The compiled expressions of `bound`, in order, without their types. */
pub(crate) fn exprs(bound: Vec<Bound>) -> Vec<EvalExpr> {
    bound.into_iter().map(|b| b.expr).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_known_constant_is_a_literal_and_an_argument_with_its_value() {
        let b = Bound::known(Value::Int64(-1), DataType::Int8);
        assert!(matches!(b.expr, EvalExpr::Literal(Value::Int64(-1))));
        let arg = b.arg();
        assert!(arg.constant);
        assert_eq!(arg.ty, &DataType::Int8);
        assert_eq!(arg.value, Some(&Value::Int64(-1)));
    }

    #[test]
    fn a_column_is_not_constant() {
        let b = Bound::new(EvalExpr::Column(0), DataType::String);
        assert!(!b.constant && b.value.is_none());
        assert!(all_constant([&Bound::known(
            Value::Null,
            DataType::Nothing.make_nullable()
        )]));
        assert!(!all_constant([&b]));
    }
}
