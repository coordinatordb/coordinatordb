/*!
 * The check of the aggregate states a conversion builds from bytes.
 *
 * A value of an `AggregateFunction(f, T...)` type made by a `-State` call or read from a
 * column is a state of `f`. One converted from a `String` (`CAST(hex_decode('05') AS
 * AggregateFunction(sum, UInt64))`, or a string written to such a column) is only bytes
 * until something reads it, so the planner puts a [`StateCheck`] over every such
 * conversion: it reads each state as `f`'s `-Merge` would and refuses one that is not a
 * whole state of `f`. a malformed state then fails the statement that
 * makes it, instead of every later statement that reads it back from the table.
 */

use std::sync::Arc;

use coordinator_expr::{AggregateKernel, BoundScalar, FnContext, ScalarFunction, ScalarKernel};
use coordinator_types::{ArgType, Collation, DataType, Error, Result, Value};

use super::combinator::AggregateTable;
use super::state::merge_whole_state;
use crate::registry::resolve_overload;

/**
 * The check of the states in the values of one type: the states of every
 * `AggregateFunction` the type holds, at any depth, each read by its aggregate. As a
 * scalar function of one argument of that type, it gives the argument itself, or the
 * error of its first malformed state.
 *
 * Made by [`FunctionRegistry::state_check`](crate::FunctionRegistry::state_check) for a
 * type that holds states; it is not a function SQL can call by name.
 *
 * # Examples
 *
 * ```
 * use coordinator_functions::FunctionRegistry;
 * use coordinator_types::{DataType, ErrorCode, Value};
 *
 * let reg = FunctionRegistry::builtins();
 * let ty = DataType::from_name("Array(AggregateFunction(sum, UInt64))").unwrap();
 * let check = reg.state_check(&ty).unwrap().expect("the type holds states");
 * let states = |s: &[&[u8]]| Value::Array(s.iter().map(|b| Value::AggState((*b).into())).collect());
 * assert!(check.check(&states(&[&[5, 0, 0, 0, 0, 0, 0, 0], &[]])).is_ok());
 * assert_eq!(check.check(&states(&[&[5]])).unwrap_err().error_code(), ErrorCode::FormatError);
 * ```
 */
#[derive(Debug)]
pub struct StateCheck {
    /** How the values of the type hold their states. */
    node: Arc<Node>,
}

/** Where the states are in a value of a type that holds some. */
#[derive(Debug)]
enum Node {
    /** A state of the aggregate. */
    State(Arc<dyn AggregateKernel>),
    /** NULL or a value of the inner type. */
    Nullable(Box<Node>),
    /** The elements of an array. */
    Array(Box<Node>),
    /** The elements of a tuple that hold states, by position. */
    Tuple(Box<[(usize, Node)]>),
    /** The keys and the values of a map, where they hold states. */
    Map(Option<Box<Node>>, Option<Box<Node>>),
    /** The members of a variant that hold states, by discriminator. */
    Variant(Box<[(u8, Node)]>),
}

impl StateCheck {
    /**
     * The check of the states in the values of `ty`, resolving each `AggregateFunction`
     * of `ty` in `aggregates`; `None` when `ty` holds no state (a
     * `SimpleAggregateFunction` holds plain values).
     *
     * # Errors
     *
     * `UNKNOWN_FUNCTION`, `WRONG_ARGUMENT_COUNT`, or the aggregate's argument type errors
     * for a state type no aggregate of `aggregates` makes; the planner checks state types
     * before ([`FunctionRegistry::check_state_type`](crate::FunctionRegistry::check_state_type)),
     * so a conversion never meets them here.
     */
    pub(crate) fn new(aggregates: &AggregateTable, ty: &DataType) -> Result<Option<StateCheck>> {
        Ok(node(aggregates, ty)?.map(|node| StateCheck {
            node: Arc::new(node),
        }))
    }

    /**
     * Check every state in `value`, a value of the checked type.
     *
     * # Errors
     *
     * `FORMAT_ERROR` for a state that is not one whole state of its aggregate;
     * `INTERNAL_ERROR` for a value that is not of the checked type.
     */
    pub fn check(&self, value: &Value) -> Result<()> {
        check(&self.node, value)
    }
}

/** The [`Node`] of `ty`, or `None` when its values hold no state. */
fn node(aggregates: &AggregateTable, ty: &DataType) -> Result<Option<Node>> {
    let boxed = |t: &DataType| Ok::<_, Error>(node(aggregates, t)?.map(Box::new));
    Ok(match ty {
        DataType::AggregateFunction(sig) => {
            let function = resolve_overload(aggregates, &sig.function, sig.args.len())?;
            Some(Node::State(
                function
                    .bind_state_with_params(
                        &sig.function,
                        &sig.params,
                        &sig.args,
                        Collation::Binary,
                        sig.version,
                    )?
                    .kernel,
            ))
        }
        DataType::Nullable(inner) => boxed(inner)?.map(Node::Nullable),
        DataType::Array(element) => boxed(element)?.map(Node::Array),
        DataType::Tuple(def) => {
            let mut elements = Vec::new();
            for (i, t) in def.elements.iter().enumerate() {
                if let Some(n) = node(aggregates, t)? {
                    elements.push((i, n));
                }
            }
            (!elements.is_empty()).then(|| Node::Tuple(elements.into()))
        }
        DataType::Map(def) => match (boxed(&def.key)?, boxed(&def.value)?) {
            (None, None) => None,
            (keys, values) => Some(Node::Map(keys, values)),
        },
        DataType::Variant(def) => {
            let mut members = Vec::new();
            for (d, t) in def.members.iter().enumerate() {
                if let Some(n) = node(aggregates, t)? {
                    // A variant has at most 255 members, so its discriminators fit a byte.
                    members.push((d as u8, n));
                }
            }
            (!members.is_empty()).then(|| Node::Variant(members.into()))
        }
        // No other type holds an `AggregateFunction` value: `LowCardinality` holds only
        // plain types, and a `Dynamic` or `JSON` value carries its own type, which a
        // conversion from bytes never gives a state.
        _ => None,
    })
}

/** Check the states of `value` where `node` says they are. */
fn check(node: &Node, value: &Value) -> Result<()> {
    match (node, value) {
        (Node::State(kernel), Value::AggState(bytes)) => {
            merge_whole_state(&mut *kernel.new_accumulator(), bytes)
        }
        (Node::Nullable(_), Value::Null) => Ok(()),
        (Node::Nullable(inner), v) => check(inner, v),
        (Node::Array(element), Value::Array(items)) => {
            items.iter().try_for_each(|v| check(element, v))
        }
        (Node::Tuple(elements), Value::Tuple(items)) => {
            elements.iter().try_for_each(|(i, n)| match items.get(*i) {
                Some(v) => check(n, v),
                None => Err(Error::internal(format!(
                    "a tuple of {} elements has no element {}",
                    items.len(),
                    i + 1
                ))),
            })
        }
        (Node::Map(keys, values), Value::Map(pairs)) => pairs.iter().try_for_each(|(k, v)| {
            keys.as_deref().map_or(Ok(()), |n| check(n, k))?;
            values.as_deref().map_or(Ok(()), |n| check(n, v))
        }),
        // NULL is the variant's no-member value; a member without states is not checked.
        (Node::Variant(_), Value::Null) => Ok(()),
        (Node::Variant(members), Value::Variant(held)) => {
            let (d, v) = &**held;
            members
                .iter()
                .find(|(m, _)| m == d)
                .map_or(Ok(()), |(_, n)| check(n, v))
        }
        (_, other) => Err(Error::internal(format!(
            "a value of a type holding aggregate states was expected, not {other:?}"
        ))),
    }
}

/** As a function of its one argument: the argument, its states checked. */
impl ScalarFunction for StateCheck {
    fn bind(&self, _: &str, args: &[ArgType<'_>], _: Collation) -> Result<BoundScalar> {
        let [arg] = args else {
            return Err(Error::internal(format!(
                "the state check takes one argument, not {}",
                args.len()
            )));
        };
        Ok(BoundScalar {
            return_type: arg.ty.clone(),
            kernel: Arc::new(StateCheckKernel(Arc::clone(&self.node))),
        })
    }
}

/** The kernel of a [`StateCheck`]: the argument, once its states pass. */
#[derive(Debug)]
struct StateCheckKernel(Arc<Node>);

impl ScalarKernel for StateCheckKernel {
    fn call(&self, args: &[Value], _: &mut dyn FnContext) -> Result<Value> {
        check(&self.0, &args[0])?;
        Ok(args[0].clone())
    }
}
