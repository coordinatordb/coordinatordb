/*!
 * Calls over the wrapper types at run time: [`Dispatch`] does to the values of a call
 * what [`FunctionDefaults::resolve`] does to its types, applying the default wrapper
 * rules around the computation.
 *
 * An operator or a function states its computation over plain argument types through a
 * [`KernelSource`]: given the types, it builds a kernel and names the result type. A
 * [`Dispatch`] is planned once per call from the argument types, and applies the wrapper
 * rules around the kernel on every row:
 *
 * - `LowCardinality` and the domains change nothing about the values: the kernel gets
 *   the values of the type they stand for;
 * - under the NULL default, a NULL argument gives NULL without running the kernel; when
 *   the result type cannot hold NULL (an array, a map), the kernel runs over the
 *   default value of the argument's type instead; a `NULL` (`Nullable(Nothing)`) or
 *   `Nothing` argument gives NULL whatever the values;
 * - a `Variant` argument is planned member by member: each row runs the plan of the
 *   member its value holds, and the result is tagged as the result `Variant`'s member;
 *   a row holding a member the call does not take fails with the error the member's
 *   plan gave;
 * - a `Dynamic` argument is planned on each row from the type its value holds, and the
 *   result is a `Dynamic` value, or a value of the call's fixed result type.
 */

use std::fmt;
use std::sync::{Arc, Mutex};

use crate::datatype::domain_storage;
use crate::{ArgType, DataType, DynamicResult, Error, ErrorCode, FunctionDefaults, Result, Value};

/**
 * A computation over plain argument types: the operator or function a [`Dispatch`]
 * applies the wrapper rules around.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{ArgType, DataType, Dispatch, FunctionDefaults, KernelSource, Result, Value};
 *
 * // `length` of a string: one kernel for every string type.
 * struct Length;
 *
 * impl KernelSource for Length {
 *     type Kernel = ();
 *
 *     fn build(&self, _args: &[DataType]) -> Result<((), DataType)> {
 *         Ok(((), DataType::UInt64))
 *     }
 * }
 *
 * let t = DataType::from_name("Nullable(String)").unwrap();
 * let length = Dispatch::new(Length, "length", FunctionDefaults::fixed(DataType::UInt64), &[ArgType::column(&t)]).unwrap();
 * assert_eq!(length.result_type().to_string(), "Nullable(UInt64)");
 * let run = |v: Value| length.eval(&[v], |_, args| Ok(Value::UInt64(args[0].as_bytes().unwrap().len() as u64)));
 * assert_eq!(run(Value::string("abc")).unwrap(), Value::UInt64(3));
 * assert_eq!(run(Value::Null).unwrap(), Value::Null);
 * ```
 */
pub trait KernelSource: Send + Sync + 'static {
    /** What the computation needs on every row, chosen from the types. */
    type Kernel: Send + Sync + 'static;

    /**
     * The kernel over arguments of the plain types `args`, and the type of its result.
     *
     * # Errors
     *
     * `ILLEGAL_TYPE_OF_ARGUMENT` (or another code naming the cause) when the computation
     * does not take these types.
     */
    fn build(&self, args: &[DataType]) -> Result<(Self::Kernel, DataType)>;
}

/**
 * One call planned over its argument types: the kernels of a [`KernelSource`] and the
 * wrapper rules of a [`FunctionDefaults`] around them. See the module documentation for
 * the rules.
 *
 * The result type is the one [`FunctionDefaults::resolve`] gives for the same arguments,
 * with the source's result types as the rule.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{ArgType, ArithmeticOp, DataType, Dispatch, FunctionDefaults, Value, ArithSource};
 *
 * let t = |s: &str| DataType::from_name(s).unwrap();
 * let (a, b) = (t("Variant(Int8, String)"), t("UInt8"));
 * let plus = Dispatch::new(ArithSource(ArithmeticOp::Plus), "plus", FunctionDefaults::standard(), &[ArgType::column(&a), ArgType::column(&b)]).unwrap();
 * assert_eq!(plus.result_type().to_string(), "Nullable(Int16)");
 * let run = |v: Value| plus.eval(&[v, Value::UInt64(1)], |k, args| k.apply(&args[0], &args[1]));
 * // Member 0 of the Variant is Int8 (the members sort by name), member 1 String.
 * assert_eq!(run(Value::Variant(Box::new((0, Value::Int64(-3))))).unwrap(), Value::Int64(-2));
 * assert_eq!(run(Value::Null).unwrap(), Value::Null);
 * // `plus` does not take a String: a row holding one fails.
 * assert!(run(Value::Variant(Box::new((1, Value::string("x"))))).is_err());
 * ```
 */
pub struct Dispatch<S: KernelSource> {
    source: Arc<S>,
    name: Box<str>,
    /** The argument types the call was planned for, as given. */
    arg_types: Box<[DataType]>,
    defaults: FunctionDefaults,
    shape: Shape<S::Kernel>,
    result: DataType,
}

/** What a row of a planned call does. */
enum Shape<K> {
    /** The result is NULL whatever the values: a `NULL` or `Nothing` argument. */
    Null,
    /** The kernel over the values as they are: no argument holds NULL under the NULL default. */
    Direct(K),
    /** The kernel over the values; a NULL argument gives NULL. */
    NullPropagating(K),
    /**
     * The kernel over the values; a NULL argument is replaced by `defaults[i]`, the
     * default of its type, because the result type cannot hold NULL.
     */
    NullAsDefault { kernel: K, defaults: Box<[Value]> },
    /**
     * The argument at `index` is a `Variant`: the plan of each member, by
     * discriminator, or the error of planning a member the call does not take, which
     * its rows raise. NULL rows give `missing`.
     */
    Variant {
        index: usize,
        members: Box<[Result<Member<K>>]>,
        missing: Value,
    },
    /** Some argument is `Dynamic`: each row is planned from its values' types. */
    Dynamic(DynamicShape<K>),
}

/** The plan of one `Variant` member and how its results become values of the call's result. */
struct Member<K> {
    shape: Shape<K>,
    wrap: Wrap,
}

/** How a member's result becomes a value of the call's result type. */
enum Wrap {
    /** The result type is the member's result made `Nullable`: the value as it is. */
    Plain,
    /** The result is a `Variant`, and the member's results are its member of this discriminator. */
    Tag(u8),
    /** The member's results are `Variant` values: their discriminators map to the result's by index. */
    Remap(Box<[u8]>),
}

impl Wrap {
    fn apply(&self, v: Value) -> Value {
        match (self, v) {
            (_, Value::Null) => Value::Null,
            (Wrap::Plain, v) => v,
            (Wrap::Tag(d), v) => Value::Variant(Box::new((*d, v))),
            (Wrap::Remap(map), Value::Variant(inner)) => {
                let (d, v) = *inner;
                Value::Variant(Box::new((map[d as usize], v)))
            }
            (Wrap::Remap(_), v) => v,
        }
    }
}

/** The plan of one row of `Dynamic` arguments: their types, the shape, and the result type. */
type RowPlan<K> = Arc<(Box<[DataType]>, Shape<K>, DataType)>;

/** A call over `Dynamic` arguments, planned on each row. */
struct DynamicShape<K> {
    /** The argument types, a `Dynamic` argument's replaced on each row by its value's type. */
    types: Box<[DataType]>,
    /** Whether each argument is `Dynamic`. */
    dynamic: Box<[bool]>,
    /** True when the result is the call's fixed type (`DynamicResult::Fixed`), not `Dynamic`. */
    fixed: bool,
    /** The plan of the last row's types: rows of one type in a run reuse it. */
    last: Mutex<Option<RowPlan<K>>>,
}

impl<S: KernelSource> Dispatch<S> {
    /**
     * Plan the call `name(args)` of `source` under `defaults`.
     *
     * # Errors
     *
     * Whatever the source's [`KernelSource::build`] returns for the plain argument
     * types. Over a `Variant` argument, a member the source refuses with
     * `ILLEGAL_TYPE_OF_ARGUMENT`, `TYPE_MISMATCH`, `CANNOT_CONVERT_TYPE`, or
     * `NO_COMMON_TYPE` takes no part in the result type and its rows fail with that
     * error; `ILLEGAL_TYPE_OF_ARGUMENT` is returned when the source refuses every
     * member.
     */
    pub fn new(
        source: S,
        name: &str,
        defaults: FunctionDefaults,
        args: &[ArgType<'_>],
    ) -> Result<Dispatch<S>> {
        let arg_types = args.iter().map(|a| a.ty.clone()).collect();
        let args: Vec<(DataType, bool)> = args
            .iter()
            .map(|a| (domain_storage(a.ty), a.constant))
            .collect();
        let (shape, result) = plan(&source, name, &defaults, &args)?;
        Ok(Dispatch {
            source: Arc::new(source),
            name: name.into(),
            arg_types,
            defaults,
            shape,
            result,
        })
    }

    /** The argument types the call was planned for. */
    pub fn arg_types(&self) -> &[DataType] {
        &self.arg_types
    }

    /** The type of the call's result. */
    pub fn result_type(&self) -> &DataType {
        &self.result
    }

    /** The source the call was planned from. */
    pub fn source(&self) -> &S {
        &self.source
    }

    /**
     * The kernel every row runs, when there is one: the arguments are of plain types,
     * or `Nullable` ones whose NULL gives NULL. `None` for the other shapes.
     */
    pub fn kernel(&self) -> Option<&S::Kernel> {
        match &self.shape {
            Shape::Direct(k) | Shape::NullPropagating(k) => Some(k),
            _ => None,
        }
    }

    /**
     * The call's result over the argument values `args`, one value of each argument's
     * type. `call` runs a kernel over plain values.
     *
     * # Errors
     *
     * Whatever `call` returns; for a `Variant` argument, the planning error of the
     * member the row's value holds when the call does not take it; for a `Dynamic`
     * argument, the planning errors of [`Dispatch::new`] for the types the row's
     * values hold.
     */
    pub fn eval(
        &self,
        args: &[Value],
        mut call: impl FnMut(&S::Kernel, &[Value]) -> Result<Value>,
    ) -> Result<Value> {
        self.run(&self.shape, args, &mut call)
    }

    fn run<F>(&self, shape: &Shape<S::Kernel>, args: &[Value], call: &mut F) -> Result<Value>
    where
        F: FnMut(&S::Kernel, &[Value]) -> Result<Value>,
    {
        match shape {
            Shape::Null => Ok(Value::Null),
            Shape::Direct(k) => call(k, args),
            Shape::NullPropagating(k) => {
                if args.iter().any(Value::is_null) {
                    return Ok(Value::Null);
                }
                call(k, args)
            }
            Shape::NullAsDefault { kernel, defaults } => {
                if !args.iter().any(Value::is_null) {
                    return call(kernel, args);
                }
                let filled: Vec<Value> = args
                    .iter()
                    .zip(defaults.iter())
                    .map(|(v, d)| if v.is_null() { d.clone() } else { v.clone() })
                    .collect();
                call(kernel, &filled)
            }
            Shape::Variant {
                index,
                members,
                missing,
            } => {
                let Value::Variant(held) = &args[*index] else {
                    return Ok(missing.clone());
                };
                let Some(member) = members.get(held.0 as usize) else {
                    return Ok(missing.clone());
                };
                let member = member.as_ref().map_err(Clone::clone)?;
                let mut values = args.to_vec();
                values[*index] = held.1.clone();
                Ok(member.wrap.apply(self.run(&member.shape, &values, call)?))
            }
            Shape::Dynamic(d) => self.run_dynamic(d, args, call),
        }
    }

    /** One row of a call over `Dynamic` arguments: planned from the types the values hold. */
    fn run_dynamic<F>(
        &self,
        d: &DynamicShape<S::Kernel>,
        args: &[Value],
        call: &mut F,
    ) -> Result<Value>
    where
        F: FnMut(&S::Kernel, &[Value]) -> Result<Value>,
    {
        let mut types = d.types.to_vec();
        let mut values = Vec::with_capacity(args.len());
        for (i, v) in args.iter().enumerate() {
            if !d.dynamic[i] {
                values.push(v.clone());
                continue;
            }
            match v {
                Value::Dynamic(held) => {
                    types[i] = held.0.clone();
                    values.push(held.1.clone());
                }
                // A NULL `Dynamic` value has no type: the row is NULL.
                _ => return Ok(Value::Null),
            }
        }
        let planned = self.row_plan(d, types)?;
        let (_, shape, result) = &*planned;
        let v = self.run(shape, &values, call)?;
        if d.fixed || v.is_null() {
            return Ok(v);
        }
        Ok(wrap_dynamic_result(result, v))
    }

    /** The plan of a `Dynamic` row whose arguments are of `types`: the last row's when they match. */
    fn row_plan(
        &self,
        d: &DynamicShape<S::Kernel>,
        types: Vec<DataType>,
    ) -> Result<RowPlan<S::Kernel>> {
        let mut last = d.last.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(p) = last.as_ref()
            && *p.0 == *types
        {
            return Ok(p.clone());
        }
        let args: Vec<(DataType, bool)> = types.iter().map(|t| (t.clone(), false)).collect();
        let (shape, result) = plan(&*self.source, &self.name, &self.defaults, &args)?;
        let p = Arc::new((types.into_boxed_slice(), shape, result));
        *last = Some(p.clone());
        Ok(p)
    }
}

impl<S: KernelSource> fmt::Debug for Dispatch<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Dispatch")
            .field("name", &self.name)
            .field("result", &self.result)
            .finish_non_exhaustive()
    }
}

/**
 * The plan of `name(args)` and its result type: the `Dynamic` and `Variant` rules, then
 * `LowCardinality`, in the order of `FunctionDefaults::resolve`.
 */
fn plan<S: KernelSource>(
    source: &S,
    name: &str,
    defaults: &FunctionDefaults,
    args: &[(DataType, bool)],
) -> Result<(Shape<S::Kernel>, DataType)> {
    if let Some(dynamic) = &defaults.dynamic {
        let max_types = args
            .iter()
            .filter_map(|(t, _)| match t {
                DataType::Dynamic { max_types } => Some(*max_types),
                _ => None,
            })
            .max();
        if let Some(max_types) = max_types {
            let (fixed, result) = match dynamic {
                DynamicResult::Dynamic => (false, DataType::Dynamic { max_types }),
                DynamicResult::Fixed(t) => (true, t.make_nullable()),
            };
            let shape = Shape::Dynamic(DynamicShape {
                types: args.iter().map(|(t, _)| t.clone()).collect(),
                dynamic: args
                    .iter()
                    .map(|(t, _)| matches!(t, DataType::Dynamic { .. }))
                    .collect(),
                fixed,
                last: Mutex::new(None),
            });
            return Ok((shape, result));
        }
        if let Some(i) = args
            .iter()
            .position(|(t, _)| matches!(t, DataType::Variant(_)))
        {
            return plan_variant(source, name, defaults, args, i);
        }
    }

    if !defaults.low_cardinality {
        let types: Vec<DataType> = args.iter().map(|(t, _)| t.clone()).collect();
        return plan_without_low_cardinality(source, defaults, &types);
    }
    let has_low_cardinality = args
        .iter()
        .any(|(t, _)| matches!(t, DataType::LowCardinality(_)));
    let full_low_cardinality = args
        .iter()
        .filter(|(t, c)| !c && matches!(t, DataType::LowCardinality(_)))
        .count();
    let full_ordinary = args
        .iter()
        .filter(|(t, c)| !c && !matches!(t, DataType::LowCardinality(_)))
        .count();
    let types: Vec<DataType> = args
        .iter()
        .map(|(t, _)| t.remove_low_cardinality_recursive())
        .collect();
    let (shape, result) = plan_without_low_cardinality(source, defaults, &types)?;
    if has_low_cardinality
        && full_low_cardinality <= 1
        && full_ordinary == 0
        && result.can_be_inside_low_cardinality()
    {
        return Ok((shape, DataType::LowCardinality(Arc::new(result))));
    }
    Ok((shape, result))
}

/** The `Nothing` and NULL rules around the kernel of `args`. */
fn plan_without_low_cardinality<S: KernelSource>(
    source: &S,
    defaults: &FunctionDefaults,
    args: &[DataType],
) -> Result<(Shape<S::Kernel>, DataType)> {
    if defaults.nothing && args.iter().any(|t| matches!(t, DataType::Nothing)) {
        return Ok((Shape::Null, DataType::Nothing));
    }
    if defaults.nulls {
        if args.iter().any(DataType::is_only_null) {
            return Ok((Shape::Null, DataType::Nullable(Arc::new(DataType::Nothing))));
        }
        if args.iter().any(DataType::is_nullable) {
            let inner: Vec<DataType> = args.iter().map(|t| t.remove_nullable().clone()).collect();
            let (kernel, t) = source.build(&inner)?;
            let result = t.make_nullable();
            if holds_null(&result) {
                return Ok((Shape::NullPropagating(kernel), result));
            }
            let defaults = inner.iter().map(DataType::default_value).collect();
            return Ok((Shape::NullAsDefault { kernel, defaults }, result));
        }
    }
    let (kernel, result) = source.build(args)?;
    Ok((Shape::Direct(kernel), result))
}

/**
 * The plan over the `Variant` argument at `index`: each member planned in its place.
 * One result type (up to `Nullable`) gives that type made `Nullable`; several give a
 * `Variant` of them.
 */
fn plan_variant<S: KernelSource>(
    source: &S,
    name: &str,
    defaults: &FunctionDefaults,
    args: &[(DataType, bool)],
    index: usize,
) -> Result<(Shape<S::Kernel>, DataType)> {
    let DataType::Variant(def) = &args[index].0 else {
        unreachable!("the caller passes the index of a Variant")
    };
    let mut planned: Vec<Result<(Shape<S::Kernel>, DataType)>> =
        Vec::with_capacity(def.members.len());
    for member in def.members.iter() {
        let mut alternative = args.to_vec();
        // A member's values are the rows of the variant, never a constant.
        alternative[index] = (member.clone(), false);
        match plan(source, name, defaults, &alternative) {
            Ok((shape, t)) => planned.push(Ok((shape, t.remove_low_cardinality().clone()))),
            Err(e)
                if matches!(
                    e.error_code(),
                    ErrorCode::IllegalTypeOfArgument
                        | ErrorCode::TypeMismatch
                        | ErrorCode::CannotConvertType
                        | ErrorCode::NoCommonType
                ) =>
            {
                planned.push(Err(e))
            }
            Err(e) => return Err(e),
        }
    }
    let Some(first) = planned.iter().flatten().map(|(_, t)| t).next() else {
        let names: Vec<String> = def.members.iter().map(|m| m.to_string()).collect();
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!(
                "None of the Variant alternatives ({}) are compatible with function '{name}'",
                names.join(", ")
            ),
        ));
    };
    let common = first.remove_nullable().clone();
    let result = if planned
        .iter()
        .flatten()
        .all(|(_, t)| *t.remove_nullable() == common)
    {
        common.make_nullable()
    } else {
        let mut members: Vec<DataType> = Vec::new();
        for (_, t) in planned.iter().flatten() {
            match t {
                DataType::Variant(inner) => members.extend(inner.members.iter().cloned()),
                t => members.push(t.remove_nullable().clone()),
            }
        }
        DataType::variant(members)?
    };
    let result_def = match &result {
        DataType::Variant(def) => Some(def.clone()),
        _ => None,
    };
    let discriminator = |t: &DataType| -> u8 {
        let def = result_def.as_ref().expect("a Variant result");
        def.discriminator(t)
            .expect("every member result is a member of the result")
    };
    let members = planned
        .into_iter()
        .map(|p| {
            p.map(|(shape, t)| {
                let wrap = match (&result_def, t.remove_nullable()) {
                    (None, _) => Wrap::Plain,
                    (Some(_), DataType::Variant(inner)) => {
                        Wrap::Remap(inner.members.iter().map(discriminator).collect())
                    }
                    (Some(_), t) => Wrap::Tag(discriminator(t)),
                };
                Member { shape, wrap }
            })
        })
        .collect();
    let missing = if holds_null(&result) {
        Value::Null
    } else {
        result.default_value()
    };
    Ok((
        Shape::Variant {
            index,
            members,
            missing,
        },
        result,
    ))
}

/**
 * Wrap a non-NULL row result into `Value::Dynamic` while preserving the `Dynamic`
 * invariant that its held type is never `Nullable`, `Variant`, `Dynamic`, or `Geometry`.
 */
fn wrap_dynamic_result(result: &DataType, v: Value) -> Value {
    if v.is_null() {
        return Value::Null;
    }
    if matches!(v, Value::Dynamic(_)) {
        return v;
    }
    if let DataType::Variant(def) = result.storage_type()
        && let Value::Variant(inner) = v
    {
        let (discriminator, value) = *inner;
        if let Some(member) = def.members.get(discriminator as usize) {
            return wrap_dynamic_result(member, value);
        }
        return Value::Null;
    }
    Value::Dynamic(Box::new((
        result.remove_low_cardinality().remove_nullable().clone(),
        v,
    )))
}

/** True when a value of `t` can be NULL: `Nullable`, `LowCardinality(Nullable)`, `Variant`, `Dynamic`. */
fn holds_null(t: &DataType) -> bool {
    t.is_nullable_or_lc_nullable()
        || matches!(
            t.remove_low_cardinality(),
            DataType::Variant(_) | DataType::Dynamic { .. }
        )
        || matches!(t, DataType::Geo(crate::GeoKind::Geometry))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ArithSource, ArithmeticOp};

    #[test]
    fn dynamic_dispatch_unwraps_variant_results_to_concrete_member_types() {
        let dyn_ty = DataType::from_name("Dynamic").unwrap();
        let var_ty = DataType::from_name("Variant(Float64, Int8)").unwrap();
        let plus = ArithSource::dispatch(
            ArithmeticOp::Plus,
            ArgType::column(&dyn_ty),
            ArgType::column(&var_ty),
        )
        .unwrap();
        assert_eq!(plus.result_type(), &dyn_ty);

        // Variant(Float64, Int8) sorts members alphabetically: 0 = Float64, 1 = Int8.
        let lhs = Value::Dynamic(Box::new((DataType::Int8, Value::Int64(5))));
        let rhs_float = Value::Variant(Box::new((0, Value::Float64(1.5))));
        let got_float = plus.apply(&[lhs.clone(), rhs_float]).unwrap();
        assert_eq!(
            got_float,
            Value::Dynamic(Box::new((DataType::Float64, Value::Float64(6.5))))
        );

        let rhs_int = Value::Variant(Box::new((1, Value::Int64(3))));
        let got_int = plus.apply(&[lhs.clone(), rhs_int]).unwrap();
        assert_eq!(
            got_int,
            Value::Dynamic(Box::new((DataType::Int16, Value::Int64(8))))
        );

        assert_eq!(plus.apply(&[lhs, Value::Null]).unwrap(), Value::Null);
    }
}
