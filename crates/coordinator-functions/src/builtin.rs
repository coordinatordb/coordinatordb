/*!
 * What every built-in scalar function shares: how its type rule and its computation
 * become the [`ScalarFunction`] the registry hands out.
 *
 * A built-in states two things through [`Builtin`]: which of the engine's default
 * wrapper rules it follows ([`FunctionDefaults`]), and, for plain argument types, the
 * type of its result and a [`Body`] that computes it. [`scalar`] wraps it: binding a
 * call plans a [`Dispatch`] over the call's argument types, so `Nullable`,
 * `LowCardinality`, `Variant`, and `Dynamic` arguments get the same treatment as the
 * operators', and the bound kernel runs the body inside that plan on every row. A body
 * therefore sees values of the plain types it was built for (and NULL only when the
 * function turns the NULL default off).
 *
 * A body is built per call and captures what it needs from the types, so the work of
 * choosing by type is done once: `abs` over `Int8` and over `Decimal(9, 2)` are two
 * different closures.
 */

use std::fmt;
use std::sync::Arc;

use coordinator_columns::{Column, ColumnBuffer};
use coordinator_expr::{
    BoundHigherOrder, BoundLambda, BoundScalar, EvalContext, FnContext, HigherOrderArg,
    LambdaBinder, ScalarFunction, ScalarKernel,
};
use coordinator_types::{
    ArgType, Collation, DataType, Dispatch, FunctionDefaults, KernelSource, Result, Value,
};

/**
 * The computation of a call over values of the plain types it was built for: the
 * argument values in order, and the connection's context (clock, RNG, counters, the
 * session context).
 */
pub(crate) type Body = Box<dyn Fn(&[Value], &mut dyn FnContext) -> Result<Value> + Send + Sync>;

/** A [`Builtin::defaults`] as a plain function: the wrapper rules of a call. */
pub(crate) type DefaultsFn = fn(&Call, &[ArgType<'_>]) -> FunctionDefaults;

/** A [`Builtin::build`] as a plain function: the body and result type of a call. */
pub(crate) type BuildFn = fn(&Call, &[DataType]) -> Result<(Body, DataType)>;

/** A bound higher-order computation over ordinary values and deferred lambda bodies. */
pub(crate) type HigherBody = Box<
    dyn Fn(&[Value], &[BoundLambda], &[Value], &mut dyn EvalContext) -> Result<Value> + Send + Sync,
>;

/** A function that binds value argument types and invokes the planner for typed lambdas. */
pub(crate) type HigherBuildFn =
    fn(&Call, &[HigherOrderArg<'_>], &mut dyn LambdaBinder) -> Result<(HigherBody, DataType)>;

/**
 * A body that does not need the context: `body(|args| Ok(args[0].clone()))` is the body
 * of a function that returns its argument.
 */
pub(crate) fn body(f: impl Fn(&[Value]) -> Result<Value> + Send + Sync + 'static) -> Body {
    Box::new(move |args, _| f(args))
}

/**
 * What a call knows when it is planned, beyond its argument types: the name it was
 * called by (functions registered under several names report errors with the one
 * used), the collation of its string arguments, and the value of each constant
 * argument the planner computed.
 */
#[derive(Debug, Clone)]
pub(crate) struct Call {
    /** The function's name as the statement spelled it. */
    pub name: Box<str>,
    /** The collation the call's string comparisons use. */
    pub collation: Collation,
    /** The value of each argument that is a constant the planner computed, by position. */
    pub constants: Box<[Option<Value>]>,
    /** Whether each argument is constant, including one whose value was not folded. */
    pub constant: Box<[bool]>,
}

impl Call {
    /** The value of argument `i` when it is a constant the planner computed. */
    pub fn constant(&self, i: usize) -> Option<&Value> {
        self.constants.get(i).and_then(Option::as_ref)
    }

    /** Whether argument `i` is constant, even when its value was not folded. */
    pub fn is_constant(&self, i: usize) -> bool {
        self.constant.get(i).copied().unwrap_or(false)
    }
}

/**
 * A built-in scalar function: its wrapper rules and its computation over plain types.
 *
 * `build` is called once per planned call, and again at run time for each new type a
 * `Dynamic` argument holds, so it must not depend on anything but its arguments.
 */
pub(crate) trait Builtin: Send + Sync + 'static {
    /**
     * Which of the engine's default wrapper rules the call `args` follows; the standard
     * ones unless the function says otherwise.
     */
    fn defaults(&self, _call: &Call, _args: &[ArgType<'_>]) -> FunctionDefaults {
        FunctionDefaults::standard()
    }

    /**
     * The body of the call over arguments of the plain types `args` (the types the
     * defaults leave), and the type of its result.
     *
     * # Errors
     *
     * `ILLEGAL_TYPE_OF_ARGUMENT` for a type the function does not take, or the error of
     * another cause the function documents.
     */
    fn build(&self, call: &Call, args: &[DataType]) -> Result<(Body, DataType)>;

    /** Whether two calls with the same arguments give the same result; see [`ScalarFunction::deterministic`]. */
    fn deterministic(&self) -> bool {
        true
    }

    /**
     * Whether a zero-argument call returns the same value for every row of a single statement,
     * allowing [`Bound::call_block`] to emit an O(1) constant column even when `deterministic`
     * is `false` (for example `current_database`, `current_user`, `version`, `uptime`, `host_name`).
     */
    fn statement_constant(&self) -> bool {
        self.deterministic()
    }

    /** The element type of a set-returning built-in, or `None` for an ordinary scalar. */
    fn set_returning_element(&self, _result: &DataType) -> Option<DataType> {
        None
    }

    /** Whether constant arguments may be folded; see [`ScalarFunction::allow_constant_folding`]. */
    fn allow_constant_folding(&self) -> bool {
        true
    }

    /** A type-level constant result; see [`ScalarFunction::constant_value`]. */
    fn constant_value(&self, args: &[ArgType<'_>]) -> Option<Value> {
        let _ = args;
        None
    }
}

/** The registry's handle of the built-in `f`. */
pub(crate) fn scalar(f: impl Builtin) -> Arc<dyn ScalarFunction> {
    Arc::new(Scalar(Arc::new(f)))
}

/** A [`Builtin`] as a [`ScalarFunction`]. */
struct Scalar<F>(Arc<F>);

impl<F> fmt::Debug for Scalar<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(std::any::type_name::<F>())
    }
}

impl<F: Builtin> ScalarFunction for Scalar<F> {
    fn bind(&self, name: &str, args: &[ArgType<'_>], collation: Collation) -> Result<BoundScalar> {
        let call = Call {
            name: name.into(),
            collation,
            constants: args.iter().map(|a| a.value.cloned()).collect(),
            constant: args.iter().map(|a| a.constant).collect(),
        };
        let defaults = self.0.defaults(&call, args);
        let dispatch = Dispatch::new(
            Source {
                f: self.0.clone(),
                call,
            },
            name,
            defaults,
            args,
        )?;
        Ok(BoundScalar {
            return_type: dispatch.result_type().clone(),
            kernel: Arc::new(Bound(dispatch)),
        })
    }

    fn deterministic(&self) -> bool {
        self.0.deterministic()
    }

    fn set_returning_element(&self, result: &DataType) -> Option<DataType> {
        self.0.set_returning_element(result)
    }

    fn allow_constant_folding(&self) -> bool {
        self.0.allow_constant_folding()
    }

    fn constant_value(&self, args: &[ArgType<'_>]) -> Option<Value> {
        self.0.constant_value(args)
    }
}

/** The registry handle of a built-in with an additional higher-order binding rule. */
pub(crate) fn scalar_higher(f: impl Builtin, higher: HigherBuildFn) -> Arc<dyn ScalarFunction> {
    Arc::new(HigherScalar(Arc::new(f), higher))
}

struct HigherScalar<F>(Arc<F>, HigherBuildFn);

impl<F> fmt::Debug for HigherScalar<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(std::any::type_name::<F>())
    }
}

impl<F: Builtin> ScalarFunction for HigherScalar<F> {
    fn bind(&self, name: &str, args: &[ArgType<'_>], collation: Collation) -> Result<BoundScalar> {
        Scalar(self.0.clone()).bind(name, args, collation)
    }

    fn bind_higher_order(
        &self,
        name: &str,
        args: &[HigherOrderArg<'_>],
        collation: Collation,
        binder: &mut dyn LambdaBinder,
    ) -> Result<BoundHigherOrder> {
        let call = Call {
            name: name.into(),
            collation,
            constants: args
                .iter()
                .map(|arg| match arg {
                    HigherOrderArg::Value(arg) => arg.value.cloned(),
                    HigherOrderArg::Lambda { .. } => None,
                })
                .collect(),
            constant: args
                .iter()
                .map(|arg| match arg {
                    HigherOrderArg::Value(arg) => arg.constant,
                    HigherOrderArg::Lambda { .. } => false,
                })
                .collect(),
        };
        let (body, return_type) = (self.1)(&call, args, binder)?;
        Ok(BoundHigherOrder {
            return_type,
            kernel: Arc::new(BoundHigher {
                body,
                name: call.name,
                types: args
                    .iter()
                    .map(|arg| match arg {
                        HigherOrderArg::Value(value) => Some(value.ty.clone()),
                        HigherOrderArg::Lambda { .. } => None,
                    })
                    .collect(),
                collation,
            }),
        })
    }

    fn deterministic(&self) -> bool {
        self.0.deterministic()
    }

    fn set_returning_element(&self, result: &DataType) -> Option<DataType> {
        self.0.set_returning_element(result)
    }

    fn allow_constant_folding(&self) -> bool {
        self.0.allow_constant_folding()
    }

    fn constant_value(&self, args: &[ArgType<'_>]) -> Option<Value> {
        self.0.constant_value(args)
    }
}

struct BoundHigher {
    body: HigherBody,
    name: Box<str>,
    types: Box<[Option<DataType>]>,
    collation: Collation,
}

impl fmt::Debug for BoundHigher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HigherBody")
    }
}

impl coordinator_expr::HigherOrderKernel for BoundHigher {
    fn signature(&self) -> Option<(&str, &[Option<DataType>], Collation)> {
        Some((&self.name, &self.types, self.collation))
    }

    fn call(
        &self,
        args: &[Value],
        lambdas: &[BoundLambda],
        regs: &[Value],
        ctx: &mut dyn EvalContext,
    ) -> Result<Value> {
        (self.body)(args, lambdas, regs, ctx)
    }
}

/** The built-in and its call, as the [`KernelSource`] a [`Dispatch`] plans from. */
struct Source<F> {
    f: Arc<F>,
    call: Call,
}

impl<F: Builtin> KernelSource for Source<F> {
    type Kernel = Body;

    fn build(&self, args: &[DataType]) -> Result<(Body, DataType)> {
        self.f.build(&self.call, args)
    }
}

/** A bound call: the plan the kernel runs on every row. */
struct Bound<F: Builtin>(Dispatch<Source<F>>);

impl<F: Builtin> fmt::Debug for Bound<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl<F: Builtin> coordinator_expr::SliceLength for Bound<F> {
    fn row_length(&self, args: &[Value]) -> Result<Value> {
        crate::scalar::string::substring_length(&self.0.source().call, args)
    }

    fn block_lengths(&self, args: &[Column]) -> Result<Column> {
        crate::scalar::string::substring_block(
            &self.0.source().call,
            self.0.arg_types(),
            args,
            &DataType::UInt64,
        )?
        .ok_or_else(|| coordinator_types::Error::internal("expected a bound byte slice"))
    }
}

impl<F: Builtin> ScalarKernel for Bound<F> {
    fn signature(&self) -> Option<(&str, &[DataType], Collation)> {
        let call = &self.0.source().call;
        Some((&call.name, self.0.arg_types(), call.collation))
    }

    fn slice_length(&self) -> Option<&dyn coordinator_expr::SliceLength> {
        let call = &self.0.source().call;
        let types = self.0.arg_types();
        (call.name.eq_ignore_ascii_case("substring")
            && types.first() == Some(&DataType::String)
            && types[1..].iter().all(crate::signature::is_native_number))
        .then_some(self)
    }

    fn byte_sum(&self, source: &Column, lengths: bool) -> Result<Option<u64>> {
        crate::scalar::string::byte_sum(&self.0.source().call, self.0.arg_types(), source, lengths)
    }

    fn result_type(&self) -> Option<&DataType> {
        Some(self.0.result_type())
    }

    fn call(&self, args: &[Value], ctx: &mut dyn FnContext) -> Result<Value> {
        self.0.eval(args, |body, values| body(values, ctx))
    }

    fn call_block(
        &self,
        args: &[Column],
        rows: usize,
        ty: &DataType,
        ctx: &mut dyn FnContext,
    ) -> Result<Column> {
        // These byte transforms depend only on the first string when the remaining
        // arguments are constants. A gather can reference each converted phase.
        if matches!(
            self.0.source().call.name.as_ref(),
            "to_fixed_string" | "right" | "lower" | "upper"
        ) && args[0].data_type() == &DataType::String
            && args[1..].iter().all(|c| c.constant_value().is_some())
        {
            let mut output = ColumnBuffer::new(ty);
            let mut values = vec![Value::Null];
            values.extend(
                args[1..]
                    .iter()
                    .map(|c| c.constant_value().expect("constant argument").clone()),
            );
            let mut convert = |bytes: &[u8]| {
                values[0] = Value::string(bytes);
                let index = output.len() as u32;
                output.push(self.call(&values, ctx)?)?;
                Ok(index)
            };
            if let Some((buffer, coordinator_columns::RowSelection::Indices(indices))) =
                args[0].buffer()
                && let Some(ranges) = indices.repeated_ranges()
            {
                // Keep the same repetitions through nested string functions.
                // Later consumers can evaluate each transformed range once.
                let view = buffer.view();
                let mut mapped = Vec::with_capacity(ranges.len());
                let mut start = 0;
                for (range, repeats) in ranges {
                    if *repeats == 0 || range.is_empty() {
                        continue;
                    }
                    for row in range.clone() {
                        convert(view.as_bytes(row as usize).expect("string input"))?;
                    }
                    let end = start + (range.end - range.start);
                    mapped.push((start..end, *repeats));
                    start = end;
                }
                return Ok(Column::new(Arc::new(output))
                    .selected(coordinator_columns::RowSelection::repeated(mapped)));
            }
            if let Some(indices) = args[0].map_string_cycles(|_, bytes| convert(bytes))? {
                return Ok(Column::new(Arc::new(output))
                    .selected(coordinator_columns::RowSelection::indices(indices)));
            }
        }
        if let Some(column) =
            crate::block::call(&self.0.source().call, self.0.arg_types(), args, ty, ctx)?
        {
            return Ok(column);
        }
        if args.is_empty() && self.0.source().f.statement_constant() {
            return Ok(Column::constant(ty.clone(), self.call(&[], ctx)?, rows));
        }
        let mut output = ColumnBuffer::new(ty);
        output.reserve(rows);
        let mut values = vec![Value::Null; args.len()];
        for row in 0..rows {
            for (value, column) in values.iter_mut().zip(args) {
                *value = column.value(row)?;
            }
            output.push(self.call(&values, ctx)?)?;
        }
        Ok(Column::new(Arc::new(output)))
    }
}

/**
 * A built-in from a function pointer pair: `defaults` and `build`, for the many
 * functions that need no state of their own.
 */
pub(crate) struct Simple {
    pub defaults: DefaultsFn,
    pub build: BuildFn,
    pub deterministic: bool,
}

impl Builtin for Simple {
    fn defaults(&self, call: &Call, args: &[ArgType<'_>]) -> FunctionDefaults {
        (self.defaults)(call, args)
    }

    fn build(&self, call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
        (self.build)(call, args)
    }

    fn deterministic(&self) -> bool {
        self.deterministic
    }
}

/** The standard defaults, for [`Simple::defaults`]. */
pub(crate) fn standard(_: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
    FunctionDefaults::standard()
}

/**
 * The registry's handle of a deterministic function with the standard defaults whose
 * body and result type `build` gives.
 */
pub(crate) fn standard_scalar(build: BuildFn) -> Arc<dyn ScalarFunction> {
    scalar(Simple {
        defaults: standard,
        build,
        deterministic: true,
    })
}

/**
 * The registry's handle of a deterministic function with the defaults `defaults` gives
 * and the body and result type `build` gives.
 */
pub(crate) fn scalar_with(defaults: DefaultsFn, build: BuildFn) -> Arc<dyn ScalarFunction> {
    scalar(Simple {
        defaults,
        build,
        deterministic: true,
    })
}

/** The higher-order counterpart of [`scalar_with`], sharing one registration handle. */
pub(crate) fn higher_scalar_with(
    defaults: DefaultsFn,
    build: BuildFn,
    higher: HigherBuildFn,
) -> Arc<dyn ScalarFunction> {
    scalar_higher(
        Simple {
            defaults,
            build,
            deterministic: true,
        },
        higher,
    )
}
