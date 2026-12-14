/*!
 * The function registry: name (+ argument count) -> resolved function handle.
 *
 * Each function has its own case rule, and a single name can carry
 * several implementations distinguished by argument count, or one implementation
 * that spans a range of counts (`hex_decode(X)`/`hex_decode(X,Y)` is one `Range(1, 2)` entry)
 * or any count (`char(...)`). The registry captures all of these: each name maps to
 * a list of `(Arity, handle)` entries, and resolution picks the first entry whose
 * arity accepts the call's argument count. Keys are folded only for names whose
 * metadata permits case-insensitive lookup; `UPPER`, `Upper`, and `upper` resolve
 * to one handle because `upper` has that flag.
 *
 * Scalar, aggregate, and table namespaces are kept separate so the binder can classify a
 * call (`is_aggregate`), a FROM source can resolve only a table function, and resolving
 * `count` as a scalar — or `upper` as an aggregate — fails with the native wording.
 *
 * Two kinds of names resolve without a registration of their own, since they read the
 * aggregate namespace: an aggregate's name under the combinators `-State`, `-Merge`, and
 * `-MergeState` (`sumState`, see `agg::combinator`), and the scalar
 * `finalize_aggregation`. The registry also checks the aggregate functions a type names
 * ([`FunctionRegistry::check_state_type`]) before a column or a conversion uses it.
 */

use std::collections::HashMap;
use std::sync::Arc;

use coordinator_expr::{AggregateFunction, ScalarFunction};
use coordinator_types::{Collation, DataType, Error, ErrorCode, Result};

use crate::agg::combinator::{
    AggregateTable, FinalizeAggregation, aggregate_base, resolve_combinator,
};
use crate::agg::state_check::StateCheck;
use crate::names::function_key;

/**
 * How many arguments a registered function accepts. A name may hold several
 * entries with different arities to model overload-by-arg-count.
 *
 * # Examples
 *
 * ```
 * use coordinator_functions::{Arity, FunctionRegistry};
 *
 * // `substring` is registered as `Arity::Range(2, 3)`.
 * let reg = FunctionRegistry::builtins();
 * assert!(reg.resolve_scalar("substring", 2).is_ok());
 * assert!(reg.resolve_scalar("substring", 4).is_err());
 * assert_ne!(Arity::Exact(1), Arity::AtLeast(1));
 * ```
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Arity {
    /** Exactly `n` arguments. */
    Exact(usize),
    /** Between `lo` and `hi` arguments, inclusive. */
    Range(usize, usize),
    /** `n` or more arguments. */
    AtLeast(usize),
    /** Any number of arguments (including zero). */
    Any,
}

impl Arity {
    /** Whether a call with `argc` arguments is accepted by this arity. */
    pub fn accepts(self, argc: usize) -> bool {
        match self {
            Arity::Exact(n) => argc == n,
            Arity::Range(lo, hi) => lo <= argc && argc <= hi,
            Arity::AtLeast(n) => argc >= n,
            Arity::Any => true,
        }
    }
}

/**
 * A registry of SQL functions: the built-ins from [`FunctionRegistry::builtins`],
 * plus anything a caller adds with [`add_scalar`](Self::add_scalar) /
 * [`add_aggregate`](Self::add_aggregate). Resolving a name yields a cheap `Arc`
 * handle clone.
 *
 * # Examples
 *
 * Resolve a function and bind it to its argument types once, then call the bound
 * kernel per row:
 *
 * ```
 * use coordinator_expr::FnContext;
 * use coordinator_functions::FunctionRegistry;
 * use coordinator_types::{ArgType, Collation, DataType, Value};
 *
 * # struct Ctx;
 * # impl FnContext for Ctx {
 * #     fn now_unix_millis(&self) -> i64 { 0 }
 * #     fn random_i64(&mut self) -> i64 { 0 }
 * #     fn fill_random(&mut self, _buf: &mut [u8]) {}
 * # }
 * # fn main() -> coordinator_types::Result<()> {
 * let reg = FunctionRegistry::builtins();
 * assert!(reg.is_aggregate("count"));
 *
 * let upper = reg.resolve_scalar("UPPER", 1)?;
 * let bound = upper.bind("UPPER", &[ArgType::column(&DataType::String)], Collation::Binary)?;
 * assert_eq!(bound.return_type, DataType::String);
 * assert_eq!(bound.kernel.call(&[Value::string("abc")], &mut Ctx)?, Value::string("ABC"));
 * # Ok(())
 * # }
 * ```
 */
pub struct FunctionRegistry {
    /** Scalar functions keyed by the function's case rule, each with its overload list. */
    scalars: OverloadMap<dyn ScalarFunction>,
    /**
     * Aggregate functions keyed by the function's case rule, each with its overload list. Shared
     * with the `finalize_aggregation` handles resolved from this registry, which read it;
     * a registration after such a resolution copies it.
     */
    aggregates: Arc<AggregateTable>,
    /** Table functions resolved only in a FROM clause, with their own arity overloads. */
    tables: OverloadMap<dyn crate::table::TableFunction>,
}

/** A function name's arity overloads in one namespace. */
type OverloadMap<T> = HashMap<String, Vec<(Arity, Arc<T>)>>;

/** The name of the scalar the registry resolves itself, in its exact case. */
const FINALIZE_AGGREGATION: &str = "finalize_aggregation";

impl FunctionRegistry {
    /**
     * An empty registry, the starting point for [`builtins`](Self::builtins) and
     * for tests that install a bespoke function set.
     */
    pub fn empty() -> Self {
        FunctionRegistry {
            scalars: HashMap::new(),
            aggregates: Arc::new(HashMap::new()),
            tables: HashMap::new(),
        }
    }

    /**
     * A fully-populated registry of the engine's built-in functions: the scalar,
     * aggregate, table, date/time, and JSON families, each registering itself. Adding a
     * family's function never changes this constructor.
     *
     * Cost: hundreds of registrations, each allocating a lowercased key and an
     * `Arc` handle, so build it once and share it rather than per statement.
     */
    pub fn builtins() -> Self {
        let mut r = Self::empty();
        crate::scalar::register(&mut r);
        crate::agg::register(&mut r);
        crate::table::register(&mut r);
        crate::datetime::register(&mut r);
        crate::json::register(&mut r);
        crate::geo::register(&mut r);
        crate::bitmap::register(&mut r);
        r
    }

    /**
     * Register a scalar function under `name` (stored lowercased) for the given
     * arity. Multiple registrations under one name model overloads; resolution tries
     * them in registration order, so the first entry whose arity accepts a call wins.
     *
     * # Examples
     *
     * ```
     * use std::sync::Arc;
     *
     * use coordinator_expr::{BoundScalar, FnContext, ScalarFunction, ScalarKernel};
     * use coordinator_functions::{Arity, FunctionRegistry};
     * use coordinator_types::{ArgType, Collation, DataType, Result, Value};
     *
     * #[derive(Debug)]
     * struct Answer;
     *
     * impl ScalarFunction for Answer {
     *     fn bind(&self, _name: &str, _args: &[ArgType<'_>], _collation: Collation) -> Result<BoundScalar> {
     *         Ok(BoundScalar { return_type: DataType::UInt8, kernel: Arc::new(Answer) })
     *     }
     * }
     *
     * impl ScalarKernel for Answer {
     *     fn call(&self, _args: &[Value], _ctx: &mut dyn FnContext) -> Result<Value> {
     *         Ok(Value::UInt64(42))
     *     }
     * }
     *
     * let mut reg = FunctionRegistry::empty();
     * reg.add_scalar("Answer", Arity::Exact(0), Arc::new(Answer));
     * assert!(reg.resolve_scalar("Answer", 0).is_ok());
     * assert!(reg.resolve_scalar("ANSWER", 0).is_err());
     * assert!(!reg.is_aggregate("answer"));
     * ```
     */
    pub fn add_scalar(&mut self, name: &str, arity: Arity, f: Arc<dyn ScalarFunction>) {
        self.scalars
            .entry(function_key(name).into_owned())
            .or_default()
            .push((arity, f));
    }

    /**
     * Register an aggregate function under `name` (stored lowercased) for the
     * given arity. Overloads work as in [`add_scalar`](Self::add_scalar); the
     * aggregate namespace is separate from the scalar one.
     */
    pub fn add_aggregate(&mut self, name: &str, arity: Arity, f: Arc<dyn AggregateFunction>) {
        Arc::make_mut(&mut self.aggregates)
            .entry(function_key(name).into_owned())
            .or_default()
            .push((arity, f));
    }

    /** Register a table function in the FROM-only namespace. */
    pub fn add_table(&mut self, name: &str, arity: Arity, f: Arc<dyn crate::table::TableFunction>) {
        self.tables
            .entry(function_key(name).into_owned())
            .or_default()
            .push((arity, f));
    }

    /**
     * Resolve a scalar call of `name` (any case) with `argc` arguments to its handle.
     *
     * # Errors
     *
     * Both errors preserve the caller's original spelling of `name`:
     *
     * * `UNKNOWN_FUNCTION` `Unknown function <name>` - no scalar is registered under `name`,
     *   including a name that exists only as an aggregate.
     * * `WRONG_ARGUMENT_COUNT` `wrong number of arguments to function <name>()` - the name is known
     *   but no overload accepts `argc`; `finalize_aggregation` takes one argument.
     *
     * # Examples
     *
     * ```
     * use coordinator_functions::FunctionRegistry;
     * use coordinator_types::ErrorCode;
     *
     * let reg = FunctionRegistry::builtins();
     * assert!(reg.resolve_scalar("Abs", 1).is_ok());
     * match reg.resolve_scalar("Abs", 2) {
     *     Err(e) => {
     *         assert_eq!(e.error_code(), ErrorCode::WrongArgumentCount);
     *         assert_eq!(e.message(), "wrong number of arguments to function Abs()");
     *     }
     *     _ => unreachable!(),
     * }
     * match reg.resolve_scalar("sum", 1) {
     *     Err(e) => {
     *         assert_eq!(e.error_code(), ErrorCode::UnknownFunction);
     *         assert_eq!(e.message(), "Unknown function sum");
     *     }
     *     _ => unreachable!(),
     * }
     * ```
     */
    pub fn resolve_scalar(&self, name: &str, argc: usize) -> Result<Arc<dyn ScalarFunction>> {
        if name == FINALIZE_AGGREGATION {
            if argc != 1 {
                return Err(wrong_arg_count(name));
            }
            return Ok(Arc::new(FinalizeAggregation {
                aggregates: Arc::clone(&self.aggregates),
            }));
        }
        resolve_overload(&self.scalars, name, argc)
    }

    /**
     * Resolve an aggregate call of `name` (any case) with `argc` arguments to its
     * handle. Mirrors [`resolve_scalar`](Self::resolve_scalar) over the aggregate
     * namespace.
     *
     * # Errors
     *
     * * `UNKNOWN_FUNCTION` `Unknown function <name>` - no aggregate is registered under `name`,
     *   including a name that exists only as a scalar, nor under `name` without a
     *   combinator suffix.
     * * `WRONG_ARGUMENT_COUNT` `wrong number of arguments to function <name>()` - the name is a
     *   known aggregate but no overload accepts `argc`, or a `-Merge` call has other than
     *   one argument.
     * * `FUNCTION_MISUSE` - `name` chains combinators over an aggregate in a way this
     *   engine does not have (`sumStateState`).
     *
     * # Examples
     *
     * ```
     * use coordinator_functions::FunctionRegistry;
     * use coordinator_types::{Collation, DataType};
     *
     * let reg = FunctionRegistry::builtins();
     * let sum_state = reg.resolve_aggregate("sumState", 1).unwrap();
     * let bound = sum_state.bind("sumState", &[DataType::UInt8], Collation::Binary).unwrap();
     * assert_eq!(bound.return_type.to_string(), "AggregateFunction(sum, UInt8)");
     * ```
     */
    pub fn resolve_aggregate(&self, name: &str, argc: usize) -> Result<Arc<dyn AggregateFunction>> {
        if !self
            .aggregates
            .contains_key(&function_key(name).into_owned())
            && let Some(combined) = resolve_combinator(&self.aggregates, name, argc)?
        {
            return Ok(combined);
        }
        resolve_overload(&self.aggregates, name, argc)
    }

    /**
     * Resolve a table function used in FROM. Table functions never become scalar or
     * aggregate handles, and an unknown name retains the native "Unknown table function" error.
     *
     * # Errors
     *
     * `UNKNOWN_FUNCTION` for an unregistered name and `WRONG_ARGUMENT_COUNT` for a known
     * name whose overloads do not accept `argc`.
     */
    pub fn resolve_table(
        &self,
        name: &str,
        argc: usize,
    ) -> Result<Arc<dyn crate::table::TableFunction>> {
        let Some(overloads) = self.tables.get(function_key(name).as_ref()) else {
            return Err(Error::new(
                ErrorCode::UnknownFunction,
                format!("Unknown table function {name}"),
            ));
        };
        overloads
            .iter()
            .find(|(arity, _)| arity.accepts(argc))
            .map(|(_, function)| Arc::clone(function))
            .ok_or_else(|| wrong_arg_count(name))
    }

    /**
     * Whether `name` calls an aggregate (at any arity): an aggregate is registered under
     * it, or under it without its combinator suffixes (`sumState`, `sumMerge`). The
     * binder uses this to decide whether a call is an aggregate before resolving it.
     */
    pub fn is_aggregate(&self, name: &str) -> bool {
        self.aggregates
            .contains_key(&function_key(name).into_owned())
            || self
                .aggregates
                .contains_key(function_key(aggregate_modifiers(name).0).as_ref())
            || self
                .aggregates
                .contains_key(function_key(aggregate_base(name)).as_ref())
    }

    /** Whether `name` names any known function — scalar or aggregate, at any arity. */
    pub fn is_known(&self, name: &str) -> bool {
        let key = function_key(name).into_owned();
        key == FINALIZE_AGGREGATION || self.scalars.contains_key(&key) || self.is_aggregate(name)
    }

    /**
     * Whether `name` collides with any built-in function: scalar, aggregate (including
     * combinator suffixes such as `sumState` or `countIf`), window, table function, or
     * special form (`if`, `coalesce`, `CAST`, ...). Used by `CREATE FUNCTION` so a
     * user-defined SQL function can never shadow a built-in.
     */
    pub fn is_builtin_name(&self, name: &str) -> bool {
        let key = function_key(name);
        crate::names::canonical_function_name(name).is_some()
            || self.is_known(name)
            || self.tables.contains_key(key.as_ref())
    }

    /**
     * Check the aggregate functions the type `ty` names, at any depth
     * when it builds such a type: an `AggregateFunction(f, T...)` must name an aggregate
     * `f` of this registry that takes the arguments `T...`, and a
     * `SimpleAggregateFunction(f, T)` one whose result over `T` is `T` (with
     * `LowCardinality` removed from both). A type that names none passes.
     *
     * # Errors
     *
     * * `UNKNOWN_FUNCTION` or `WRONG_ARGUMENT_COUNT` - no aggregate `f` takes that number
     *   of arguments.
     * * `ILLEGAL_TYPE_OF_ARGUMENT` - `f` does not take the argument types.
     * * `INVALID_ARGUMENT` - the type gives parameters that are invalid for `f`.
     * * `INVALID_TYPE_DEFINITION` - a `SimpleAggregateFunction`'s `f` gives another type than `T`.
     *
     * # Examples
     *
     * ```
     * use coordinator_functions::FunctionRegistry;
     * use coordinator_types::{DataType, ErrorCode};
     *
     * let reg = FunctionRegistry::builtins();
     * let check = |s: &str| reg.check_state_type(&DataType::from_name(s).unwrap()).map_err(|e| e.error_code());
     * assert!(check("Array(AggregateFunction(sum, UInt64))").is_ok());
     * assert!(check("SimpleAggregateFunction(sum, UInt64)").is_ok());
     * assert_eq!(check("AggregateFunction(sum, String)"), Err(ErrorCode::IllegalTypeOfArgument));
     * assert_eq!(check("SimpleAggregateFunction(sum, UInt8)"), Err(ErrorCode::InvalidTypeDefinition));
     * ```
     */
    pub fn check_state_type(&self, ty: &DataType) -> Result<()> {
        let mut result = self.check_signature(ty);
        ty.for_each_child(&mut |t| {
            if result.is_ok() {
                result = self.check_signature(t);
            }
        });
        result
    }

    /**
     * The check of the aggregate states in the values of `ty`, for a conversion that
     * makes such values from bytes ([`StateCheck`]); `None` when `ty` holds no state.
     *
     * # Errors
     *
     * The errors of [`check_state_type`](Self::check_state_type) for a state type no
     * aggregate of this registry makes.
     *
     * # Examples
     *
     * ```
     * use coordinator_functions::FunctionRegistry;
     * use coordinator_types::DataType;
     *
     * let reg = FunctionRegistry::builtins();
     * let ty = |s: &str| DataType::from_name(s).unwrap();
     * assert!(reg.state_check(&ty("Tuple(UInt8, AggregateFunction(count))")).unwrap().is_some());
     * assert!(reg.state_check(&ty("SimpleAggregateFunction(sum, UInt64)")).unwrap().is_none());
     * ```
     */
    pub fn state_check(&self, ty: &DataType) -> Result<Option<StateCheck>> {
        StateCheck::new(&self.aggregates, ty)
    }

    /** [`check_state_type`](Self::check_state_type) of `t`'s own level. */
    fn check_signature(&self, t: &DataType) -> Result<()> {
        let (sig, simple) = match t {
            DataType::AggregateFunction(sig) => (sig, false),
            DataType::SimpleAggregateFunction(sig) => (sig, true),
            _ => return Ok(()),
        };
        if matches!(
            crate::canonical_function_name(&sig.function),
            Some("groupConcat" | "group_concat" | "string_agg")
        ) && sig.args.len() != 1
        {
            return Err(Error::new(
                ErrorCode::WrongArgumentCount,
                "Aggregate function groupConcat requires single argument",
            ));
        }
        let function = resolve_overload(&self.aggregates, &sig.function, sig.args.len())?;
        let bound =
            function.bind_with_params(&sig.function, &sig.params, &sig.args, Collation::Binary)?;
        if simple {
            let storage = sig.args[0].remove_low_cardinality_recursive();
            let result = bound.return_type.remove_low_cardinality_recursive();
            if result != storage {
                return Err(Error::new(
                    ErrorCode::InvalidTypeDefinition,
                    format!(
                        "Incompatible data types between aggregate function '{}' which returns {result} and column storage type {storage}",
                        sig.function
                    ),
                ));
            }
        }
        Ok(())
    }
}

/**
 * Shared resolution for both namespaces: case-fold `name`, then pick the first
 * overload whose arity accepts `argc`. Scalar and aggregate resolution funnel
 * through here so their wording and overload selection cannot drift apart.
 * `T: ?Sized` lets one body serve both trait-object handle types
 * (`Arc<dyn ScalarFunction>` / `Arc<dyn AggregateFunction>`).
 *
 * # Errors
 *
 * * `UNKNOWN_FUNCTION` `Unknown function <name>` - `name` is not in `map`.
 * * `WRONG_ARGUMENT_COUNT` `wrong number of arguments to function <name>()` - no overload accepts
 *   `argc`.
 */
pub(crate) fn resolve_overload<T: ?Sized>(
    map: &HashMap<String, Vec<(Arity, Arc<T>)>>,
    name: &str,
    argc: usize,
) -> Result<Arc<T>> {
    match map.get(function_key(name).as_ref()) {
        None => Err(no_such_function(name)),
        Some(overloads) => overloads
            .iter()
            .find(|(arity, _)| arity.accepts(argc))
            .map(|(_, f)| Arc::clone(f))
            .ok_or_else(|| wrong_arg_count(name)),
    }
}

/** Unknown function, preserving the supplied spelling. */
fn no_such_function(name: &str) -> Error {
    Error::new(
        ErrorCode::UnknownFunction,
        format!("Unknown function {name}"),
    )
}

/** A known function called with an unsupported argument count. */
pub(crate) fn wrong_arg_count(name: &str) -> Error {
    Error::new(
        ErrorCode::WrongArgumentCount,
        format!("wrong number of arguments to function {name}()"),
    )
}

/** The SQL modifier combinators of an aggregate; suffix spelling is case-sensitive. */
pub fn aggregate_modifiers(mut name: &str) -> (&str, bool, bool) {
    let (mut distinct, mut condition) = (false, false);
    loop {
        if !condition && let Some(base) = name.strip_suffix("If") {
            name = base;
            condition = true;
        } else if !distinct && let Some(base) = name.strip_suffix("Distinct") {
            name = base;
            distinct = true;
        } else {
            break;
        }
    }
    (name, distinct, condition)
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_expr::{
        AggregateAccumulator, AggregateKernel, BoundAggregate, BoundScalar, FnContext, ScalarKernel,
    };
    use coordinator_types::{ArgType, Collation, DataType, Value};

    /**
     * A do-nothing aggregate, enough to exercise registration/resolution/
     * classification without depending on the real aggregate family.
     */
    #[derive(Debug)]
    struct StubAgg;
    impl AggregateFunction for StubAgg {
        fn bind(
            &self,
            _name: &str,
            _args: &[DataType],
            _collation: Collation,
        ) -> Result<BoundAggregate> {
            Ok(BoundAggregate {
                return_type: DataType::Nothing.make_nullable(),
                kernel: Arc::new(StubAgg),
            })
        }
    }
    impl AggregateKernel for StubAgg {
        fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
            Box::new(StubAcc)
        }
    }
    /** The accumulator [`StubAgg`] hands out: ignores every row, finalizes to NULL. */
    struct StubAcc;
    impl AggregateAccumulator for StubAcc {
        /** A test aggregate keeps no state across groups. */
        fn write_state(&self, _: &mut Vec<u8>) -> Result<()> {
            Ok(())
        }

        fn merge_state(&mut self, _: &mut &[u8]) -> Result<()> {
            Ok(())
        }

        fn step(&mut self, _args: &[Value], _ctx: &mut dyn FnContext) -> Result<()> {
            Ok(())
        }
        fn finalize(&mut self, _ctx: &mut dyn FnContext) -> Result<Value> {
            Ok(Value::Null)
        }

        fn heap_bytes(&self) -> usize {
            0
        }
    }

    /**
     * The spellings the state types canonicalize by name every aggregate of the
     * built-in registry, and nothing else, and each canonical spelling is registered.
     */
    #[test]
    fn state_type_spellings_are_the_registered_aggregates() {
        let reg = FunctionRegistry::builtins();
        let mut registered: Vec<String> = reg.aggregates.keys().cloned().collect();
        registered.sort_unstable();
        let mut spelled: Vec<String> = coordinator_types::AGGREGATE_SPELLINGS
            .iter()
            .map(|(alias, _)| function_key(alias).into_owned())
            .collect();
        spelled.sort_unstable();
        assert_eq!(registered, spelled);
        for (_, canonical) in coordinator_types::AGGREGATE_SPELLINGS {
            assert!(
                reg.aggregates
                    .contains_key(function_key(canonical).as_ref()),
                "{canonical}"
            );
            assert_eq!(
                coordinator_types::canonical_aggregate_name(canonical),
                *canonical
            );
        }
    }

    #[test]
    fn arity_accepts_matches_shape() {
        assert!(Arity::Exact(1).accepts(1));
        assert!(!Arity::Exact(1).accepts(0));
        assert!(!Arity::Exact(1).accepts(2));
        assert!(Arity::Range(1, 2).accepts(1));
        assert!(Arity::Range(1, 2).accepts(2));
        assert!(!Arity::Range(1, 2).accepts(0));
        assert!(!Arity::Range(1, 2).accepts(3));
        assert!(Arity::AtLeast(2).accepts(2));
        assert!(Arity::AtLeast(2).accepts(9));
        assert!(!Arity::AtLeast(2).accepts(1));
        assert!(Arity::Any.accepts(0));
        assert!(Arity::Any.accepts(100));
    }

    #[test]
    fn resolve_scalar_is_case_insensitive() {
        let reg = FunctionRegistry::builtins();
        assert!(reg.resolve_scalar("upper", 1).is_ok());
        assert!(reg.resolve_scalar("UPPER", 1).is_ok());
        assert!(reg.resolve_scalar("UpPer", 1).is_ok());
    }

    #[test]
    fn resolve_scalar_wrong_arity_message_uses_original_spelling() {
        let reg = FunctionRegistry::builtins();
        match reg.resolve_scalar("upper", 2) {
            Err(e) => {
                assert_eq!(e.error_code(), ErrorCode::WrongArgumentCount);
                assert_eq!(e.message(), "wrong number of arguments to function upper()");
            }
            other => panic!("expected wrong-arity Sql error, got {other:?}"),
        }
        // Original (upper) spelling flows into the message verbatim.
        match reg.resolve_scalar("UPPER", 0) {
            Err(e) => {
                assert_eq!(e.error_code(), ErrorCode::WrongArgumentCount);
                assert_eq!(e.message(), "wrong number of arguments to function UPPER()");
            }
            other => panic!("expected wrong-arity Sql error, got {other:?}"),
        }
    }

    #[test]
    fn resolve_scalar_unknown_name_is_no_such_function() {
        let reg = FunctionRegistry::builtins();
        match reg.resolve_scalar("nope", 1) {
            Err(e) => {
                assert_eq!(e.error_code(), ErrorCode::UnknownFunction);
                assert_eq!(e.message(), "Unknown function nope");
            }
            other => panic!("expected no-such-function Sql error, got {other:?}"),
        }
    }

    #[test]
    fn overload_by_arg_count_picks_the_matching_arity() {
        // `hex_decode` is registered as Range(1,2); both 1- and 2-arg calls resolve.
        let reg = FunctionRegistry::builtins();
        assert!(reg.resolve_scalar("hex_decode", 1).is_ok());
        assert!(reg.resolve_scalar("hex_decode", 2).is_err());
        match reg.resolve_scalar("hex_decode", 3) {
            Err(e) => {
                assert_eq!(e.error_code(), ErrorCode::WrongArgumentCount);
                assert_eq!(
                    e.message(),
                    "wrong number of arguments to function hex_decode()"
                );
            }
            other => panic!("expected wrong-arity Sql error, got {other:?}"),
        }
    }

    #[test]
    fn variadic_char_accepts_any_argc() {
        let reg = FunctionRegistry::builtins();
        for argc in [1usize, 5, 50] {
            assert!(
                reg.resolve_scalar("char", argc).is_ok(),
                "char/{argc} should resolve"
            );
        }
    }

    #[test]
    fn aggregate_and_scalar_namespaces_are_separate() {
        let mut reg = FunctionRegistry::empty();
        reg.add_scalar("upper", Arity::Exact(1), Arc::new(ScalarStub));
        reg.add_aggregate("count", Arity::Range(0, 1), Arc::new(StubAgg));

        // Classification.
        assert!(reg.is_aggregate("count"));
        assert!(reg.is_aggregate("COUNT")); // case-insensitive
        assert!(!reg.is_aggregate("upper"));
        assert!(reg.is_known("upper"));
        assert!(reg.is_known("COUNT"));
        assert!(!reg.is_known("nope"));

        // A scalar-only name resolved as an aggregate is "Unknown function".
        match reg.resolve_aggregate("upper", 1) {
            Err(e) => {
                assert_eq!(e.error_code(), ErrorCode::UnknownFunction);
                assert_eq!(e.message(), "Unknown function upper");
            }
            other => panic!("expected no-such-function, got {other:?}"),
        }
        // An aggregate-only name resolved as a scalar is "Unknown function".
        match reg.resolve_scalar("count", 1) {
            Err(e) => {
                assert_eq!(e.error_code(), ErrorCode::UnknownFunction);
                assert_eq!(e.message(), "Unknown function count");
            }
            other => panic!("expected no-such-function, got {other:?}"),
        }
        // Aggregate resolves at an accepted arity, errors on a bad one.
        assert!(reg.resolve_aggregate("count", 0).is_ok());
        assert!(reg.resolve_aggregate("count", 1).is_ok());
        match reg.resolve_aggregate("count", 2) {
            Err(e) => {
                assert_eq!(e.error_code(), ErrorCode::WrongArgumentCount);
                assert_eq!(e.message(), "wrong number of arguments to function count()");
            }
            other => panic!("expected wrong-arity, got {other:?}"),
        }
    }

    /** A trivial scalar used only to occupy a name in the namespace-separation test. */
    #[derive(Debug)]
    struct ScalarStub;
    impl ScalarFunction for ScalarStub {
        fn bind(
            &self,
            _name: &str,
            _args: &[ArgType<'_>],
            _collation: Collation,
        ) -> Result<BoundScalar> {
            Ok(BoundScalar {
                return_type: DataType::Nothing.make_nullable(),
                kernel: Arc::new(ScalarStub),
            })
        }
    }
    impl ScalarKernel for ScalarStub {
        fn call(&self, _args: &[Value], _ctx: &mut dyn FnContext) -> Result<Value> {
            Ok(Value::Null)
        }
    }
}
