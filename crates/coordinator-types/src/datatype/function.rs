/*!
 * Default result-type rules for function arguments with wrapper types.
 *
 * A function states its own rule over plain argument types, and
 * [`FunctionDefaults::resolve`] applies wrappers in this
 * order:
 *
 * 1. a `Dynamic` argument gives `Dynamic` when the function computes on each row's
 *    actual type, or the function's fixed result type made `Nullable` (a row of a type
 *    the function does not take fails when the call runs);
 * 2. the first `Variant` argument is resolved member by member: one result type gives
 *    that type made `Nullable`, several give a `Variant` of them;
 * 3. `LowCardinality` is looked through at every depth, and the result is
 *    `LowCardinality` when at most one argument is a non-constant `LowCardinality` value
 *    and every other argument is a constant;
 * 4. a `Nothing` argument gives `Nothing`;
 * 5. a `NULL` argument (`Nullable(Nothing)`) gives `Nullable(Nothing)`, and a `Nullable`
 *    argument makes the result `Nullable` where the result type allows it.
 *
 * A function that handles some wrapper itself turns that default off and sees the
 * wrapper in its rule. Domains (`Point`, `SimpleAggregateFunction(f, T)`, `Nested`)
 * reach every rule as the type they view.
 */

use std::sync::Arc;

use super::DataType;
use crate::{Error, ErrorCode, Result, Value};

/**
 * One argument of a call as the planner sees it: its type, whether its value is a
 * constant of the statement (a literal, or an expression over literals only), and the
 * constant's value when the planner has computed it. A function whose result type
 * depends on an argument's value (`to_decimal32(x, 2)`, `tuple_element(t, 1)`) reads it
 * from [`ArgType::value`].
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{ArgType, DataType, Value};
 *
 * let t = DataType::UInt8;
 * assert!(!ArgType::column(&t).constant);
 * assert!(ArgType::constant(&t).constant);
 * let two = Value::UInt64(2);
 * let known = ArgType::known(&t, &two);
 * assert!(known.constant);
 * assert_eq!(known.value, Some(&two));
 * ```
 */
#[derive(Debug, Clone, Copy)]
pub struct ArgType<'a> {
    /** The argument's type. */
    pub ty: &'a DataType,
    /** Whether the argument's value is the same for every row of the statement. */
    pub constant: bool,
    /** The value of a constant argument, when the planner knows it; `None` otherwise. */
    pub value: Option<&'a Value>,
}

impl<'a> ArgType<'a> {
    /** A non-constant argument of type `ty`. */
    pub fn column(ty: &'a DataType) -> ArgType<'a> {
        ArgType {
            ty,
            constant: false,
            value: None,
        }
    }

    /** A constant argument of type `ty` whose value the planner has not computed. */
    pub fn constant(ty: &'a DataType) -> ArgType<'a> {
        ArgType {
            ty,
            constant: true,
            value: None,
        }
    }

    /** A constant argument of type `ty` whose value is `value`. */
    pub fn known(ty: &'a DataType, value: &'a Value) -> ArgType<'a> {
        ArgType {
            ty,
            constant: true,
            value: Some(value),
        }
    }
}

/** What a function's result is over a `Dynamic` argument. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DynamicResult {
    /** The function computes on each row's actual type, so the result is `Dynamic`. */
    Dynamic,
    /**
     * The function returns this type for every type it takes, so the result is this type
     * made `Nullable`: a row of a type the function does not take fails when the call runs.
     */
    Fixed(DataType),
}

/**
 * Which of the engine's default wrapper rules a function follows. See the module
 * documentation for what each rule does and in which order they apply.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{ArgType, DataType, FunctionDefaults};
 *
 * let t = |s: &str| DataType::from_name(s).unwrap();
 * // `length` returns `UInt64` for every argument type it takes.
 * let length = FunctionDefaults::fixed(DataType::UInt64);
 * let rule = |_: &[DataType]| Ok(DataType::UInt64);
 * let of = |s: &str| length.resolve("length", &[ArgType::column(&t(s))], &rule).unwrap().to_string();
 * assert_eq!(of("Nullable(String)"), "Nullable(UInt64)");
 * assert_eq!(of("LowCardinality(String)"), "LowCardinality(UInt64)");
 * assert_eq!(of("Dynamic"), "Nullable(UInt64)");
 * assert_eq!(of("Nullable(Nothing)"), "Nullable(Nothing)");
 * ```
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionDefaults {
    /**
     * A `NULL` argument gives `Nullable(Nothing)` and a `Nullable` one a `Nullable`
     * result; the rule sees the types without `Nullable` (`useDefaultImplementationForNulls`).
     */
    pub nulls: bool,
    /** A `Nothing` argument gives `Nothing` (`useDefaultImplementationForNothing`). */
    pub nothing: bool,
    /**
     * `LowCardinality` arguments are looked through, and the result keeps
     * `LowCardinality` as the module documentation describes
     * (`useDefaultImplementationForLowCardinalityColumns`).
     */
    pub low_cardinality: bool,
    /**
     * `None`: the rule sees `Dynamic` and `Variant` arguments as they are. `Some(r)`: a
     * `Variant` argument is resolved member by member, and a `Dynamic` one gives `r`.
     */
    pub dynamic: Option<DynamicResult>,
}

impl FunctionDefaults {
    /**
     * Every default on, for a function whose result type depends on its argument types:
     * a `Dynamic` argument gives `Dynamic`. Arithmetic follows these.
     */
    pub const fn standard() -> FunctionDefaults {
        FunctionDefaults {
            nulls: true,
            nothing: true,
            low_cardinality: true,
            dynamic: Some(DynamicResult::Dynamic),
        }
    }

    /**
     * Every default on, for a function that returns `result` for every argument type it
     * takes: a `Dynamic` argument gives `Nullable(result)`.
     */
    pub fn fixed(result: DataType) -> FunctionDefaults {
        FunctionDefaults {
            dynamic: Some(DynamicResult::Fixed(result)),
            ..FunctionDefaults::standard()
        }
    }

    /** Every default off: the rule sees each argument type as it is. */
    pub const fn none() -> FunctionDefaults {
        FunctionDefaults {
            nulls: false,
            nothing: false,
            low_cardinality: false,
            dynamic: None,
        }
    }

    /**
     * The result type of the function `name` over `args`: these defaults applied around
     * `rule`, which gets the argument types with the defaulted wrappers removed and
     * domains as the types they view.
     *
     * # Errors
     *
     * Whatever `rule` returns for the unwrapped types. Over a `Variant` argument, a
     * member the rule refuses with `ILLEGAL_TYPE_OF_ARGUMENT`, `TYPE_MISMATCH`,
     * `CANNOT_CONVERT_TYPE`, or `NO_COMMON_TYPE` is skipped (its rows fail when the call runs), and
     * `ILLEGAL_TYPE_OF_ARGUMENT` is returned when the rule refuses every member.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::{ArgType, DataType, FunctionDefaults};
     *
     * let t = |s: &str| DataType::from_name(s).unwrap();
     * // A rule that returns the type of its first argument.
     * let first = |args: &[DataType]| Ok(args[0].clone());
     * let lc = t("LowCardinality(UInt8)");
     * let n = t("UInt8");
     * let defaults = FunctionDefaults::standard();
     * // A LowCardinality value with a constant keeps LowCardinality ...
     * let with_constant = defaults.resolve("f", &[ArgType::column(&lc), ArgType::constant(&n)], &first).unwrap();
     * assert_eq!(with_constant.to_string(), "LowCardinality(UInt8)");
     * // ... and with another non-constant value it does not.
     * let with_column = defaults.resolve("f", &[ArgType::column(&lc), ArgType::column(&n)], &first).unwrap();
     * assert_eq!(with_column.to_string(), "UInt8");
     * ```
     */
    pub fn resolve(&self, name: &str, args: &[ArgType<'_>], rule: &Rule<'_>) -> Result<DataType> {
        let args: Vec<(DataType, bool)> = args
            .iter()
            .map(|a| (domain_storage(a.ty), a.constant))
            .collect();
        self.resolve_owned(name, &args, rule)
    }

    /** [`FunctionDefaults::resolve`] over owned `(type, constant)` arguments. */
    fn resolve_owned(
        &self,
        name: &str,
        args: &[(DataType, bool)],
        rule: &Rule<'_>,
    ) -> Result<DataType> {
        if let Some(dynamic) = &self.dynamic {
            // The result over Dynamic uses the largest `max_types` among the arguments.
            let max_types = args
                .iter()
                .filter_map(|(t, _)| match t {
                    DataType::Dynamic { max_types } => Some(*max_types),
                    _ => None,
                })
                .max();
            if let Some(max_types) = max_types {
                return Ok(match dynamic {
                    DynamicResult::Dynamic => DataType::Dynamic { max_types },
                    DynamicResult::Fixed(t) => t.make_nullable(),
                });
            }
            if let Some(i) = args
                .iter()
                .position(|(t, _)| matches!(t, DataType::Variant(_)))
            {
                return self.variant_result(name, args, i, rule);
            }
        }

        if !self.low_cardinality {
            let types: Vec<DataType> = args.iter().map(|(t, _)| t.clone()).collect();
            return self.without_low_cardinality(&types, rule);
        }
        let has_low_cardinality = args
            .iter()
            .any(|(t, _)| matches!(t, DataType::LowCardinality(_)));
        let full_low_cardinality = args
            .iter()
            .filter(|(t, constant)| !constant && matches!(t, DataType::LowCardinality(_)))
            .count();
        let full_ordinary = args
            .iter()
            .filter(|(t, constant)| !constant && !matches!(t, DataType::LowCardinality(_)))
            .count();
        let types: Vec<DataType> = args
            .iter()
            .map(|(t, _)| t.remove_low_cardinality_recursive())
            .collect();
        let result = self.without_low_cardinality(&types, rule)?;
        if has_low_cardinality
            && full_low_cardinality <= 1
            && full_ordinary == 0
            && result.can_be_inside_low_cardinality()
        {
            return Ok(DataType::LowCardinality(Arc::new(result)));
        }
        Ok(result)
    }

    /** The `Nothing` and `NULL` defaults, then the rule. */
    fn without_low_cardinality(&self, args: &[DataType], rule: &Rule<'_>) -> Result<DataType> {
        if self.nothing && args.iter().any(|t| matches!(t, DataType::Nothing)) {
            return Ok(DataType::Nothing);
        }
        if self.nulls {
            if args.iter().any(DataType::is_only_null) {
                return Ok(DataType::Nullable(Arc::new(DataType::Nothing)));
            }
            if args.iter().any(DataType::is_nullable) {
                let inner: Vec<DataType> =
                    args.iter().map(|t| t.remove_nullable().clone()).collect();
                // A result that cannot be Nullable (an array, a map) stays as it is: a
                // NULL row computes over the default value instead.
                return Ok(rule(&inner)?.make_nullable());
            }
        }
        rule(args)
    }

    /**
     * The result over the `Variant` argument at `index`: the function resolved for each
     * member in its place, skipping the members it does not take. One result type (up
     * to `Nullable`) gives that type made `Nullable`; several give a `Variant` of them.
     */
    fn variant_result(
        &self,
        name: &str,
        args: &[(DataType, bool)],
        index: usize,
        rule: &Rule<'_>,
    ) -> Result<DataType> {
        let DataType::Variant(def) = &args[index].0 else {
            unreachable!("caller passes the index of a Variant")
        };
        let mut results: Vec<DataType> = Vec::with_capacity(def.members.len());
        for member in def.members.iter() {
            let mut alternative = args.to_vec();
            // A member's values are the rows of the variant column, never a constant.
            alternative[index] = (member.clone(), false);
            match self.resolve_owned(name, &alternative, rule) {
                Ok(t) => results.push(t.remove_low_cardinality().clone()),
                // A member the function does not take only yields NULL rows.
                Err(e)
                    if matches!(
                        e.error_code(),
                        ErrorCode::IllegalTypeOfArgument
                            | ErrorCode::TypeMismatch
                            | ErrorCode::CannotConvertType
                            | ErrorCode::NoCommonType
                    ) => {}
                Err(e) => return Err(e),
            }
        }
        let Some(first) = results.first() else {
            let names: Vec<String> = def.members.iter().map(|m| m.to_string()).collect();
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                format!(
                    "None of the Variant alternatives ({}) are compatible with function '{name}'",
                    names.join(", ")
                ),
            ));
        };
        let common = first.remove_nullable();
        if results.iter().all(|t| t.remove_nullable() == common) {
            return Ok(common.make_nullable());
        }
        let mut members: Vec<DataType> = Vec::with_capacity(results.len());
        for t in results {
            match t {
                DataType::Variant(inner) => members.extend(inner.members.iter().cloned()),
                t => members.push(t.remove_nullable().clone()),
            }
        }
        DataType::variant(members)
    }
}

/** A function's own type rule over argument types the defaults have unwrapped. */
pub type Rule<'a> = dyn Fn(&[DataType]) -> Result<DataType> + 'a;

/**
 * The type a domain computes as: the geometry kinds as their tuples and arrays (and
 * `Geometry` as its `Variant`), `SimpleAggregateFunction(f, T)` as `T`, and `Nested` as
 * an array of tuples. Other types are themselves.
 */
pub(crate) fn domain_storage(t: &DataType) -> DataType {
    match t {
        DataType::Geo(_) | DataType::SimpleAggregateFunction(_) | DataType::Nested(_) => {
            t.storage_type()
        }
        t => t.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(s: &str) -> DataType {
        DataType::from_name(s).unwrap()
    }

    fn first(args: &[DataType]) -> Result<DataType> {
        Ok(args[0].clone())
    }

    #[test]
    fn low_cardinality_survives_only_with_constants() {
        let d = FunctionDefaults::standard();
        let (lc, n) = (t("LowCardinality(UInt8)"), t("UInt8"));
        let of = |args: &[ArgType<'_>]| d.resolve("f", args, &first).unwrap().to_string();
        assert_eq!(of(&[ArgType::column(&lc)]), "LowCardinality(UInt8)");
        assert_eq!(
            of(&[ArgType::column(&lc), ArgType::constant(&n)]),
            "LowCardinality(UInt8)"
        );
        assert_eq!(of(&[ArgType::column(&lc), ArgType::column(&n)]), "UInt8");
        assert_eq!(of(&[ArgType::column(&lc), ArgType::column(&lc)]), "UInt8");
        // A constant LowCardinality argument counts as a constant.
        assert_eq!(
            of(&[ArgType::constant(&lc), ArgType::constant(&n)]),
            "LowCardinality(UInt8)"
        );
    }

    #[test]
    fn a_result_that_cannot_be_low_cardinality_drops_it() {
        let d = FunctionDefaults::standard();
        let lc = t("LowCardinality(String)");
        let array = |_: &[DataType]| Ok(t("Array(UInt8)"));
        assert_eq!(
            d.resolve("f", &[ArgType::column(&lc)], &array)
                .unwrap()
                .to_string(),
            "Array(UInt8)"
        );
    }

    #[test]
    fn nullable_and_null_wrap_the_result() {
        let d = FunctionDefaults::standard();
        let of = |s: &str| {
            d.resolve("f", &[ArgType::column(&t(s))], &first)
                .unwrap()
                .to_string()
        };
        assert_eq!(of("Nullable(Int8)"), "Nullable(Int8)");
        assert_eq!(of("Nullable(Nothing)"), "Nullable(Nothing)");
        assert_eq!(
            of("LowCardinality(Nullable(String))"),
            "LowCardinality(Nullable(String))"
        );
        assert_eq!(of("Dynamic(max_types=10)"), "Dynamic(max_types=10)");
        assert_eq!(of("Variant(String, UInt8)"), "Variant(String, UInt8)");
    }

    #[test]
    fn rules_see_the_wrappers_their_defaults_leave() {
        let none = FunctionDefaults::none();
        let of = |s: &str| {
            none.resolve("f", &[ArgType::column(&t(s))], &first)
                .unwrap()
                .to_string()
        };
        assert_eq!(of("Nullable(Int8)"), "Nullable(Int8)");
        assert_eq!(of("LowCardinality(String)"), "LowCardinality(String)");
        assert_eq!(of("Dynamic"), "Dynamic");
        assert_eq!(of("Point"), "Tuple(Float64, Float64)");
    }

    #[test]
    fn a_variant_no_member_fits_is_illegal() {
        let d = FunctionDefaults::fixed(DataType::UInt64);
        let strings_only = |args: &[DataType]| {
            if args[0] == DataType::String {
                Ok(DataType::UInt64)
            } else {
                Err(Error::new(ErrorCode::IllegalTypeOfArgument, "not a string"))
            }
        };
        let v = t("Variant(String, UInt8)");
        assert_eq!(
            d.resolve("f", &[ArgType::column(&v)], &strings_only)
                .unwrap()
                .to_string(),
            "Nullable(UInt64)"
        );
        let w = t("Variant(Int8, UInt8)");
        let e = d
            .resolve("f", &[ArgType::column(&w)], &strings_only)
            .unwrap_err();
        assert_eq!(e.error_code(), ErrorCode::IllegalTypeOfArgument);
    }
}
